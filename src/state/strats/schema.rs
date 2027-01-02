//! Strategy schema apply and public accessors.

use super::{StratEvent, StratsState};
use crate::commands::strategy_schema::StrategySchema;
use crate::commands::strategy_serializer::build_schema_field_type_map;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, Weak};

/// Process-local key for immutable strategy metadata. Compare or hash it
/// while clients or snapshots hold the schema. Do not persist it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct StrategySchemaId(u64);

#[derive(Debug)]
pub(super) struct SharedSchema {
    raw: Vec<u8>,
    decoded: OnceLock<Option<DecodedSchema>>,
}

#[derive(Debug)]
struct DecodedSchema {
    id: StrategySchemaId,
    schema: StrategySchema,
    field_types: HashMap<String, u8>,
}

impl SharedSchema {
    fn acquire(raw: Vec<u8>) -> Arc<Self> {
        static SCHEMAS: Mutex<Vec<(u32, Weak<SharedSchema>)>> = Mutex::new(Vec::new());

        // Only the bytes decide equality. Filter before upgrading weak references.
        let tag = crc32c::crc32c(&raw);
        let mut entries = SCHEMAS.lock();
        if let Some(found) = entries.iter()
            .filter(|(key, _)| *key == tag)
            .filter_map(|(_, entry)| entry.upgrade())
            .find(|entry| entry.raw == raw)
        {
            return found;
        }
        entries.retain(|(_, entry)| entry.strong_count() != 0);
        let entry = Arc::new(Self { raw, decoded: OnceLock::new() });
        entries.push((tag, Arc::downgrade(&entry)));
        entry
    }

    fn decoded(&self) -> Option<&DecodedSchema> {
        // Concurrent arrivals wait only for their own schema, outside the registry lock.
        self.decoded.get_or_init(|| {
            static NEXT_ID: AtomicU64 = AtomicU64::new(1);
            let schema = StrategySchema::parse_compressed(&self.raw)?;
            let field_types = build_schema_field_type_map(&schema);
            let id = StrategySchemaId(NEXT_ID.fetch_add(1, Ordering::Relaxed));
            Some(DecodedSchema { id, schema, field_types })
        }).as_ref()
    }

    pub(super) fn field_types(&self) -> Option<&HashMap<String, u8>> {
        Some(&self.decoded()?.field_types)
    }

    #[cfg(test)]
    pub(super) fn fixture(schema: StrategySchema, field_types: HashMap<String, u8>) -> Arc<Self> {
        let decoded = DecodedSchema { id: StrategySchemaId(0), schema, field_types };
        Arc::new(Self { raw: Vec::new(), decoded: OnceLock::from(Some(decoded)) })
    }
}

impl StratsState {
    pub(super) fn apply_schema_raw(&mut self, data: Vec<u8>) -> StratEvent {
        let raw_len = data.len();
        let entry = match &self.schema {
            Some(current) if current.raw == data => Arc::clone(current),
            _ => SharedSchema::acquire(data),
        };
        match entry.decoded() {
            Some(decoded) => {
                let format_version = decoded.schema.format_version;
                let kind_count = decoded.schema.kinds.len();
                let field_count = decoded.schema.fields.len();
                self.schema = Some(entry);
                self.invalidate_snapshot_payload_cache();
                self.schema_revision = self.schema_revision.saturating_add(1);
                self.schema_last_error = None;
                StratEvent::SchemaApplied {
                    #[cfg(any(test, feature = "diagnostics"))]
                    raw_len,
                    format_version,
                    kind_count,
                    field_count,
                }
            }
            None => {
                self.schema_failures = self.schema_failures.saturating_add(1);
                self.schema_last_error = Some(format!(
                    "failed to parse strategy schema blob ({raw_len} bytes)"
                ));
                StratEvent::SchemaParseFailed {
                    #[cfg(any(test, feature = "diagnostics"))]
                    raw_len,
                }
            }
        }
    }

    /// Latest strategy schema received during Init or automatic resync.
    pub fn strategy_schema(&self) -> Option<&StrategySchema> {
        Some(&self.schema.as_ref()?.decoded()?.schema)
    }

    /// Shared identity of the latest successfully applied schema. Unlike the
    /// per-client revision, equal payloads on live clients share the same ID.
    pub fn strategy_schema_id(&self) -> Option<StrategySchemaId> {
        Some(self.schema.as_ref()?.decoded()?.id)
    }

    /// Raw DEFLATE blob of the latest strategy schema.
    ///
    /// Normal terminal code reads [`Self::strategy_schema`]. Backtest inputs
    /// and diagnostics also use the original bytes.
    #[cfg(any(test, feature = "diagnostics"))]
    #[doc(hidden)]
    pub fn strategy_schema_raw(&self) -> Option<&[u8]> {
        Some(&self.schema.as_ref()?.raw)
    }

    #[cfg(not(any(test, feature = "diagnostics")))]
    pub(crate) fn strategy_schema_raw(&self) -> Option<&[u8]> {
        Some(&self.schema.as_ref()?.raw)
    }

    pub fn strategy_schema_revision(&self) -> u64 {
        self.schema_revision
    }

    pub fn strategy_schema_failures(&self) -> u64 {
        self.schema_failures
    }

    pub fn strategy_schema_last_error(&self) -> Option<&str> {
        self.schema_last_error.as_deref()
    }
}
