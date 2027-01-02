use super::*;
use crate::commands::strat::{
    StratCheckedEcho, StratCheckedSync, StratDelete, StratRuntimeState, StratSellPriceUpdate,
};
use crate::commands::strategy_schema::{
    StrategyFieldLayout, StrategyFieldType, StrategyFieldUiKind, StrategySchemaField,
    StrategySchema, StrategySchemaKind,
};
use crate::commands::strategy_serializer::{FieldValue, StrategyFields};
use std::hint::black_box;
use std::path::PathBuf;
use std::time::{Duration, Instant};

fn schema_for_strategy_name(kinds: &[u8]) -> StrategySchema {
    StrategySchema {
        format_version: 1,
        kinds: kinds
            .iter()
            .map(|kind| StrategySchemaKind {
                ordinal: *kind,
                name: format!("Kind{kind}"),
            })
            .collect(),
        fields: vec![StrategySchemaField {
            name: "StrategyName".to_string(),
            raw_type_id: crate::commands::strategy_serializer::TID_STRING,
            type_id: StrategyFieldType::String,
            raw_flags: 0,
            ui_kind: StrategyFieldUiKind::Edit,
            layout: StrategyFieldLayout::None,
            default_value: None,
            visible_kind_ordinals: kinds.to_vec(),
            visible_kind_mask: crate::commands::strategy_schema::visible_kind_mask(kinds),
            static_picklist_raw: None,
            static_picklist: Vec::new(),
            dynamic_picklist: None,
        }],
    }
}

fn state_with_schema(schema: &StrategySchema) -> StratsState {
    let types = crate::commands::strategy_serializer::build_schema_field_type_map(schema);
    StratsState { schema: Some(SharedSchema::fixture(schema.clone(), types)), ..StratsState::new() }
}

#[test]
fn concurrent_clients_share_each_distinct_schema_until_the_last_snapshot_drops() {
    use flate2::{write::DeflateEncoder, Compression};
    use std::{io::Write, sync::Barrier, thread};

    // All variants have the same version, field count and names. Only a default differs.
    let inputs: Vec<_> = (1..=17i32).map(|value| {
        let mut raw = vec![1, 1, 1, 1, b'K', 1, 0, 1, b'N', crate::commands::strategy_serializer::TID_INT32, 0x40];
        raw.extend_from_slice(&value.to_le_bytes());
        raw.push(1);
        let mut encoder = DeflateEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(&raw).unwrap();
        encoder.finish().unwrap()
    }).collect();
    let mut clients = vec![StratsState::new(); 325];
    let barrier = Barrier::new(8);
    thread::scope(|scope| {
        for chunk in clients.chunks_mut(41) {
            let (inputs, barrier) = (&inputs, &barrier);
            scope.spawn(move || {
                barrier.wait();
                for (i, client) in chunk.iter_mut().enumerate() {
                    let raw = inputs[i % inputs.len()].clone();
                    assert!(matches!(client.apply_schema_raw(raw), StratEvent::SchemaApplied { .. }));
                }
            });
        }
    });
    let ids: std::collections::HashSet<_> = clients.iter().map(|s| s.strategy_schema_id().unwrap()).collect();
    assert_eq!(ids.len(), inputs.len());
    for chunk in clients.chunks(41) {
        for (i, client) in chunk.iter().enumerate() {
            let other = &clients[i % inputs.len()];
            assert!(Arc::ptr_eq(client.schema.as_ref().unwrap(), other.schema.as_ref().unwrap()));
            let expected = FieldValue::Int32((i % inputs.len()) as i32 + 1);
            assert_eq!(client.strategy_schema().unwrap().fields[0].default_value.as_ref(), Some(&expected));
        }
    }
    let snapshot = clients[0].clone();
    let weak = Arc::downgrade(snapshot.schema.as_ref().unwrap());
    drop(clients);
    let mut next = StratsState::new();
    next.apply_schema_raw(inputs[0].clone());
    assert_eq!(next.strategy_schema_id(), snapshot.strategy_schema_id());
    next.clear();
    assert!(next.strategy_schema_id().is_none());
    assert!(next.strategy_schema().is_none() && next.strategy_schema_raw().is_none());
    drop(snapshot);
    assert!(weak.upgrade().is_none());
}

fn latest_firetest_strategy_raw_dump() -> PathBuf {
    if let Some(path) = std::env::var_os("MOONPROTO_STRAT_SNAPSHOT_BENCH") {
        return PathBuf::from(path);
    }

    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join("firetest_strategy_raw");
    let mut files = std::fs::read_dir(&dir)
            .unwrap_or_else(|err| {
                panic!(
                    "cannot read {}; run FireTest quick/full first or set MOONPROTO_STRAT_SNAPSHOT_BENCH: {err}",
                    dir.display()
                )
            })
            .filter_map(Result::ok)
            .filter(|entry| entry.file_type().map(|ty| ty.is_file()).unwrap_or(false))
            .filter_map(|entry| {
                let modified = entry.metadata().ok()?.modified().ok()?;
                Some((modified, entry.path()))
            })
            .collect::<Vec<_>>();
    files.sort_by_key(|(modified, _)| *modified);
    files.pop().map(|(_, path)| path).unwrap_or_else(|| {
            panic!(
                "no FireTest strategy raw dumps in {}; run FireTest quick/full first or set MOONPROTO_STRAT_SNAPSHOT_BENCH",
                dir.display()
            )
        })
}

fn bench_iters() -> usize {
    std::env::var("MOONPROTO_STRAT_BENCH_ITERS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|iters| *iters > 0)
        .unwrap_or(200)
}

fn measure_us<F>(iters: usize, mut f: F) -> (u128, u128, usize)
where
    F: FnMut() -> usize,
{
    let mut total_ns = 0u128;
    let mut max_ns = 0u128;
    let mut checksum = 0usize;
    for _ in 0..iters {
        let start = Instant::now();
        checksum = checksum.wrapping_add(black_box(f()));
        let ns = start.elapsed().as_nanos();
        total_ns += ns;
        max_ns = max_ns.max(ns);
    }
    (total_ns / iters as u128 / 1_000, max_ns / 1_000, checksum)
}

#[test]
#[ignore = "diagnostic CPU benchmark; run after FireTest writes target/firetest_strategy_raw/*.bin"]
fn bench_firetest_strategy_snapshot_payload() {
    let path = latest_firetest_strategy_raw_dump();
    let raw =
        std::fs::read(&path).unwrap_or_else(|err| panic!("cannot read {}: {err}", path.display()));
    let batch =
        crate::commands::strategy_serializer::parse_strategy_batch(&raw).unwrap_or_else(|| {
            panic!(
                "strategy snapshot payload is not parseable: {}",
                path.display()
            )
        });
    let strategy_count = batch.strategies.len();
    let iters = bench_iters();

    let (parse_avg_us, parse_max_us, parse_sum) = measure_us(iters, || {
        crate::commands::strategy_serializer::parse_strategy_batch(black_box(&raw))
            .map(|batch| batch.strategies.len())
            .unwrap_or(0)
    });

    let (apply_cold_avg_us, apply_cold_max_us, apply_cold_sum) = measure_us(iters, || {
        let mut state = StratsState::new();
        state
            .apply_snapshot_decoded_with_mode_in_place(black_box(&raw), false)
            .map_or(0, |outcome| outcome.count)
    });

    let mut warm_state = StratsState::new();
    let _ = warm_state
        .apply_snapshot_decoded_with_mode_in_place(&raw, false)
        .expect("warm-up strategy apply failed");
    let (apply_warm_avg_us, apply_warm_max_us, apply_warm_sum) = measure_us(iters, || {
        warm_state
            .apply_snapshot_decoded_with_mode_in_place(black_box(&raw), false)
            .map_or(0, |outcome| outcome.count)
    });

    println!(
            "STRAT_BENCH payload={} bytes={} strategies={} iters={} parse_avg/max={}us/{}us apply_cold_avg/max={}us/{}us apply_warm_avg/max={}us/{}us checksum={}",
            path.display(),
            raw.len(),
            strategy_count,
            iters,
            parse_avg_us,
            parse_max_us,
            apply_cold_avg_us,
            apply_cold_max_us,
            apply_warm_avg_us,
            apply_warm_max_us,
            parse_sum ^ apply_cold_sum ^ apply_warm_sum,
        );
}

#[test]
// parity: MoonBot MoonProtoClient.pas:TMoonProtoNetClient.ProcessStratCommand
fn sell_price_update_is_ignored() {
    let mut s = StratsState::new();
    s.upsert(100, 0, "");
    let ev = s.apply(StratCommand::SellPriceUpdate(StratSellPriceUpdate {
        strategy_id: 100,
        sell_price: 50.5,
    }));
    assert!(ev.is_none());
    assert_eq!(s.get(100).unwrap().sell_price, 0.0);
}

#[test]
// parity: MoonBot MoonProtoClient.pas:TMoonProtoNetClient.ProcessStratCommand
fn incoming_schema_request_is_ignored() {
    let mut s = StratsState::new();
    let ev = s.apply(StratCommand::SchemaRequest { uid: 77 });
    assert!(ev.is_none());
}

#[test]
fn runtime_state_tracks_server_strategy_run_flag() {
    let mut s = StratsState::new();
    assert_eq!(s.strategies_running(), None);

    let ev = s
        .apply(StratCommand::RuntimeState(StratRuntimeState {
            strategies_running: true,
            active: None,
        }))
        .expect("runtime state must emit an event");
    assert!(matches!(
        ev,
        StratEvent::RuntimeState {
            strategies_running: true
        }
    ));
    assert_eq!(s.strategies_running(), Some(true));

    let _ = s.apply(StratCommand::RuntimeState(StratRuntimeState {
        strategies_running: false,
        active: None,
    }));
    assert_eq!(s.strategies_running(), Some(false));

    s.clear();
    assert_eq!(s.strategies_running(), None);
}

#[test]
fn snapshot_sets_visible_sell_price_when_field_is_present() {
    let mut s = StratsState::new();
    let mut fields = StrategyFields::new();
    fields.insert("SellPrice", FieldValue::Double(50.5));
    s.upsert_from_snapshot(&StrategySnapshot {
        strategy_id: 100,
        strategy_ver: 1,
        last_date: 1,
        checked: false,
        kind: 1,
        path: "F".into(),
        fields,
    });
    assert_eq!(s.get(100).unwrap().sell_price, 50.5);
}

fn snapshot_for_listing_checks(
    id: u64,
    kind: StrategyKind,
    checked: bool,
    fields: &[(&str, FieldValue)],
) -> StrategySnapshot {
    StrategySnapshot {
        strategy_id: id,
        strategy_ver: 1,
        last_date: id,
        checked,
        kind: kind.to_byte(),
        path: "".into(),
        fields: fields
            .iter()
            .map(|(name, value)| (Arc::<str>::from(*name), value.clone()))
            .collect(),
    }
}

#[test]
fn listing_strategy_helpers_match_delphi_active_predicates() {
    let mut s = StratsState::new();
    s.upsert_local_snapshot(snapshot_for_listing_checks(
        1,
        StrategyKind::NEW_LISTING,
        true,
        &[("SellFromAsset", FieldValue::Bool(true))],
    ));

    assert!(s.has_listing_strategy(StrategyActiveMode::ActiveClient));
    assert!(s.has_listing_sell_strategy(StrategyActiveMode::ActiveClient, false));
    assert!(
            !s.has_listing_strategy(StrategyActiveMode::UsingMoonProto),
            "plain listing strategy is local-active in ActiveClient mode, remote-active in UsingMoonProto mode"
        );
}

#[test]
// parity: MoonBot Strategies.pas:TStrategies.IsThereListingSell
fn listing_sell_helper_uses_short_moonshot_only_for_spot() {
    let mut s = StratsState::new();
    s.upsert_local_snapshot(snapshot_for_listing_checks(
        1,
        StrategyKind::MOON_SHOT,
        true,
        &[("Short", FieldValue::Bool(true))],
    ));

    assert!(s.has_listing_sell_strategy(StrategyActiveMode::UsingMoonProto, false));
    assert!(
        !s.has_listing_sell_strategy(StrategyActiveMode::UsingMoonProto, true),
        "Delphi skips the MoonShot/MoonHook Short fallback when cfg.IsFutures"
    );
}

#[test]
fn delete_removes_entry() {
    let mut s = StratsState::new();
    let mut fields = StrategyFields::new();
    fields.insert("StrategyName", FieldValue::String("A".to_string()));
    s.upsert_from_snapshot(&StrategySnapshot {
        strategy_id: 100,
        strategy_ver: 1,
        last_date: 1,
        checked: true,
        kind: 1,
        path: "F".into(),
        fields,
    });
    assert!(s.has_folder("F"));
    let ev = s
        .apply(StratCommand::Delete(StratDelete {
            strategy_id: 100,
            folder_path: "".into(),
        }))
        .expect("known strategy delete must emit a delete event");
    assert!(matches!(
        ev,
        StratEvent::Deleted {
            strategy_id: 100,
            strategy_deleted: true,
            folder_deleted: false,
            ..
        }
    ));
    assert!(s.get(100).is_none());
    assert!(s.snapshot(100).is_none());
    assert!(s.has_folder("F"));
}

#[test]
// parity: MoonBot MoonProtoClient.pas:TMoonProtoNetClient.ProcessStratCommand (Strategies.pas:DeleteStrategyByID)
fn delete_with_folder_path_deletes_strategy_then_empty_folder() {
    let mut s = StratsState::new();
    s.upsert_from_snapshot(&StrategySnapshot {
        strategy_id: 100,
        strategy_ver: 1,
        last_date: 1,
        checked: true,
        kind: 1,
        path: "Root/Sub".into(),
        fields: StrategyFields::new(),
    });

    let ev = s
        .apply(StratCommand::Delete(StratDelete {
            strategy_id: 100,
            folder_path: "Root/Sub".into(),
        }))
        .expect("known strategy/folder delete must emit a delete event");

    assert!(matches!(
        ev,
        StratEvent::Deleted {
            strategy_id: 100,
            ref folder_path,
            strategy_deleted: true,
            folder_deleted: true,
        } if folder_path == "Root/Sub"
    ));
    assert!(s.get(100).is_none());
    assert!(!s.has_folder("Root/Sub"));
    assert!(s.has_folder("Root"));
}

#[test]
// parity: MoonBot MoonProtoClient.pas:TMoonProtoNetClient.ProcessStratCommand (Strategies.pas:DeleteFolderByPath)
fn delete_zero_strategy_id_can_delete_empty_folder() {
    let mut s = StratsState::new();
    s.upsert_from_snapshot(&StrategySnapshot {
        strategy_id: 100,
        strategy_ver: 1,
        last_date: 1,
        checked: false,
        kind: 1,
        path: "Root/Sub".into(),
        fields: StrategyFields::new(),
    });
    s.apply(StratCommand::Delete(StratDelete {
        strategy_id: 100,
        folder_path: "".into(),
    }))
    .expect("known strategy delete must emit a delete event");
    assert!(s.has_folder("Root/Sub"));

    let ev = s
        .apply(StratCommand::Delete(StratDelete {
            strategy_id: 0,
            folder_path: "root/sub".into(),
        }))
        .expect("known empty folder delete must emit a delete event");

    assert!(matches!(
        ev,
        StratEvent::Deleted {
            strategy_id: 0,
            ref folder_path,
            strategy_deleted: false,
            folder_deleted: true,
        } if folder_path == "root/sub"
    ));
    assert!(!s.has_folder("Root/Sub"));
}

#[test]
// parity: MoonBot MoonProtoClient.pas:TMoonProtoNetClient.ProcessStratCommand (Strategies.pas:DeleteFolderByPath)
fn delete_folder_path_keeps_non_empty_folder() {
    let mut s = StratsState::new();
    s.upsert_from_snapshot(&StrategySnapshot {
        strategy_id: 100,
        strategy_ver: 1,
        last_date: 1,
        checked: false,
        kind: 1,
        path: "Root/Sub".into(),
        fields: StrategyFields::new(),
    });
    s.upsert_from_snapshot(&StrategySnapshot {
        strategy_id: 200,
        strategy_ver: 1,
        last_date: 1,
        checked: false,
        kind: 1,
        path: "Root/Sub/Child".into(),
        fields: StrategyFields::new(),
    });

    let ev = s
        .apply(StratCommand::Delete(StratDelete {
            strategy_id: 100,
            folder_path: "Root/Sub".into(),
        }))
        .expect("known strategy delete must emit a delete event");

    assert!(matches!(
        ev,
        StratEvent::Deleted {
            strategy_id: 100,
            strategy_deleted: true,
            folder_deleted: false,
            ..
        }
    ));
    assert!(s.has_folder("Root/Sub"));
    assert!(s.has_folder("Root/Sub/Child"));
}

#[test]
// parity: MoonBot MoonProtoClient.pas:TMoonProtoNetClient.ProcessStratCommand (Strategies.pas:DeleteStrategyByID)
fn delete_unknown_strategy_without_folder_change_is_ignored() {
    let mut s = StratsState::new();
    let ev = s.apply(StratCommand::Delete(StratDelete {
        strategy_id: 404,
        folder_path: "".into(),
    }));
    assert!(ev.is_none());
}

#[test]
fn checked_sync_delta() {
    let mut s = StratsState::new();
    s.upsert(1, 0, "");
    s.upsert(2, 0, "");
    // Delta: only id=1 → checked.
    let cmd = StratCommand::CheckedSync(StratCheckedSync {
        items: vec![StratCheckedItem {
            strategy_id: 1,
            checked: true,
        }],
        is_delta: true,
    });
    let ev = s.apply(cmd).expect("checked sync must emit a sync event");
    assert!(matches!(
        ev,
        StratEvent::CheckedSynced {
            changed: 1,
            is_delta: true
        }
    ));
    assert!(s.get(1).unwrap().checked);
    assert!(s.get(1).unwrap().prev_checked);
    // id=2 was not touched.
    assert!(!s.get(2).unwrap().checked);
    assert!(!s.get(2).unwrap().prev_checked);
}

#[test]
fn checked_sync_accepts_more_than_former_rust_cap() {
    let mut s = StratsState::new();
    for strategy_id in 1..=50_001u64 {
        s.upsert_checked_items(&[StratCheckedItem {
            strategy_id,
            checked: true,
        }]);
    }

    assert_eq!(s.len(), 50_001);
    assert!(s.get(50_001).unwrap().checked);
}

#[test]
fn apply_snapshot_decoded_upserts_strategies() {
    use crate::commands::strategy_serializer::{FieldValue, StrategyBatchBuilder};

    let schema = schema_for_strategy_name(&[5, 6]);
    let mut b = StrategyBatchBuilder::new(&schema);
    let mut fields1 = StrategyFields::new();
    fields1.insert("StrategyName", FieldValue::String("Strat-A".to_string()));
    b.write_strategy(&StrategySnapshot {
        strategy_id: 100,
        strategy_ver: 1,
        last_date: 1737000000000,
        checked: true,
        kind: 5,
        path: "F/A".into(),
        fields: fields1,
    });
    let mut fields2 = StrategyFields::new();
    fields2.insert("StrategyName", FieldValue::String("Strat-B".to_string()));
    b.write_strategy(&StrategySnapshot {
        strategy_id: 200,
        strategy_ver: 2,
        last_date: 1737000000001,
        checked: false,
        kind: 6,
        path: "F/B".into(),
        fields: fields2,
    });

    let payload = b.finalize();

    let mut s = StratsState::new();
    let batch = s.apply_snapshot_decoded(&payload).unwrap();
    assert_eq!(batch.strategies.len(), 2);

    let info100 = s.get(100).unwrap();
    assert_eq!(info100.last_date, 1737000000000);
    assert_eq!(&*info100.folder_path, "F/A");
    assert!(info100.checked);
    assert!(info100.prev_checked);
    assert_eq!(
        s.snapshot(100)
            .and_then(|snap| snap.fields.get("StrategyName")),
        Some(&FieldValue::String("Strat-A".to_string()))
    );

    let info200 = s.get(200).unwrap();
    assert_eq!(&*info200.folder_path, "F/B");
    assert!(!info200.checked);
    assert!(!info200.prev_checked);

    // Strategy fields are available through the returned batch
    assert_eq!(
        batch.strategies[0].fields.get("StrategyName"),
        Some(&FieldValue::String("Strat-A".to_string()))
    );
    let cache = s
        .snapshot_payload_cache
        .as_ref()
        .expect("complete incoming snapshot seeds serialized reply cache");
    assert_eq!(cache.client_max_last_date, 1737000000001);
    assert_eq!(cache.data, payload);
}

#[test]
fn in_place_complete_snapshot_seeds_serialized_reply_cache() {
    use crate::commands::strategy_serializer::{FieldValue, StrategyBatchBuilder};

    let schema = schema_for_strategy_name(&[5]);
    let mut fields = StrategyFields::new();
    fields.insert("StrategyName", FieldValue::String("Cached".to_string()));
    let mut b = StrategyBatchBuilder::new(&schema);
    b.write_strategy(&StrategySnapshot {
        strategy_id: 777,
        strategy_ver: 1,
        last_date: 1737000000042,
        checked: true,
        kind: 5,
        path: "Cache".into(),
        fields,
    });
    let payload = b.finalize();

    let mut s = StratsState::new();
    let count = s
        .apply_snapshot_decoded_with_mode_in_place(&payload, false)
        .unwrap();

    assert_eq!(count.count, 1);
    let cache = s
        .snapshot_payload_cache
        .as_ref()
        .expect("active complete snapshot seeds serialized reply cache");
    assert_eq!(cache.client_max_last_date, 1737000000042);
    assert_eq!(cache.data, payload);

    let ev = s
        .apply(StratCommand::CheckedSync(StratCheckedSync {
            items: vec![StratCheckedItem {
                strategy_id: 777,
                checked: true,
            }],
            is_delta: false,
        }))
        .expect("checked sync must emit a sync event");
    assert!(matches!(
        ev,
        StratEvent::CheckedSynced {
            changed: 0,
            is_delta: false
        }
    ));
    assert!(
        s.snapshot_payload_cache.is_some(),
        "no-op checked sync must not discard serialized reply cache"
    );

    let ev = s
        .apply(StratCommand::CheckedSync(StratCheckedSync {
            items: vec![StratCheckedItem {
                strategy_id: 777,
                checked: false,
            }],
            is_delta: true,
        }))
        .expect("checked sync must emit a sync event");
    assert!(matches!(
        ev,
        StratEvent::CheckedSynced {
            changed: 1,
            is_delta: true
        }
    ));
    assert!(
        s.snapshot_payload_cache.is_none(),
        "real checked change mutates serialized snapshot payload"
    );
}

#[test]
fn in_place_skipped_old_snapshot_does_not_seed_stale_reply_cache() {
    use crate::commands::strategy_serializer::{FieldValue, StrategyBatchBuilder};

    let mut current_fields = StrategyFields::new();
    current_fields.insert("StrategyName", FieldValue::String("Current".to_string()));
    let mut s = StratsState::new();
    s.upsert_from_snapshot(&StrategySnapshot {
        strategy_id: 777,
        strategy_ver: 7,
        last_date: 200,
        checked: true,
        kind: 5,
        path: "CurrentPath".into(),
        fields: current_fields,
    });

    let schema = schema_for_strategy_name(&[5]);
    let mut stale_fields = StrategyFields::new();
    stale_fields.insert("StrategyName", FieldValue::String("Stale".to_string()));
    let mut b = StrategyBatchBuilder::new(&schema);
    b.write_strategy(&StrategySnapshot {
        strategy_id: 777,
        strategy_ver: 6,
        last_date: 199,
        checked: false,
        kind: 5,
        path: "StalePath".into(),
        fields: stale_fields,
    });
    let stale_payload = b.finalize();

    let count = s
        .apply_snapshot_decoded_with_mode_in_place(&stale_payload, false)
        .unwrap();

    assert_eq!(count.count, 1);
    let info = s.get(777).unwrap();
    assert_eq!(info.strategy_ver, 7);
    assert_eq!(info.last_date, 200);
    assert_eq!(&*info.folder_path, "CurrentPath");
    assert!(info.checked);
    assert_eq!(
        s.snapshot(777)
            .and_then(|snap| snap.fields.get("StrategyName")),
        Some(&FieldValue::String("Current".to_string()))
    );
    assert!(
        s.snapshot_payload_cache.is_none(),
        "a skipped-old wire payload must not become the later local snapshot reply"
    );
}

#[test]
fn apply_snapshot_decoded_corrupted_returns_none() {
    let mut s = StratsState::new();
    // Invalid DEFLATE
    let result = s.apply_snapshot_decoded(&[0xFF, 0xFF, 0xFF, 0xFF]);
    assert!(result.is_none());
    assert!(s.is_empty());
}

#[test]
// parity: MoonBot MoonProtoClient.pas:TMoonProtoNetClient.ProcessStratCommand
fn full_snapshot_preserves_missing_strategies() {
    use crate::commands::strategy_serializer::{FieldValue, StrategyBatchBuilder};

    let mut old_fields = StrategyFields::new();
    old_fields.insert("StrategyName", FieldValue::String("Old".to_string()));
    let mut s = StratsState::new();
    s.upsert_from_snapshot(&StrategySnapshot {
        strategy_id: 1,
        strategy_ver: 1,
        last_date: 1,
        checked: true,
        kind: 1,
        path: "OldPath".into(),
        fields: old_fields,
    });

    let mut new_fields = StrategyFields::new();
    new_fields.insert("StrategyName", FieldValue::String("New".to_string()));
    let schema = schema_for_strategy_name(&[1]);
    let mut builder = StrategyBatchBuilder::new(&schema);
    builder.write_strategy(&StrategySnapshot {
        strategy_id: 2,
        strategy_ver: 1,
        last_date: 2,
        checked: false,
        kind: 1,
        path: "NewPath".into(),
        fields: new_fields,
    });

    let payload = builder.finalize();
    s.apply_snapshot_decoded_with_mode(&payload, true).unwrap();

    assert!(s.get(1).is_some());
    assert!(s.snapshot(1).is_some());
    assert_eq!(
        s.snapshot(1)
            .and_then(|snap| snap.fields.get("StrategyName")),
        Some(&FieldValue::String("Old".to_string()))
    );
    assert!(s.get(2).is_some());
    assert!(s.snapshot(2).is_some());
    assert!(
        s.snapshot_payload_cache.is_none(),
        "a subset payload must not be reused as full local snapshot reply"
    );
}

#[test]
// parity: MoonBot MoonProtoClient.pas:TMoonProtoNetClient.ProcessStratCommand
fn checked_sync_full_only_updates_items() {
    let mut s = StratsState::new();
    // Initially id=1 and id=2 are checked.
    s.upsert(1, 0, "");
    s.upsert(2, 0, "");
    s.by_id.get_mut(&1).unwrap().checked = true;
    s.by_id.get_mut(&1).unwrap().prev_checked = true;
    s.by_id.get_mut(&2).unwrap().checked = true;
    s.by_id.get_mut(&2).unwrap().prev_checked = true;
    // Delphi receive path does not clear omitted strategies. Full packets
    // are full because their constructor includes every strategy.
    let cmd = StratCommand::CheckedSync(StratCheckedSync {
        items: vec![StratCheckedItem {
            strategy_id: 1,
            checked: false,
        }],
        is_delta: false,
    });
    let ev = s.apply(cmd).expect("checked sync must emit a sync event");
    assert!(matches!(
        ev,
        StratEvent::CheckedSynced {
            changed: 1,
            is_delta: false
        }
    ));
    assert!(!s.get(1).unwrap().checked);
    assert!(!s.get(1).unwrap().prev_checked);
    assert!(s.get(2).unwrap().checked);
    assert!(s.get(2).unwrap().prev_checked);
}

#[test]
fn checked_sync_ignores_unknown_strategy() {
    let mut s = StratsState::new();
    s.upsert(1, 0, "");
    let cmd = StratCommand::CheckedSync(StratCheckedSync {
        items: vec![
            StratCheckedItem {
                strategy_id: 1,
                checked: true,
            },
            StratCheckedItem {
                strategy_id: 999,
                checked: true,
            },
        ],
        is_delta: true,
    });
    let ev = s.apply(cmd).expect("checked sync must emit a sync event");

    assert!(matches!(
        ev,
        StratEvent::CheckedSynced {
            changed: 1,
            is_delta: true
        }
    ));
    assert!(s.get(1).unwrap().checked);
    assert!(s.get(999).is_none());
}

#[test]
fn snapshot_does_not_roll_back_newer_existing_strategy() {
    use crate::commands::strategy_serializer::{FieldValue, StrategySnapshot};

    let mut s = StratsState::new();
    let mut fields = StrategyFields::new();
    fields.insert("StrategyName", FieldValue::String("Old".to_string()));
    s.upsert_from_snapshot(&StrategySnapshot {
        strategy_id: 100,
        strategy_ver: 7,
        last_date: 200,
        checked: true,
        kind: 1,
        path: "NewPath".into(),
        fields: fields.clone(),
    });

    let changed = s.upsert_from_snapshot(&StrategySnapshot {
        strategy_id: 100,
        strategy_ver: 6,
        last_date: 199,
        checked: false,
        kind: 1,
        path: "OldPath".into(),
        fields,
    });

    assert!(!changed);
    let info = s.get(100).unwrap();
    assert_eq!(info.strategy_ver, 7);
    assert_eq!(info.last_date, 200);
    assert_eq!(&*info.folder_path, "NewPath");
    assert!(info.checked);
    assert!(info.prev_checked);
}

#[test]
fn local_checked_delta_waits_for_matching_echo() {
    use crate::commands::strategy_serializer::{FieldValue, StrategySnapshot};

    let mut fields = StrategyFields::new();
    fields.insert("StrategyName", FieldValue::String("A".to_string()));
    let mut s = StratsState::new();
    s.upsert_from_snapshot(&StrategySnapshot {
        strategy_id: 100,
        strategy_ver: 1,
        last_date: 1,
        checked: true,
        kind: 1,
        path: "P".into(),
        fields,
    });
    assert!(s.checked_delta().is_empty());

    assert!(s.set_checked(100, false));
    assert_eq!(
        s.checked_delta(),
        vec![StratCheckedItem {
            strategy_id: 100,
            checked: false
        }]
    );

    let stale_echo = StratCommand::CheckedEcho(StratCheckedEcho {
        items: vec![StratCheckedItem {
            strategy_id: 100,
            checked: true,
        }],
    });
    assert!(matches!(
        s.apply(stale_echo)
            .expect("checked echo must emit an echo event"),
        StratEvent::CheckedEcho { count: 1 }
    ));
    assert_eq!(
        s.checked_delta(),
        vec![StratCheckedItem {
            strategy_id: 100,
            checked: false
        }]
    );

    let matching_echo = StratCommand::CheckedEcho(StratCheckedEcho {
        items: vec![StratCheckedItem {
            strategy_id: 100,
            checked: false,
        }],
    });
    let _ = s.apply(matching_echo);
    assert!(s.checked_delta().is_empty());
    assert!(!s.get(100).unwrap().prev_checked);
}

#[test]
fn snapshot_vec_preserves_delphi_list_order() {
    use crate::commands::strategy_serializer::StrategySnapshot;

    let mut s = StratsState::new();
    for strategy_id in [30, 10, 20] {
        s.upsert_local_snapshot(StrategySnapshot {
            strategy_id,
            strategy_ver: 1,
            last_date: strategy_id,
            checked: false,
            kind: 1,
            path: "".into(),
            fields: StrategyFields::new(),
        });
    }

    let ids: Vec<u64> = s
        .snapshot_vec()
        .into_iter()
        .map(|snapshot| snapshot.strategy_id)
        .collect();
    assert_eq!(ids, vec![30, 10, 20]);
}

#[test]
fn clone_shares_full_strategy_snapshots_until_mutation() {
    use crate::commands::strategy_serializer::{FieldValue, StrategySnapshot};

    let mut s = StratsState::new();
    let mut fields = StrategyFields::new();
    fields.insert(
        "Comment",
        FieldValue::String("heavy snapshot stays shared".to_string()),
    );
    s.upsert_local_snapshot(StrategySnapshot {
        strategy_id: 30,
        strategy_ver: 1,
        last_date: 30,
        checked: false,
        kind: 1,
        path: "".into(),
        fields,
    });

    let mut cloned = s.clone();
    assert!(Arc::ptr_eq(
        s.snapshots_by_id.get(&30).unwrap(),
        cloned.snapshots_by_id.get(&30).unwrap()
    ));

    assert!(cloned.set_checked(30, true));
    assert!(!Arc::ptr_eq(
        s.snapshots_by_id.get(&30).unwrap(),
        cloned.snapshots_by_id.get(&30).unwrap()
    ));
    assert!(!s.snapshot(30).unwrap().checked);
    assert!(cloned.snapshot(30).unwrap().checked);
}

#[test]
fn snapshot_applies_new_zero_version_strategy() {
    use crate::commands::strategy_serializer::{FieldValue, StrategySnapshot};

    let mut s = StratsState::new();
    let mut fields = StrategyFields::new();
    fields.insert("StrategyName", FieldValue::String("Zero".to_string()));

    let changed = s.upsert_from_snapshot(&StrategySnapshot {
        strategy_id: 100,
        strategy_ver: 0,
        last_date: 0,
        checked: true,
        kind: 1,
        path: "ZeroPath".into(),
        fields,
    });

    assert!(changed);
    let info = s.get(100).unwrap();
    assert_eq!(info.strategy_ver, 0);
    assert_eq!(info.last_date, 0);
    assert_eq!(&*info.folder_path, "ZeroPath");
    assert!(info.checked);
}

fn named_snapshot(strategy_ver: i32, last_date: u64, name: &str) -> StrategySnapshot {
    let mut fields = StrategyFields::new();
    fields.insert("StrategyName", FieldValue::String(name.to_string()));
    StrategySnapshot {
        strategy_id: 100,
        strategy_ver,
        last_date,
        checked: true,
        kind: 1,
        path: "Folder".into(),
        fields,
    }
}

fn encode_named_snapshot(schema: &StrategySchema, snapshot: &StrategySnapshot) -> Vec<u8> {
    let mut builder = crate::commands::strategy_serializer::StrategyBatchBuilder::new(schema);
    builder.write_strategy(snapshot);
    builder.finalize()
}

#[test]
fn manual_snapshot_replaces_own_rows_pending_edits_folders_and_outgoing_cache() {
    use crate::commands::strategy_serializer::{parse_strategy_batch, StrategyBatchBuilder};
    let schema = schema_for_strategy_name(&[1]);
    let own = named_snapshot(9, 900, "Local newer");
    let mut core = named_snapshot(1, 100, "Core wins");
    core.path = "Core/Child".into();
    core.checked = false;
    let mut other = core.clone();
    other.strategy_id = 200;
    let mut state = state_with_schema(&schema);
    let mut absent = own.clone();
    absent.strategy_id = 300;
    state.replace_with_snapshots(&[own.clone(), absent]);
    let mut draft = own;
    draft.last_date += 1;
    draft.fields.insert("StrategyName", FieldValue::String("Pending".into()));
    state.stage_local_snapshot_batch(vec![draft], crate::MoonTime::from_unix_millis(1), Instant::now());
    state.stage_local_folders(Some(&["Old/Empty".into()]), 1000);
    assert!(state.snapshot_payload_cache().is_some());
    assert!(!state.strategy_edits.is_empty());

    let mut builder = StrategyBatchBuilder::new(&schema);
    builder.write_strategy(&other);
    builder.write_strategy(&core);
    let snapshot = crate::commands::strat::StratSnapshot {
        server_epoch: 2, client_max_last_date: 100, full: true,
        data: builder.finalize(), folders_last_modified: 0, flags: 0,
    };
    state.replace_from_core(&snapshot).unwrap();
    assert!(state.get(300).is_none());
    assert_eq!(state.snapshots().map(|s| s.strategy_id).collect::<Vec<_>>(), [200, 100]);
    assert_eq!(state.snapshot(100).unwrap(), &core);
    assert_eq!(state.last_modified(), 2);
    assert_eq!(state.folders_last_modified(), 0);
    assert!(state.strategy_edits.is_empty());
    assert!(state.local_snapshots.is_none() && state.local_folders.is_none());
    assert!(!state.folder_paths().any(|p| p.starts_with("Old")));
    let reply = state.snapshot_payload_cache().unwrap();
    let decoded = parse_strategy_batch(&reply.data).unwrap();
    assert_eq!(decoded.strategies, [other, core]);

    let empty = crate::commands::strat::StratSnapshot {
        data: StrategyBatchBuilder::folder_payload(vec!["Empty/Kept".into()]),
        server_epoch: 0, ..snapshot
    };
    state.replace_from_core(&empty).unwrap();
    assert_eq!(state.snapshots().count(), 0);
    assert_eq!(state.last_modified(), 0);
    assert!(state.folder_paths().any(|p| p == "Empty/Kept"));
    let reply = state.snapshot_payload_cache().unwrap();
    assert!(parse_strategy_batch(&reply.data).unwrap().strategies.is_empty());
}

#[test]
fn malformed_manual_snapshot_preserves_all_retained_state() {
    let mut state = StratsState::new();
    let own = named_snapshot(9, 900, "Keep");
    state.replace_with_snapshots(std::slice::from_ref(&own));
    state.last_modified = 5;
    let bad = crate::commands::strat::StratSnapshot {
        server_epoch: 1, client_max_last_date: 0, full: true,
        data: vec![255], folders_last_modified: 0, flags: 0,
    };
    assert!(state.replace_from_core(&bad).is_none());
    assert_eq!(state.snapshots().count(), 1);
    assert_eq!(state.snapshot(100).unwrap(), &own);
    assert_eq!(state.last_modified(), 5);
}

#[test]
fn full_order_survives_skipped_rows_old_full_and_preserves_own_strategies() {
    let schema = schema_for_strategy_name(&[1]);
    let a = named_snapshot(1, 100, "A");
    let mut b = named_snapshot(1, 100, "B");
    b.strategy_id = 200;
    let mut own = named_snapshot(1, 100, "Own");
    own.strategy_id = 300;
    let mut state = state_with_schema(&schema);
    state.replace_with_snapshots(&[a.clone(), b.clone(), own]);
    let mut builder = crate::commands::strategy_serializer::StrategyBatchBuilder::new(&schema);
    builder.write_strategy(&b);
    builder.write_strategy(&a);
    let reordered = builder.finalize();
    let applied = state
        .apply_snapshot_decoded_with_mode_in_place(&reordered, true)
        .unwrap();
    assert_eq!(
        applied.order,
        [200, 100],
        "even skipped equal rows carry order"
    );
    state.apply_server_order(&applied.order, 2000, true);
    assert_eq!(
        state.snapshots().map(|s| s.strategy_id).collect::<Vec<_>>(),
        [200, 100, 300]
    );

    let newer_a = named_snapshot(1, 101, "A edited");
    let mut builder = crate::commands::strategy_serializer::StrategyBatchBuilder::new(&schema);
    builder.write_strategy(&newer_a);
    builder.write_strategy(&b);
    let old_order = builder.finalize();
    let applied = state
        .apply_snapshot_decoded_with_mode_in_place(&old_order, true)
        .unwrap();
    state.apply_server_order(&applied.order, 1999, true);
    assert_eq!(
        state.snapshot(100).unwrap().last_date,
        101,
        "old order must not reject fresh parameters"
    );
    assert_eq!(state.last_modified(), 2000);
    let cache = state.snapshot_payload_cache().unwrap();
    let decoded = crate::commands::strategy_serializer::parse_strategy_batch(&cache.data).unwrap();
    assert_eq!(
        decoded
            .strategies
            .iter()
            .map(|s| s.strategy_id)
            .collect::<Vec<_>>(),
        [200, 100, 300]
    );

    state.apply_server_order(&[100, 200], 2000, true);
    assert_eq!(
        state.snapshots().next().unwrap().strategy_id,
        200,
        "equal date cannot reorder"
    );
}

#[test]
fn canonical_order_updates_local_reply_without_losing_pending_parameters() {
    let a = named_snapshot(1, 100, "A");
    let mut b = named_snapshot(1, 100, "B");
    b.strategy_id = 200;
    let mut state = StratsState::new();
    state.replace_with_snapshots(&[a.clone(), b.clone()]);
    let edited_a = named_snapshot(1, 101, "A edited");
    state.stage_local_snapshot_batch(
        vec![edited_a.clone(), b.clone()],
        crate::MoonTime::now(),
        Instant::now(),
    );
    state.apply_server_order(&[200, 100], 10, true);
    assert!(state.local_order_matches(&[b.clone(), edited_a.clone()]));
    assert_eq!(state.local_snapshots.as_ref().unwrap()[1].last_date, 101);
    state.apply_server_order(&[100, 200], 11, false);
    assert!(
        state.local_order_matches(&[b, edited_a]),
        "a newer pending local order is not overwritten"
    );
}

#[test]
fn local_strategy_edit_keeps_confirmed_state_until_matching_core_echo() {
    let schema = schema_for_strategy_name(&[1]);
    let mut state = state_with_schema(&schema);
    state.upsert_from_snapshot(&named_snapshot(1, 100, "Confirmed"));
    let deadline = Instant::now() + Duration::from_secs(45);

    let stage = state.stage_local_snapshot_batch(
        vec![named_snapshot(2, 200, "Desired")],
        crate::MoonTime::from_unix_millis(1_000),
        deadline,
    );

    assert_eq!(stage.submitted, vec![100]);
    assert!(stage.superseded.is_empty());
    assert_eq!(
        state
            .snapshot(100)
            .unwrap()
            .fields
            .get_string("StrategyName"),
        Some("Confirmed")
    );
    let edit = state.strategy_edit(100).unwrap();
    assert_eq!(edit.status(), StrategyEditStatus::Pending);
    assert_eq!(
        edit.desired().fields.get_string("StrategyName"),
        Some("Desired")
    );
    let outgoing = state.snapshot_payload_cache().unwrap();
    let parsed = crate::commands::strategy_serializer::parse_strategy_batch(&outgoing.data)
        .expect("outgoing local strategy list must remain serializable");
    assert_eq!(
        parsed.strategies[0].fields.get_string("StrategyName"),
        Some("Desired")
    );

    let echo = named_snapshot(2, 200, "Desired");
    let outcome = state
        .apply_snapshot_decoded_with_mode_in_place(&encode_named_snapshot(&schema, &echo), false)
        .unwrap();
    assert_eq!(outcome.confirmed, vec![100]);
    assert!(outcome.superseded.is_empty());
    assert!(state.strategy_edit(100).is_none());
    assert_eq!(state.snapshot(100).unwrap(), &echo);
}

#[test]
fn newer_core_revision_supersedes_pending_strategy_edit() {
    let schema = schema_for_strategy_name(&[1]);
    let mut state = StratsState::new();
    state.upsert_from_snapshot(&named_snapshot(1, 100, "Confirmed"));
    state.stage_local_snapshot_batch(
        vec![named_snapshot(2, 200, "Desired")],
        crate::MoonTime::from_unix_millis(1_000),
        Instant::now() + Duration::from_secs(45),
    );

    let newer = named_snapshot(3, 300, "Core newer");
    let outcome = state
        .apply_snapshot_decoded_with_mode_in_place(&encode_named_snapshot(&schema, &newer), false)
        .unwrap();

    assert!(outcome.confirmed.is_empty());
    assert_eq!(outcome.superseded, vec![100]);
    assert!(state.strategy_edit(100).is_none());
    assert_eq!(state.snapshot(100).unwrap(), &newer);
}

#[test]
fn matching_revision_with_different_core_fields_is_reported_as_adjusted() {
    let schema = schema_for_strategy_name(&[1]);
    let mut state = StratsState::new();
    state.upsert_from_snapshot(&named_snapshot(1, 100, "Confirmed"));
    state.stage_local_snapshot_batch(
        vec![named_snapshot(2, 200, "Desired")],
        crate::MoonTime::from_unix_millis(1_000),
        Instant::now() + Duration::from_secs(45),
    );

    let adjusted = named_snapshot(2, 200, "Core canonical");
    let outcome = state
        .apply_snapshot_decoded_with_mode_in_place(
            &encode_named_snapshot(&schema, &adjusted),
            false,
        )
        .unwrap();

    assert!(outcome.confirmed.is_empty());
    assert_eq!(outcome.adjusted, vec![100]);
    assert!(outcome.superseded.is_empty());
    assert!(state.strategy_edit(100).is_none());
    assert_eq!(state.snapshot(100).unwrap(), &adjusted);
}

#[test]
fn omitted_schema_default_still_confirms_the_requested_strategy_value() {
    let schema = schema_for_strategy_name(&[1]);
    let mut state = state_with_schema(&schema);
    state.upsert_from_snapshot(&named_snapshot(1, 100, "Confirmed"));
    let desired = named_snapshot(2, 200, "");
    state.stage_local_snapshot_batch(
        vec![desired.clone()],
        crate::MoonTime::from_unix_millis(1_000),
        Instant::now() + Duration::from_secs(45),
    );

    let outcome = state
        .apply_snapshot_decoded_with_mode_in_place(&encode_named_snapshot(&schema, &desired), false)
        .unwrap();

    assert_eq!(outcome.confirmed, vec![100]);
    assert!(outcome.adjusted.is_empty());
    assert!(state.strategy_edit(100).is_none());
}

#[test]
fn earlier_echo_does_not_confirm_a_later_strategy_edit() {
    let schema = schema_for_strategy_name(&[1]);
    let mut state = StratsState::new();
    state.upsert_from_snapshot(&named_snapshot(1, 100, "Confirmed"));
    let deadline = Instant::now() + Duration::from_secs(45);
    state.stage_local_snapshot_batch(
        vec![named_snapshot(2, 200, "First edit")],
        crate::MoonTime::from_unix_millis(1_000),
        deadline,
    );
    state.stage_local_snapshot_batch(
        vec![named_snapshot(3, 300, "Second edit")],
        crate::MoonTime::from_unix_millis(1_100),
        deadline,
    );

    let first_echo = named_snapshot(2, 200, "First edit");
    let outcome = state
        .apply_snapshot_decoded_with_mode_in_place(
            &encode_named_snapshot(&schema, &first_echo),
            false,
        )
        .unwrap();
    assert!(outcome.confirmed.is_empty());
    assert!(outcome.superseded.is_empty());
    assert_eq!(state.snapshot(100).unwrap(), &first_echo);
    assert_eq!(state.strategy_edit(100).unwrap().desired().strategy_ver, 3);

    let second_echo = named_snapshot(3, 300, "Second edit");
    let outcome = state
        .apply_snapshot_decoded_with_mode_in_place(
            &encode_named_snapshot(&schema, &second_echo),
            false,
        )
        .unwrap();
    assert_eq!(outcome.confirmed, vec![100]);
    assert!(state.strategy_edit(100).is_none());
}

#[test]
fn timed_out_strategy_edit_can_still_be_confirmed_later() {
    let schema = schema_for_strategy_name(&[1]);
    let mut state = StratsState::new();
    state.upsert_from_snapshot(&named_snapshot(1, 100, "Confirmed"));
    let now = Instant::now();
    let desired = named_snapshot(2, 200, "Desired");
    state.stage_local_snapshot_batch(
        vec![desired.clone()],
        crate::MoonTime::from_unix_millis(1_000),
        now + Duration::from_secs(45),
    );

    assert!(state.tick_strategy_edit_timeouts(now).is_empty());
    assert_eq!(
        state.tick_strategy_edit_timeouts(now + Duration::from_secs(45)),
        vec![100]
    );
    assert_eq!(
        state.strategy_edit(100).unwrap().status(),
        StrategyEditStatus::TimedOut
    );

    let outcome = state
        .apply_snapshot_decoded_with_mode_in_place(&encode_named_snapshot(&schema, &desired), false)
        .unwrap();
    assert_eq!(outcome.confirmed, vec![100]);
    assert!(state.strategy_edit(100).is_none());
}
