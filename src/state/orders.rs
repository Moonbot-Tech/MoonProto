//! Canonical protocol-v4 order replica and terminal-facing order projection.

use crate::commands::market::{BaseCurrency, ExchangeCode};
use crate::commands::trade::*;
use crate::state::eps::EpsProfile;
use std::collections::HashMap;
use std::sync::Arc;

mod accessors;
mod actions;
mod apply_helpers;
mod maintenance;
mod guard;
mod model;
mod stop_loss;
pub use stop_loss::{StopLossOutcome, StopLossResult, StopLossTicket};
mod types;

pub use self::model::Order;
pub use self::guard::{OrderGuard, OrderTarget};
#[cfg(any(test, feature = "diagnostics"))]
#[doc(hidden)]
pub use self::types::ApplyResult;
pub use self::types::{
    MarketPositionProtection, OrderEvent, OrderTraceChartPoint, OrderTraceLine,
    PositionProtectionSide, SellReason,
};

const TARGET_CONFIRM_TIMEOUT_MS: i64 = 5_000;
const SELL_DONE_REMOVAL_GRACE_MS: i64 = 400;
const ORDER_TRACE_LINE_SHRINK_TO: usize = 800;
const ORDER_TRACE_LINE_SHRINK_INTERVAL_MS: i64 = 30_000;
const ORDER_TOMBSTONE_COUNT: usize = 128;

fn order_type_uses_buy_side(order_type: OrderType) -> bool {
    order_type == OrderType::Buy
}

#[derive(Debug, Clone)]
struct OrderMirror {
    desc: OrderDescription,
    state: CanonicalOrderState,
    seen_rev: [u64; ORDER_SECTION_COUNT],
    expected_hash: u32,
}

impl OrderMirror {
    fn new(desc: OrderDescription) -> Self {
        Self {
            desc,
            state: CanonicalOrderState::default(),
            seen_rev: [0; ORDER_SECTION_COUNT],
            expected_hash: 0,
        }
    }

    fn replica_rev(&self) -> u64 {
        self.seen_rev.iter().copied().max().unwrap_or(0)
    }

    fn is_exact(&self) -> bool {
        let rev = self.seen_rev[0];
        rev != 0 && self.seen_rev.iter().all(|seen| *seen == rev)
    }

    fn exact_rev(&self) -> u64 {
        if self.is_exact() { self.seen_rev[0] } else { 0 }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OrderRepair {
    pub order_id: u64,
    pub exact_rev: u64,
}

#[derive(Debug, Clone, Copy)]
struct PendingRemoval {
    uid: u64,
    due_ms: i64,
    instance_id: u64,
}

/// A known order waiting for its market to appear in the local directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParkedOrder {
    pub uid: u64,
    pub market_name: String,
    pub emulator_mode: bool,
    /// A finished order can still be waiting for its final update to be displayed.
    pub is_terminal: bool,
}

/// Persistent read model published to application snapshots.
///
/// `im::HashMap` keeps snapshot clones O(1) and copies only the changed trie
/// path when one order changes. Protocol mirrors and maintenance state are not
/// part of this value and therefore are never copied for UI publication.
#[derive(Debug, Clone)]
pub struct Orders {
    map: im::HashMap<u64, Arc<Order>>,
    parked: Option<Arc<Vec<ParkedOrder>>>,
    has_known_gaps: bool,
    eps_profile: EpsProfile,
}

impl Default for Orders {
    fn default() -> Self {
        Self {
            map: im::HashMap::new(),
            parked: None,
            has_known_gaps: false,
            eps_profile: EpsProfile::default(),
        }
    }
}

/// Mutable protocol/order-action state owned by the Active Lib runtime.
#[derive(Debug)]
pub(crate) struct OrderState {
    read: Orders,
    mirrors: HashMap<u64, OrderMirror>,
    // Highest missing revision per UID. Only the warning bit goes into snapshots.
    gaps: HashMap<u64, u64>,
    stop_loss_requests: HashMap<u64, stop_loss::PendingStopLoss>,
    pending_removals: Vec<PendingRemoval>,
    tombstones: [u64; ORDER_TOMBSTONE_COUNT],
    tombstone_index: usize,
    world_app_token: u64,
    route_currency: BaseCurrency,
    route_platform: ExchangeCode,
    next_pending_removal_ms: Option<i64>,
    next_replace_timeout_ms: Option<i64>,
    next_order_line_shrink_ms: i64,
}

impl std::ops::Deref for OrderState {
    type Target = Orders;

    fn deref(&self) -> &Self::Target {
        &self.read
    }
}

impl Default for OrderState {
    fn default() -> Self {
        Self::new()
    }
}

impl OrderState {
    pub(crate) fn new() -> Self {
        Self {
            read: Orders::default(),
            mirrors: HashMap::new(),
            gaps: HashMap::new(),
            stop_loss_requests: HashMap::new(),
            pending_removals: Vec::new(),
            tombstones: [0; ORDER_TOMBSTONE_COUNT],
            tombstone_index: 0,
            world_app_token: 0,
            route_currency: BaseCurrency::UNKNOWN,
            route_platform: ExchangeCode::None,
            next_pending_removal_ms: None,
            next_replace_timeout_ms: None,
            next_order_line_shrink_ms: ORDER_TRACE_LINE_SHRINK_INTERVAL_MS,
        }
    }

    pub(crate) fn set_eps_profile(&mut self, eps_profile: EpsProfile) {
        self.read.eps_profile = eps_profile;
    }

    pub(crate) fn set_route(&mut self, currency: BaseCurrency, platform: ExchangeCode) {
        self.route_currency = currency;
        self.route_platform = platform;
    }

    fn order_mut(&mut self, uid: u64) -> Option<&mut Order> {
        self.read.map.get_mut(&uid).map(Arc::make_mut)
    }

    fn order_arc(&self, uid: u64) -> Option<Arc<Order>> {
        self.read.map.get(&uid).cloned()
    }

    fn remove_order_arc(&mut self, uid: u64) -> Option<Arc<Order>> {
        self.finish_stop_loss(uid, StopLossOutcome::Unknown("order disappeared before confirmation"));
        self.read.map.remove(&uid)
    }

    pub(crate) fn read_model(&self) -> &Orders {
        &self.read
    }

    pub(crate) fn snapshot(&self) -> Orders {
        self.read.clone()
    }

    fn allocate_instance_id() -> u64 {
        // UI targets can outlive a client. Assign once per attachment, never on updates.
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT: AtomicU64 = AtomicU64::new(1);
        NEXT.fetch_add(1, Ordering::Relaxed)
    }

    fn section_seen(&self, uid: u64, section: usize) -> bool {
        self.mirrors
            .get(&uid)
            .is_some_and(|mirror| mirror.seen_rev[section] != 0)
    }

    fn is_tombstoned(&self, uid: u64) -> bool {
        uid != 0 && self.tombstones.contains(&uid)
    }

    fn record_tombstone(&mut self, uid: u64) {
        if uid == 0 || self.is_tombstoned(uid) {
            return;
        }
        self.tombstones[self.tombstone_index] = uid;
        self.tombstone_index = (self.tombstone_index + 1) & (ORDER_TOMBSTONE_COUNT - 1);
    }

    /// Apply one parsed order-channel command with the current transport/world
    /// identity. Returns true when a new waiting order needs a market list refresh.
    pub(crate) fn apply_protocol(
        &mut self,
        command: TradeCommand,
        now_ms: i64,
        server_token: u64,
        peer_app_token: u64,
        server_time_delta: f64,
        market_exists: &dyn Fn(&str) -> bool,
        events: &mut impl FnMut(OrderEvent),
        repairs: &mut Vec<OrderRepair>,
    ) -> bool {
        if server_token == 0 {
            return false;
        }
        self.ensure_world(peer_app_token, events);
        let mut needs_markets = false;

        match command {
            TradeCommand::OrderImage(image) => {
                let hash = state_hash(image.state_rev, &image.desc, &image.state);
                needs_markets = self.merge_state(
                    image.header.uid,
                    image.state_rev,
                    hash,
                    image.section_mask,
                    image.state,
                    Some(image.desc),
                    market_exists,
                    now_ms,
                    events,
                    repairs,
                );
            }
            TradeCommand::OrderPatch(patch) => {
                self.merge_state(
                    patch.header.uid,
                    patch.state_rev,
                    patch.state_hash,
                    patch.section_mask,
                    patch.state,
                    None,
                    market_exists,
                    now_ms,
                    events,
                    repairs,
                );
            }
            TradeCommand::OrdersSnapshot(snapshot) => {
                let mut catalog = Vec::with_capacity(snapshot.records.len());
                for record in snapshot.records {
                    let hash = state_hash(record.state_rev, &record.desc, &record.state);
                    catalog.push(OrderCatalogRecord {
                        order_id: record.order_id,
                        state_rev: record.state_rev,
                    });
                    needs_markets |= self.merge_state(
                        record.order_id,
                        record.state_rev,
                        hash,
                        record.section_mask,
                        record.state,
                        Some(record.desc),
                        market_exists,
                        now_ms,
                        events,
                        repairs,
                    );
                }
                self.process_cold_page(
                    snapshot.from_uid,
                    snapshot.range_end_uid,
                    &catalog,
                    events,
                    repairs,
                );
                events(OrderEvent::Snapshot);
            }
            TradeCommand::OrdersCatalog(catalog) => {
                self.process_cold_page(
                    catalog.from_uid,
                    catalog.range_end_uid,
                    &catalog.records,
                    events,
                    repairs,
                );
                events(OrderEvent::Snapshot);
            }
            TradeCommand::OrderNotFound(header) => self.apply_gone(header.uid, events),
            TradeCommand::OrderTracePoint(mut point) => {
                point.adjust_time(server_time_delta);
                if self.mirrors.contains_key(&point.market.base.uid) {
                    if let Some(order) = self.order_mut(point.market.base.uid) {
                        Self::apply_trace_line(order, &point);
                        events(OrderEvent::TracePoint { uid: order.uid });
                    }
                }
            }
            TradeCommand::CorridorUpdate(corridor) => {
                let uid = corridor.market.base.uid;
                if self.mirrors.contains_key(&uid) {
                    if let Some(order) = self.order_mut(uid) {
                        order.is_moon_shot = true;
                        order.corridor_price_down = corridor.price_down;
                        order.corridor_price_up = corridor.price_up;
                        events(OrderEvent::CorridorChanged(uid));
                    }
                }
            }
            _ => {}
        }
        if needs_markets {
            events(OrderEvent::ParkedChanged);
        }
        self.publish_gap_status(events);
        needs_markets
    }

    fn publish_gap_status(&mut self, events: &mut impl FnMut(OrderEvent)) {
        let has_gaps = !self.gaps.is_empty();
        if self.read.has_known_gaps != has_gaps {
            self.read.has_known_gaps = has_gaps;
            events(OrderEvent::GapsChanged { has_gaps });
        }
    }

    pub(crate) fn ensure_world(&mut self, peer_app_token: u64, events: &mut impl FnMut(OrderEvent)) {
        if peer_app_token == 0 || peer_app_token == self.world_app_token {
            return;
        }
        for order in self.read.map.values() {
            events(OrderEvent::Removed(Arc::clone(order)));
        }
        self.interrupt_stop_losses();
        if self.read.parked.take().is_some() {
            events(OrderEvent::ParkedChanged);
        }
        self.read.map.clear();
        self.mirrors.clear();
        self.gaps.clear();
        self.publish_gap_status(events);
        self.pending_removals.clear();
        self.next_pending_removal_ms = None;
        self.next_replace_timeout_ms = None;
        self.tombstones.fill(0);
        self.tombstone_index = 0;
        self.world_app_token = peer_app_token;
    }

    /// Attach mirrors that arrived before their market was present locally.
    /// The protocol replica remains complete while parked; market-list growth
    /// only materializes its current canonical state for terminal consumers.
    pub(crate) fn rescan_parked(
        &mut self,
        now_ms: i64,
        market_exists: &dyn Fn(&str) -> bool,
        events: &mut impl FnMut(OrderEvent),
    ) {
        let Some(mut parked) = self.read.parked.take() else { return };
        let before = parked.len();
        Arc::make_mut(&mut parked).retain(|row| {
            if !market_exists(&row.market_name) {
                return true;
            }
            self.attach(row.uid, now_ms, events);
            false
        });
        if parked.len() != before {
            events(OrderEvent::ParkedChanged);
        }
        if !parked.is_empty() {
            self.read.parked = Some(parked);
        }
    }

    fn attach(&mut self, uid: u64, now_ms: i64, events: &mut impl FnMut(OrderEvent)) {
        let mirror = &self.mirrors[&uid];
        let order = Arc::new(Order::from_canonical(
            uid,
            &mirror.desc,
            Self::allocate_instance_id(),
            self.route_currency,
            self.route_platform,
            &mirror.state,
        ));
        let terminal = order.status.is_terminal() && mirror.is_exact();
        self.read.map.insert(uid, Arc::clone(&order));
        events(OrderEvent::Created(order));
        if terminal {
            self.mark_pending_removal(uid, now_ms);
        }
    }

    fn remove_parked(&mut self, uid: u64, events: &mut impl FnMut(OrderEvent)) {
        let Some(rows) = &mut self.read.parked else { return };
        let Some(index) = rows.iter().position(|row| row.uid == uid) else { return };
        if rows.len() == 1 {
            self.read.parked = None;
        } else {
            Arc::make_mut(rows).swap_remove(index);
        }
        events(OrderEvent::ParkedChanged);
    }

    #[allow(clippy::too_many_arguments)]
    fn merge_state(
        &mut self,
        order_id: u64,
        revision: u64,
        expected_hash: u32,
        mask: u16,
        incoming: CanonicalOrderState,
        desc: Option<OrderDescription>,
        market_exists: &dyn Fn(&str) -> bool,
        now_ms: i64,
        events: &mut impl FnMut(OrderEvent),
        repairs: &mut Vec<OrderRepair>,
    ) -> bool {
        let is_image = desc.is_some();
        let is_new = !self.mirrors.contains_key(&order_id);
        if is_new {
            if self.is_tombstoned(order_id) {
                return false;
            }
            let Some(desc) = desc else {
                record_gap(&mut self.gaps, order_id, revision);
                push_repair(repairs, order_id, 0);
                return false;
            };
            self.mirrors.insert(order_id, OrderMirror::new(desc));
        } else if let Some(desc) = desc.as_ref() {
            if self
                .mirrors
                .get(&order_id)
                .is_some_and(|mirror| mirror.desc != *desc)
            {
                log::warn!(target: "moonproto::orders", "drop order image {}: description mismatch", order_id);
                return false;
            }
        }

        let mirror = self.mirrors.get_mut(&order_id).expect("mirror exists");
        let (applied_mask, exact) = {
            let previous_rev = mirror.replica_rev();
            if revision > previous_rev {
                mirror.expected_hash = expected_hash;
            }
            let mut applied_mask = 0u16;
            for section in 0..ORDER_SECTION_COUNT {
                let carries = is_image || mask & (1 << section) != 0;
                if carries && revision > mirror.seen_rev[section] {
                    mirror.state.copy_section_from(&incoming, section);
                    mirror.seen_rev[section] = revision;
                    applied_mask |= 1 << section;
                }
            }
            let replica_rev = if applied_mask != 0 {
                previous_rev.max(revision)
            } else {
                previous_rev
            };
            let proof_matches =
                state_hash(replica_rev, &mirror.desc, &mirror.state) == mirror.expected_hash;
            if proof_matches {
                mirror.seen_rev.fill(replica_rev);
                if !self.gaps.is_empty() && self.gaps.get(&order_id).is_some_and(|&rev| replica_rev >= rev) {
                    self.gaps.remove(&order_id);
                }
            } else {
                record_gap(&mut self.gaps, order_id, replica_rev);
                push_repair(repairs, order_id, 0);
            }
            let exact = if proof_matches {
                replica_rev != 0
            } else {
                mirror.is_exact()
            };
            (applied_mask, exact)
        };

        if is_new || !self.read.map.contains_key(&order_id) {
            let market_name = mirror.desc.market_name();
            if market_exists(&market_name) {
                if !is_new {
                    self.remove_parked(order_id, events);
                }
                self.attach(order_id, now_ms, events);
            } else if is_new {
                let rows = self.read.parked.get_or_insert_with(Default::default);
                Arc::make_mut(rows).push(ParkedOrder {
                    uid: order_id,
                    market_name,
                    emulator_mode: mirror.desc.emulator(),
                    is_terminal: mirror.state.is_terminal(),
                });
                return true;
            } else if applied_mask & (1 << OSEC_PHASE) != 0 {
                let rows = self.read.parked.as_mut().expect("unattached mirror");
                let terminal = mirror.state.is_terminal();
                if let Some(i) = rows.iter().position(|row| row.uid == order_id && row.is_terminal != terminal) {
                    Arc::make_mut(rows)[i].is_terminal = terminal;
                    events(OrderEvent::ParkedChanged);
                }
            }
        } else if applied_mask != 0 {
            let entry = self.read.map.get_mut(&order_id).unwrap();
            Arc::make_mut(entry).apply_canonical(&mirror.state, applied_mask);
            let terminal = exact && entry.status.is_terminal();
            events(OrderEvent::Updated(Arc::clone(entry)));
            if terminal {
                self.mark_pending_removal(order_id, now_ms);
            }
        }
        false
    }

    fn process_cold_page(
        &mut self,
        from_uid: u64,
        range_end_uid: u64,
        catalog: &[OrderCatalogRecord],
        events: &mut impl FnMut(OrderEvent),
        repairs: &mut Vec<OrderRepair>,
    ) {
        let missing_from_page = |uid| {
            uid >= from_uid && (range_end_uid == 0 || uid <= range_end_uid)
                && catalog.binary_search_by_key(&uid, |record| record.order_id).is_err()
        };
        // An unseen UID can leave the live catalog before its image arrives.
        // Existing mirrors still need proof or Gone.
        if !self.gaps.is_empty() {
            self.gaps.retain(|&uid, _| self.mirrors.contains_key(&uid) || !missing_from_page(uid));
        }
        for item in catalog {
            let Some(mirror) = self.mirrors.get(&item.order_id) else {
                if !self.is_tombstoned(item.order_id) {
                    record_gap(&mut self.gaps, item.order_id, item.state_rev);
                    push_repair(repairs, item.order_id, 0);
                }
                continue;
            };
            let exact_rev = mirror.exact_rev();
            if exact_rev != 0 && mirror.state.is_terminal() {
                continue;
            }
            if exact_rev == 0 || exact_rev != item.state_rev {
                // A delayed catalog still triggers the usual check, but cannot put us behind.
                if exact_rev < item.state_rev {
                    record_gap(&mut self.gaps, item.order_id, item.state_rev);
                }
                push_repair(repairs, item.order_id, exact_rev);
            } else if let Some(entry) = self.read.map.get_mut(&item.order_id) {
                Arc::make_mut(entry).apply_canonical(&mirror.state, ORDER_RECONCILE_MASK);
                events(OrderEvent::Updated(Arc::clone(entry)));
            }
        }

        for (&uid, mirror) in &self.mirrors {
            if missing_from_page(uid) {
                let exact_rev = mirror.exact_rev();
                if exact_rev == 0 || !mirror.state.is_terminal() {
                    push_repair(repairs, uid, exact_rev);
                }
            }
        }
    }

    fn apply_gone(&mut self, order_id: u64, events: &mut impl FnMut(OrderEvent)) {
        self.gaps.remove(&order_id);
        let Some(mirror) = self.mirrors.get(&order_id) else {
            self.record_tombstone(order_id);
            return;
        };
        if mirror.state.is_terminal() {
            return;
        }
        self.mirrors.remove(&order_id);
        self.pending_removals
            .retain(|pending| pending.uid != order_id);
        self.record_tombstone(order_id);
        if let Some(order) = self.remove_order_arc(order_id) {
            events(OrderEvent::Removed(order));
        } else {
            self.remove_parked(order_id, events);
        }
    }
}

fn record_gap(gaps: &mut HashMap<u64, u64>, order_id: u64, revision: u64) {
    let required = gaps.entry(order_id).or_default();
    *required = (*required).max(revision);
}

fn push_repair(repairs: &mut Vec<OrderRepair>, order_id: u64, exact_rev: u64) {
    // Delphi appends repair intents linearly and sends them after releasing the
    // mirror lock. Duplicate snapshot/proof requests are harmless and cheaper
    // than an O(R^2) uniqueness scan on a large cold page.
    repairs.push(OrderRepair {
        order_id,
        exact_rev,
    });
}

#[cfg(test)]
mod tests;
