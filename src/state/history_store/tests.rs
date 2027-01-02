use super::config::scale_capacity_rounded_to_8;
use super::*;
use crate::commands::market::ExchangeCode;
use crate::state::history::{CandleVolumeSnapshot, DerivedDeltaSnapshot};
use crate::time::SECONDS_PER_DAY;

fn trade(time: f64, price: f32, qty: f32) -> TradeHistoryRow {
    TradeHistoryRow {
        time: mt(time),
        price,
        qty,
    }
}

fn mt(days: f64) -> MoonTime {
    crate::state::history::moon_time_from_delphi_days(days)
}

#[test]
fn compact_history_baselines_scale_without_host_memory_or_exchange() {
    for (requested, percent) in [(0, 75), (75, 75), (100, 100), (150, 150), (200, 200), (800, 200)] {
        let sizing = MarketHistorySizing::compact_with_budget_percent(requested);
        assert!(sizing.is_compact());
        let config = sizing.resolve(None);
        assert_eq!(config, MarketHistorySizing::CompactBudgetPercent(requested).resolve(None));
        assert_eq!(config, sizing.resolve(Some(ExchangeCode::FBinance)));
        assert_eq!(config, sizing.resolve(Some(ExchangeCode::Gate)));
        assert_eq!(config.futures_trades_capacity, 5_000 * percent / 100);
        assert_eq!(config.spot_trades_capacity, config.futures_trades_capacity);
        assert_eq!(config.last_price_capacity, 1_000 * percent / 100);
        assert_eq!(config.liquidation_capacity, config.last_price_capacity);
        assert_eq!(config.mini_candles_capacity, config.last_price_capacity);
        assert_eq!(config.mm_orders_capacity, 0);
        assert_eq!(config.candles_5m_capacity, 0);
        // Includes both trade tapes, both price lines, liquidations and minis.
        assert_eq!(config.estimated_bytes_per_market(), 240_000 * percent / 100);
    }
    assert_eq!(
        MarketHistorySizing::Compact.resolve(None),
        MarketHistorySizing::compact_with_budget_percent(100).resolve(None),
    );
    assert!(!MarketHistorySizing::Auto.is_compact());
}

#[test]
fn compact_scope_eviction_releases_storage_and_reselection_starts_empty() {
    let mut registry = MarketHistoryRegistry::new(MarketHistorySizing::Compact.resolve(None));
    let names = ["BTCUSDT", "ETHUSDT", "SOLUSDT"];
    registry.configure_markets(&names, Some(&TradeStorageScope::from_markets(["BTCUSDT", "ETHUSDT"])));
    let store = registry.get_mut("BTCUSDT").unwrap();
    store.append_futures_trade(trade(45_000.0, 100.0, 1.0));
    let held = store.read_handle();
    let weak = Arc::downgrade(&held.inner);
    registry.get_mut("ETHUSDT").unwrap().append_futures_trade(trade(45_000.0, 200.0, 1.0));

    registry.configure_markets(&names, Some(&TradeStorageScope::from_markets(["ETHUSDT", "SOLUSDT"])));
    assert!(registry.readers("BTCUSDT").is_none());
    assert!(weak.upgrade().is_some(), "application-held readers still own their old storage");
    drop(held);
    assert!(weak.upgrade().is_none(), "no hidden owner retains an evicted market");
    assert_eq!(registry.readers("ETHUSDT").unwrap().futures_trades.unwrap().bounds().len, 1);

    registry.configure_markets(&names, Some(&TradeStorageScope::from_markets(["BTCUSDT"])));
    let readers = registry.readers("BTCUSDT").unwrap();
    let ring = readers.futures_trades.unwrap();
    assert_eq!(ring.capacity(), 5_000);
    assert_eq!(ring.bounds().len, 0);
    assert!(!ring.is_allocated());
    assert!(readers.mm_orders.is_none() && readers.candles_5m.is_none());
    let weak = Arc::downgrade(&registry.read_handle("BTCUSDT").unwrap().inner);
    registry.configure_markets(&names, None);
    assert!(registry.is_empty());
    assert!(weak.upgrade().is_none());
}

#[test]
fn market_history_backfill_splices_live_tail_and_clips() {
    let mut store = MarketHistoryStore::new(MarketHistoryConfig {
        futures_trades_capacity: 3,
        spot_trades_capacity: 0,
        liquidation_capacity: 0,
        mm_orders_capacity: 0,
        last_price_capacity: 0,
        mini_candles_capacity: 0,
        candles_5m_capacity: 0,
    });
    let duplicate = trade(45_000.03, 103.0, 3.0);
    store.append_futures_trade(duplicate);
    store.append_futures_trade(trade(45_000.04, 104.0, 4.0));

    let summary = store.merge_market_history_archive(
        &crate::commands::market_history::MarketHistoryArchive {
            futures_trades: vec![
                trade(45_000.01, 101.0, 1.0),
                trade(45_000.02, 102.0, 2.0),
                duplicate,
            ],
            ..Default::default()
        },
        mt(45_000.04),
    );

    let reader = store.readers().futures_trades.unwrap();
    let mut rows = Vec::new();
    reader.copy_last(reader.capacity(), &mut rows);
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].price, 102.0);
    assert_eq!(rows[1], duplicate);
    assert_eq!(rows[2].price, 104.0);
    assert_eq!(summary.received.futures_trades, 3);
    assert_eq!(summary.retained.futures_trades, 3);
    assert_eq!(summary.received_trade_range, Some((mt(45_000.01), mt(45_000.03))));
    // The received range includes the clipped row and excludes the newer live tail.
    let empty = store.merge_market_history_archive(&Default::default(), mt(45_000.04));
    assert_eq!(empty.received.futures_trades, 0);
    assert_eq!(empty.received_trade_range, None);
    let mut after = Vec::new();
    reader.copy_last(reader.capacity(), &mut after);
    assert_eq!(after, rows);
}

fn archive_trade(ms: i64, qty: f32) -> TradeHistoryRow {
    TradeHistoryRow { time: MoonTime::from_unix_millis(ms), price: 100.0, qty }
}

fn archive_trade_store() -> MarketHistoryStore {
    MarketHistoryStore::new(MarketHistoryConfig {
        futures_trades_capacity: 32,
        spot_trades_capacity: 0,
        liquidation_capacity: 0,
        mm_orders_capacity: 0,
        last_price_capacity: 0,
        mini_candles_capacity: 0,
        candles_5m_capacity: 0,
    })
}

#[test]
fn archive_splice_restores_short_history_without_counting_mini_trades_twice() {
    let cfg = MarketHistorySizing::Compact.resolve(None);
    let rows: Vec<_> = (0..2_002).map(|i| TradeHistoryRow {
        time: MoonTime::from_unix_millis(1_000 + i * 100), price: 1., qty: 1.,
    }).collect();
    let mut store = MarketHistoryStore::new(cfg);
    for &row in &rows { store.append_futures_trade(row); }
    let readers = store.readers();
    let tape = readers.futures_trades.unwrap();
    let minis = readers.mini_candles.unwrap();
    for first in [0, 1, 1, 0, 0] {
        store.set_short(cfg, true);
        store.set_short(cfg, false);
        let archive = crate::commands::market_history::MarketHistoryArchive {
            futures_trades: rows[first..].to_vec(), ..Default::default()
        };
        let summary = store.merge_market_history_archive(&archive, rows.last().unwrap().time);
        let mut groups = Vec::new();
        let mut ticks = Vec::new();
        minis.copy_last(minis.capacity(), &mut groups);
        tape.copy_last(tape.capacity(), &mut ticks);
        let boundary = groups.last().map_or(MoonTime::MIN, |g| g.time);
        let volume = groups.iter().map(|g| g.buy_vol + g.sell_vol).sum::<f32>()
            + ticks.iter().filter(|t| t.time > boundary).map(|t| t.traded_value()).sum::<f32>();
        assert_eq!(volume, 2_002., "archive starts at index {first}");
        assert_eq!(store.rolling_volumes_snapshot(rows.last().unwrap().time).five_minutes.total_value(), 2_002.);
        if first == 0 {
            assert!(groups.is_empty());
            assert_eq!(ticks, rows);
        } else {
            assert_eq!(groups.len(), 1);
            assert_eq!(groups[0].cnt, 2);
            assert_eq!(ticks, rows[2..]);
        }
        assert_eq!(summary.received.futures_trades, rows.len() - first);
        assert_eq!(summary.retained.futures_trades, ticks.len());
        assert_eq!(summary.retained.mini_candles, groups.len());
    }
}

#[test]
fn archive_splice_aligns_differently_grouped_minis_and_pending_evictions() {
    let cfg = MarketHistoryConfig { futures_trades_capacity: 3, mini_candles_capacity: 8, ..Default::default() };
    let mut store = MarketHistoryStore::new(cfg);
    let rows: Vec<_> = (1..=5).map(|i| archive_trade(i * 100, if i == 1 { -1. } else { 1. })).collect();
    for &row in &rows { store.append_futures_trade(row); }
    let archive = crate::commands::market_history::MarketHistoryArchive {
        futures_trades: rows[2..].to_vec(),
        mini_candles: vec![MiniCandle {
            time: rows[1].time, cnt: 1, buy_vol: 100., min_price: 100., max_price: 100., ..Default::default()
        }],
        ..Default::default()
    };
    let readers = store.readers();
    let mut minis = Vec::new();
    for _ in 0..2 {
        store.merge_market_history_archive(&archive, rows.last().unwrap().time);
        readers.mini_candles.as_ref().unwrap().copy_last(8, &mut minis);
        assert_eq!(minis.len(), 1);
        assert_eq!((minis[0].cnt, minis[0].buy_vol, minis[0].sell_vol), (2, 100., 100.));
        assert_eq!(store.pending_evicted_futures_for_compaction(), 0);
    }
}

#[test]
fn archive_splice_stops_at_the_next_group_and_keeps_the_capacity_boundary() {
    let cfg = MarketHistorySizing::Compact.resolve(None);
    let mut store = MarketHistoryStore::new(cfg);
    let rows: Vec<_> = (1..=2_054).map(|i| archive_trade(i * 100, 1.)).collect();
    for &row in &rows { store.append_futures_trade(row); }
    let readers = store.readers();
    let tape = readers.futures_trades.unwrap();
    let mut ticks = Vec::new();
    let mut minis = Vec::new();
    for (short, from, expected_groups, expected_first) in [
        (true, 0, 2, 54),    // A backfill in flight at demotion still respects capacity.
        (false, 50, 1, 51),  // The trade exactly five seconds from the anchor belongs to it.
        (false, 51, 1, 51),
        (false, 0, 0, 0),
    ] {
        store.set_short(cfg, short);
        let archive = crate::commands::market_history::MarketHistoryArchive {
            futures_trades: rows[from..].to_vec(), ..Default::default()
        };
        store.merge_market_history_archive(&archive, rows.last().unwrap().time);
        readers.mini_candles.as_ref().unwrap().copy_last(8, &mut minis);
        tape.copy_last(tape.capacity(), &mut ticks);
        assert_eq!(minis.len(), expected_groups);
        assert_eq!(ticks, rows[expected_first..]);
        assert_eq!(minis.iter().map(|m| m.cnt as usize).sum::<usize>() + ticks.len(), rows.len());
    }
}

#[test]
fn archive_splice_keeps_one_aggregation_per_time_region_and_rebuilds_volume() {
    let mut store = archive_trade_store();
    let live = [
        archive_trade(500, 1.0),
        archive_trade(1_000, 3.0), archive_trade(1_100, 7.0),
        archive_trade(2_000, 2.0), archive_trade(2_000, 4.0),
        archive_trade(3_000, 5.0), archive_trade(3_000, 5.0),
        archive_trade(4_000, -2.0),
    ];
    for row in live { store.append_futures_trade(row); }
    let archive = crate::commands::market_history::MarketHistoryArchive {
        futures_trades: vec![archive_trade(1_000, 10.0), archive_trade(2_000, 6.0), archive_trade(3_000, 10.0)],
        ..Default::default()
    };
    // Archive owns <= 2000ms; the live tape owns > 2000ms, including identical rows.
    let expected = [live[0], archive.futures_trades[0], archive.futures_trades[1], live[5], live[6], live[7]];
    for _ in 0..3 {
        store.merge_market_history_archive(&archive, MoonTime::from_unix_millis(4_000));
        let mut rows = Vec::new();
        store.readers().futures_trades.unwrap().copy_last(32, &mut rows);
        assert_eq!(rows, expected);
        assert_eq!(store.rolling_volumes_snapshot(MoonTime::from_unix_millis(4_000)).one_minute.total_value(), 2_900.0);
    }
    // A late live aggregate must not be appended inside the archive-owned interval.
    assert_eq!(store.append_futures_trade(archive_trade(2_000, 6.0)), None);
    assert!(store.append_futures_trade(archive_trade(4_000, -3.0)).is_some());
    assert_eq!(store.rolling_volumes_snapshot(MoonTime::from_unix_millis(4_000)).one_minute.total_value(), 3_200.0);
}

#[test]
fn archive_splice_handles_empty_short_and_nonmonotonic_inputs() {
    let a = archive_trade;
    let cases = [
        (vec![], vec![a(1_000, 2.0), a(2_000, 3.0)], vec![a(1_000, 2.0), a(2_000, 3.0)]),
        (vec![a(1_000, 2.0), a(1_000, 2.0)], vec![], vec![a(1_000, 2.0), a(1_000, 2.0)]),
        // Newly selected pair: do not discard archive rows before live capture started.
        (vec![a(2_900, 4.0), a(3_100, 5.0)], vec![a(2_500, 2.0), a(2_900, 4.0), a(3_000, 1.0)],
            vec![a(2_500, 2.0), a(2_900, 4.0), a(3_100, 5.0)]),
        // Live has not caught up: take the complete archive, not an incomplete tail.
        (vec![a(1_000, 2.0)], vec![a(1_000, 3.0), a(3_000, 4.0)], vec![a(1_000, 3.0), a(3_000, 4.0)]),
        // Disjoint intervals preserve both. Arrival order need not be chronological.
        (vec![a(5_000, 5.0), a(4_000, 4.0)], vec![a(2_000, 2.0), a(1_000, 1.0)],
            vec![a(1_000, 1.0), a(2_000, 2.0), a(4_000, 4.0), a(5_000, 5.0)]),
        // Keep every archived row at the boundary, not just one row with that timestamp.
        (vec![a(1_000, 3.0), a(3_000, 4.0)], vec![a(1_000, 1.0), a(1_000, 2.0), a(2_000, 4.0)],
            vec![a(1_000, 1.0), a(1_000, 2.0), a(3_000, 4.0)]),
    ];
    for (live, archived, expected) in cases {
        let mut store = archive_trade_store();
        for row in live { store.append_futures_trade(row); }
        store.merge_market_history_archive(&crate::commands::market_history::MarketHistoryArchive {
            futures_trades: archived, ..Default::default()
        }, MoonTime::from_unix_millis(6_000));
        let mut rows = Vec::new();
        store.readers().futures_trades.unwrap().copy_last(32, &mut rows);
        assert_eq!(rows, expected);
    }
}

#[test]
fn archive_splice_does_not_advance_cutoff_when_no_archive_rows_are_used() {
    let mut store = archive_trade_store();
    store.append_futures_trade(archive_trade(1_000, 1.0));
    store.append_futures_trade(archive_trade(3_000, 2.0));
    store.merge_market_history_archive(&crate::commands::market_history::MarketHistoryArchive {
        futures_trades: vec![archive_trade(2_500, 2.0)], ..Default::default()
    }, MoonTime::from_unix_millis(3_000));
    assert!(store.append_futures_trade(archive_trade(1_100, 3.0)).is_some());
}

#[test]
fn archive_splice_older_reply_does_not_move_late_packet_boundary_backwards() {
    let mut store = archive_trade_store();
    store.merge_market_history_archive(&crate::commands::market_history::MarketHistoryArchive {
        futures_trades: vec![archive_trade(1_000, 1.0), archive_trade(3_000, 2.0)], ..Default::default()
    }, MoonTime::from_unix_millis(4_000));
    store.merge_market_history_archive(&crate::commands::market_history::MarketHistoryArchive {
        futures_trades: vec![archive_trade(1_000, 1.0), archive_trade(2_000, 3.0)], ..Default::default()
    }, MoonTime::from_unix_millis(4_000));
    let mut rows = Vec::new();
    store.readers().futures_trades.unwrap().copy_last(32, &mut rows);
    assert_eq!(rows, vec![archive_trade(1_000, 1.0), archive_trade(3_000, 2.0)]);
    assert_eq!(store.append_futures_trade(archive_trade(2_500, 3.0)), None);
    assert!(store.append_futures_trade(archive_trade(3_001, 4.0)).is_some());
}

#[test]
fn auto_config_matches_production_depth_and_ignores_unused_market_count() {
    let total = 64 * GB;
    let one_market = MarketHistoryConfig::from_total_memory_bytes(total, 1);
    let thousand_markets = MarketHistoryConfig::from_total_memory_bytes(total, 1_000);

    assert_eq!(one_market, thousand_markets);
    assert_eq!(one_market.futures_trades_capacity, 44_000);
    assert_eq!(one_market.spot_trades_capacity, 44_000);
    assert_eq!(one_market.liquidation_capacity, 27_280);
    assert_eq!(one_market.mm_orders_capacity, 25_000);
    assert_eq!(one_market.last_price_capacity, 27_280);
    assert_eq!(one_market.mini_candles_capacity, 25_000);
    assert_eq!(one_market.candles_5m_capacity, 500);
}

#[test]
fn registry_warmup_visits_only_materialized_market_rings() {
    let config = MarketHistoryConfig {
        futures_trades_capacity: 1_024,
        spot_trades_capacity: 0,
        liquidation_capacity: 0,
        mm_orders_capacity: 0,
        last_price_capacity: 0,
        mini_candles_capacity: 0,
        candles_5m_capacity: 0,
    };
    let mut registry = MarketHistoryRegistry::new(config);
    registry.configure_markets(&["BTCUSDT", "ETHUSDT"], Some(&TradeStorageScope::All));
    registry
        .get_mut("BTCUSDT")
        .unwrap()
        .append_futures_trade(trade(45_000.0, 100.0, 1.0));

    let mut market_index = 0;
    let first = registry.warm_up_next_market(4_096, &mut market_index);
    let second = registry.warm_up_next_market(4_096, &mut market_index);

    assert!(first > 0 || second > 0);
    assert!(first == 0 || second == 0);
    assert_eq!(market_index, 2);
    assert_eq!(registry.warm_up_next_market(0, &mut market_index), 0);
    assert_eq!(market_index, 0);
}

#[test]
fn auto_budget_percent_clamps_and_scales_heavy_histories() {
    let total = 64 * GB;

    assert_eq!(
        MarketHistorySizing::clamp_budget_percent(1),
        MarketHistorySizing::MIN_BUDGET_PERCENT
    );
    assert_eq!(
        MarketHistorySizing::clamp_budget_percent(900),
        MarketHistorySizing::MAX_BUDGET_PERCENT
    );

    let reduced =
        MarketHistoryConfig::from_total_memory_bytes_with_budget_percent(total, 1_000, 75);
    assert_eq!(reduced.futures_trades_capacity, 33_000);
    assert_eq!(reduced.liquidation_capacity, 20_464);
    assert_eq!(reduced.mm_orders_capacity, 18_752);
    assert_eq!(reduced.mini_candles_capacity, 20_464);
    assert_eq!(reduced.candles_5m_capacity, 500);

    let extended =
        MarketHistoryConfig::from_total_memory_bytes_with_budget_percent(total, 1_000, 800);
    assert_eq!(extended.futures_trades_capacity, 98_000);
    assert_eq!(extended.liquidation_capacity, 27_280);
    assert_eq!(extended.mm_orders_capacity, 25_000);
    assert_eq!(extended.mini_candles_capacity, 25_000);
    assert_eq!(extended.candles_5m_capacity, 500);
}

#[test]
fn auto_config_applies_exchange_specific_production_caps() {
    let total = 64 * GB;
    let fbinance = MarketHistoryConfig::from_total_memory_bytes_for_exchange(
        total,
        100,
        Some(ExchangeCode::FBinance),
    );
    let qbinance = MarketHistoryConfig::from_total_memory_bytes_for_exchange(
        total,
        100,
        Some(ExchangeCode::QBinance),
    );
    let gate = MarketHistoryConfig::from_total_memory_bytes_for_exchange(
        total,
        100,
        Some(ExchangeCode::Gate),
    );

    assert_eq!(fbinance.futures_trades_capacity, 48_000);
    assert_eq!(fbinance.last_price_capacity, 27_280);
    assert_eq!(qbinance.futures_trades_capacity, 58_000);
    assert_eq!(qbinance.last_price_capacity, 81_840);
    assert_eq!(gate.futures_trades_capacity, 18_600);
    assert_eq!(gate.last_price_capacity, 9_300);
}

#[test]
fn auto_config_matches_production_machine_memory_tiers() {
    let cases = [
        (2 * GB, 5_280, 15_840),
        (3 * GB, 7_040, 21_120),
        (4 * GB, 10_560, 31_680),
        (6 * GB, 17_600, 44_000),
        (9 * GB, 22_880, 44_000),
        (18 * GB, 27_280, 44_000),
    ];

    for (total, price_capacity, trades_capacity) in cases {
        let config = MarketHistoryConfig::from_total_memory_bytes(total, 500);
        assert_eq!(config.last_price_capacity, price_capacity);
        assert_eq!(config.liquidation_capacity, price_capacity);
        assert_eq!(config.futures_trades_capacity, trades_capacity);
    }
}

#[test]
fn capacity_scaling_uses_delphi_bankers_rounding() {
    assert_eq!(scale_capacity_rounded_to_8(1, 400), 0);
    assert_eq!(scale_capacity_rounded_to_8(3, 400), 16);
}

#[test]
fn fixed_sizing_preserves_exact_user_capacities() {
    let fixed = MarketHistoryConfig::default();
    assert_eq!(
        MarketHistorySizing::fixed(fixed).resolve(Some(ExchangeCode::FBinance)),
        fixed
    );
}

#[test]
fn market_store_allocates_only_categories_that_receive_data() {
    let mut store = MarketHistoryStore::new(MarketHistoryConfig {
        futures_trades_capacity: 4,
        spot_trades_capacity: 4,
        liquidation_capacity: 4,
        mm_orders_capacity: 4,
        last_price_capacity: 4,
        mini_candles_capacity: 4,
        candles_5m_capacity: 4,
    });
    let readers = store.readers();

    assert!(!readers.futures_trades.as_ref().unwrap().is_allocated());
    assert!(!readers.spot_trades.as_ref().unwrap().is_allocated());
    assert!(!readers.mm_orders.as_ref().unwrap().is_allocated());
    assert!(!readers.mm_order_companion.as_ref().unwrap().is_allocated());

    store.append_futures_trade(trade(1.0, 100.0, 1.0));
    assert!(readers.futures_trades.as_ref().unwrap().is_allocated());
    assert!(!readers.spot_trades.as_ref().unwrap().is_allocated());

    store.append_mm_order_with_companion(
        MMOrderHistoryRow {
            time: mt(1.0),
            volume: 1.0,
            q: 1.0,
        },
        None,
    );
    assert!(readers.mm_orders.as_ref().unwrap().is_allocated());
    assert!(!readers.mm_order_companion.as_ref().unwrap().is_allocated());

    store.append_mm_order_with_companion(
        MMOrderHistoryRow {
            time: mt(2.0),
            volume: 2.0,
            q: 2.0,
        },
        Some(MMOrderCompanionData {
            taker: [7; 20],
            color: 0xFF00_0000,
        }),
    );
    assert!(readers.mm_order_companion.as_ref().unwrap().is_allocated());
}

#[test]
fn registry_configures_trade_storage_scope_from_known_markets() {
    let mut registry = MarketHistoryRegistry::new(MarketHistoryConfig {
        futures_trades_capacity: 1,
        spot_trades_capacity: 0,
        liquidation_capacity: 0,
        mm_orders_capacity: 0,
        last_price_capacity: 0,
        mini_candles_capacity: 0,
        candles_5m_capacity: 0,
    });
    let markets = vec![
        "BTCUSDT".to_string(),
        "ETHUSDT".to_string(),
        "SOLUSDT".to_string(),
    ];

    assert_eq!(
        registry.configure_markets(&markets, Some(&TradeStorageScope::All)),
        3
    );
    assert!(registry.contains_market("BTCUSDT"));
    assert!(registry.contains_market("ETHUSDT"));

    let scope = TradeStorageScope::from_markets(["ETHUSDT"]);
    assert_eq!(registry.configure_markets(&markets, Some(&scope)), 1);
    assert!(!registry.contains_market("BTCUSDT"));
    assert!(registry.contains_market("ETHUSDT"));

    assert_eq!(registry.configure_markets(&markets, None), 0);
    assert!(registry.is_empty());
}

#[test]
fn registering_large_market_universe_does_not_allocate_dense_histories() {
    let config = MarketHistoryConfig::from_total_memory_bytes(64 * GB, 1_000);
    let mut registry = MarketHistoryRegistry::new(config);
    let markets = (0..1_000)
        .map(|idx| format!("M{idx}USDT"))
        .collect::<Vec<_>>();

    assert_eq!(
        registry.configure_markets(&markets, Some(&TradeStorageScope::All)),
        markets.len()
    );
    for market in &markets {
        let readers = registry.readers(market).unwrap();
        assert!(!readers.futures_trades.as_ref().unwrap().is_allocated());
        assert!(!readers.spot_trades.as_ref().unwrap().is_allocated());
        assert!(!readers.liquidations.as_ref().unwrap().is_allocated());
        assert!(!readers.mm_orders.as_ref().unwrap().is_allocated());
        assert!(!readers.last_prices.as_ref().unwrap().is_allocated());
        assert!(!readers.mark_prices.as_ref().unwrap().is_allocated());
        assert!(!readers.mini_candles.as_ref().unwrap().is_allocated());
        assert!(!readers.candles_5m.as_ref().unwrap().is_allocated());
    }
}

#[test]
fn registry_configures_only_requested_market_names() {
    let mut registry = MarketHistoryRegistry::new(MarketHistoryConfig {
        futures_trades_capacity: 1,
        spot_trades_capacity: 0,
        liquidation_capacity: 0,
        mm_orders_capacity: 0,
        last_price_capacity: 0,
        mini_candles_capacity: 0,
        candles_5m_capacity: 0,
    });
    let markets = vec![
        "ETHUSDT".to_string(),
        "BTCUSDT".to_string(),
        "SOLUSDT".to_string(),
    ];

    registry.configure_markets(&markets, Some(&TradeStorageScope::All));
    assert!(registry.get_mut("ETHUSDT").is_some());
    assert!(registry.get_mut("BTCUSDT").is_some());
    assert!(registry.get_mut("SOLUSDT").is_some());

    let scope = TradeStorageScope::from_markets(["BTCUSDT"]);
    registry.configure_markets(&markets, Some(&scope));
    assert!(registry.get_mut("ETHUSDT").is_none());
    assert!(registry.get_mut("BTCUSDT").is_some());
    assert!(registry.get_mut("SOLUSDT").is_none());
}

#[test]
// parity: MoonBot MoonProtoEngine.pas:GetMarketsList (reuses existing TMarket on re-list)
fn registry_reconfigure_preserves_existing_store() {
    let mut registry = MarketHistoryRegistry::new(MarketHistoryConfig {
        futures_trades_capacity: 2,
        spot_trades_capacity: 0,
        liquidation_capacity: 0,
        mm_orders_capacity: 0,
        last_price_capacity: 0,
        mini_candles_capacity: 0,
        candles_5m_capacity: 0,
    });
    let first = vec!["BTCUSDT".to_string(), "ETHUSDT".to_string()];
    registry.configure_markets(&first, Some(&TradeStorageScope::All));
    registry
        .get_mut("BTCUSDT")
        .unwrap()
        .append_futures_trade(trade(45_000.0, 100.0, 1.0));

    let after_listing = vec![
        "BTCUSDT".to_string(),
        "ETHUSDT".to_string(),
        "SOLUSDT".to_string(),
    ];
    registry.configure_markets(&after_listing, Some(&TradeStorageScope::All));

    assert!(registry.contains_market("SOLUSDT"));
    let mut out = Vec::new();
    registry
        .readers("BTCUSDT")
        .unwrap()
        .futures_trades
        .unwrap()
        .copy_last(10, &mut out);
    assert_eq!(out, vec![trade(45_000.0, 100.0, 1.0)]);
}

#[test]
fn registry_allocates_market_history_only_from_configured_scope() {
    let mut registry = MarketHistoryRegistry::new(MarketHistoryConfig {
        futures_trades_capacity: 2,
        spot_trades_capacity: 0,
        liquidation_capacity: 0,
        mm_orders_capacity: 0,
        last_price_capacity: 2,
        mini_candles_capacity: 0,
        candles_5m_capacity: 0,
    });

    assert!(registry.is_empty());
    assert!(registry.readers("BTCUSDT").is_none());

    registry.configure_markets(
        &["BTCUSDT".to_string(), "ETHUSDT".to_string()],
        Some(&TradeStorageScope::All),
    );
    registry.get_mut("BTCUSDT").unwrap().append_last_price(
        100.0,
        mt(45_000.0),
        99.0,
        101.0,
        true,
        false,
    );
    registry
        .get_mut("ETHUSDT")
        .unwrap()
        .append_futures_trade(trade(45_000.0, 10.0, 1.0));

    assert_eq!(registry.len(), 2);
    assert!(registry.contains_market("BTCUSDT"));
    assert!(registry.contains_market("ETHUSDT"));

    let mut last_prices = Vec::new();
    registry
        .readers("BTCUSDT")
        .unwrap()
        .last_prices
        .unwrap()
        .copy_last(10, &mut last_prices);
    assert_eq!(
        last_prices,
        vec![LastPricePoint {
            current: 100.0,
            time: mt(45_000.0),
        }]
    );
}

#[test]
fn last_price_appends_only_delphi_history_price_markets() {
    let mut store = MarketHistoryStore::new(MarketHistoryConfig {
        futures_trades_capacity: 0,
        spot_trades_capacity: 0,
        liquidation_capacity: 0,
        mm_orders_capacity: 0,
        last_price_capacity: 4,
        mini_candles_capacity: 0,
        candles_5m_capacity: 0,
    });

    assert_eq!(
        store.append_last_price(10.0, mt(45_000.0), 9.0, 11.0, false, false),
        None
    );
    assert_eq!(
        store.append_last_price(0.0, mt(45_000.0), 9.0, 11.0, true, false),
        None
    );
    assert_eq!(
        store.append_last_price(10.0, mt(45_000.0), 0.0, 0.0, true, false),
        None
    );
    assert_eq!(
        store.append_last_price(10.0, mt(45_000.0), 9.0, 11.0, true, false),
        Some(0)
    );

    let mut out = Vec::new();
    store.readers().last_prices.unwrap().copy_last(10, &mut out);
    assert_eq!(
        out,
        vec![LastPricePoint {
            current: 10.0,
            time: mt(45_000.0)
        }]
    );
}

#[test]
fn last_price_history_feeds_delphi_hourly_delta_windows() {
    let now = 45_000.0;
    let mut store = MarketHistoryStore::new(MarketHistoryConfig {
        futures_trades_capacity: 0,
        spot_trades_capacity: 0,
        liquidation_capacity: 0,
        mm_orders_capacity: 0,
        last_price_capacity: 8,
        mini_candles_capacity: 0,
        candles_5m_capacity: 0,
    });

    store.append_last_price(
        100.0,
        mt(now - 50.0 / SECONDS_PER_DAY),
        99.0,
        101.0,
        true,
        false,
    );
    store.append_last_price(130.0, mt(now - 14.0 / 1440.0), 129.0, 131.0, true, false);
    store.append_last_price(170.0, mt(now - 59.0 / 1440.0), 169.0, 171.0, true, false);
    store.append_last_price(250.0, mt(now - 60.0 / 1440.0), 249.0, 251.0, true, false);

    store.refresh_derived_analytics(mt(now));
    let derived = store.derived_snapshot();

    assert!((derived.last_price_deltas.one_minute - 0.0).abs() < 1e-9);
    assert!((derived.last_price_deltas.fifteen_minutes - 30.0).abs() < 1e-9);
    assert!((derived.last_price_deltas.thirty_minutes - 30.0).abs() < 1e-9);
    assert!((derived.last_price_deltas.one_hour - 70.0).abs() < 1e-9);
    assert!((derived.deltas.one_hour - 70.0).abs() < 1e-9);
}

#[test]
fn futures_trades_append_directly_and_update_volumes() {
    let base = 45_000.0;
    let sec = |s: f64| base + s / 86_400.0;
    let mut store = MarketHistoryStore::new(MarketHistoryConfig {
        futures_trades_capacity: 8,
        spot_trades_capacity: 0,
        liquidation_capacity: 0,
        mm_orders_capacity: 0,
        last_price_capacity: 0,
        mini_candles_capacity: 0,
        candles_5m_capacity: 0,
    });

    assert_eq!(
        store.append_futures_trade(trade(sec(10.0), 100.0, 1.0)),
        Some(0)
    );

    assert_eq!(
        store.append_futures_trade(trade(sec(9.0), 90.0, 1.0)),
        Some(1)
    );
    assert_eq!(
        store.append_futures_trade(trade(sec(12.0), 120.0, -2.0)),
        Some(2)
    );
    assert_eq!(
        store.append_futures_trade(trade(sec(11.0), 110.0, 3.0)),
        Some(3)
    );

    let mut out = Vec::new();
    store
        .readers()
        .futures_trades
        .unwrap()
        .copy_last(8, &mut out);
    assert_eq!(
        out,
        vec![
            trade(sec(10.0), 100.0, 1.0),
            trade(sec(9.0), 90.0, 1.0),
            trade(sec(12.0), 120.0, -2.0),
            trade(sec(11.0), 110.0, 3.0),
        ]
    );

    let volumes = store.rolling_volumes_snapshot(mt(sec(12.0)));
    assert_eq!(volumes.five_minutes.buy_value, 520.0);
    assert_eq!(volumes.five_minutes.sell_value, 240.0);
    assert_eq!(volumes.five_minutes.trade_count, 4);
}

#[test]
fn stream_append_helpers_share_delphi_packet_time_shift() {
    let base = 45_000.0;
    let now = base + 2.0 / 24.0 + 3.0 / 86_400.0;
    let mut shift = TradesPacketTimeShift::new();
    let mut store = MarketHistoryStore::new(MarketHistoryConfig {
        futures_trades_capacity: 8,
        spot_trades_capacity: 8,
        liquidation_capacity: 8,
        mm_orders_capacity: 8,
        last_price_capacity: 0,
        mini_candles_capacity: 0,
        candles_5m_capacity: 0,
    });

    let fut_time = store.append_futures_stream_trade(base, 100, now, 100.0, 1.0, &mut shift);
    let taker = [7u8; 20];
    let (mm_time, mm_seq) =
        store.append_mm_stream_order(base, 200, base - 10.0, 5.0, -2.0, Some(taker), &mut shift);
    let (spot_time, spot_seq) =
        store.append_spot_stream_trade(base, -300, base - 10.0, 90.0, -1.0, &mut shift);
    assert_eq!(shift.shift_days(), Some(2.0 / 24.0));
    assert_eq!(fut_time, mt(base + 100.0 / 86_400_000.0 + 2.0 / 24.0));
    assert_eq!(mm_time, mt(base + 200.0 / 86_400_000.0 + 2.0 / 24.0));
    assert_eq!(spot_time, mt(base - 300.0 / 86_400_000.0 + 2.0 / 24.0));
    assert_eq!(mm_seq, Some(0));
    assert_eq!(spot_seq, Some(0));

    let readers = store.readers();
    let mut trades = Vec::new();
    readers.futures_trades.unwrap().copy_last(1, &mut trades);
    assert_eq!(trades[0].time, fut_time);

    let mut mm_orders = Vec::new();
    readers.mm_orders.unwrap().copy_last(1, &mut mm_orders);
    assert_eq!(
        mm_orders,
        vec![MMOrderHistoryRow {
            time: mm_time,
            volume: 5.0,
            q: -2.0,
        }]
    );

    let mut companions = Vec::new();
    readers
        .mm_order_companion
        .unwrap()
        .copy_last(1, &mut companions);
    assert_eq!(
        companions,
        vec![MMOrderCompanionData {
            taker,
            color: hl_address_color(taker),
        }]
    );
}

#[test]
fn evicted_futures_compact_to_mini_candles() {
    let mut store = MarketHistoryStore::new(MarketHistoryConfig {
        futures_trades_capacity: 2,
        spot_trades_capacity: 0,
        liquidation_capacity: 0,
        mm_orders_capacity: 0,
        last_price_capacity: 0,
        mini_candles_capacity: 8,
        candles_5m_capacity: 0,
    });

    for i in 0..4 {
        store.append_futures_trade(trade(10.0 + i as f64 / 86_400.0, 100.0 + i as f32, 1.0));
    }
    assert_eq!(store.pending_evicted_futures_for_compaction(), 2);
    assert_eq!(store.compact_evicted_futures(mt(20.0)), 1);

    let mut out = Vec::new();
    store.readers().mini_candles.unwrap().copy_last(8, &mut out);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].cnt, 2);
    assert_eq!(out[0].min_price, 100.0);
    assert_eq!(out[0].max_price, 101.0);
    assert_eq!(out[0].buy_vol, 201.0);
}

#[test]
fn candles_snapshot_replaces_retained_5m_rows_and_feeds_deltas() {
    let mut store = MarketHistoryStore::new(MarketHistoryConfig {
        futures_trades_capacity: 8,
        spot_trades_capacity: 0,
        liquidation_capacity: 0,
        mm_orders_capacity: 0,
        last_price_capacity: 0,
        mini_candles_capacity: 0,
        candles_5m_capacity: 8,
    });
    let now = 45_000.0;
    store.replace_candles_5m_from_snapshot(
        &[
            Candle5mRow {
                time: mt(now - 10.0 / 1440.0),
                low: 90.0,
                high: 110.0,
                close: 100.0,
                open: 95.0,
                volume: 1_000.0,
            },
            Candle5mRow {
                time: mt(now - 4.0 / 1440.0),
                low: 95.0,
                high: 118.0,
                close: 112.0,
                open: 100.0,
                volume: 1_500.0,
            },
            Candle5mRow {
                time: mt(now),
                low: 100.0,
                high: 120.0,
                close: 115.0,
                open: 105.0,
                volume: 2_000.0,
            },
        ],
        mt(now),
    );

    let mut candles = Vec::new();
    store
        .readers()
        .candles_5m
        .unwrap()
        .copy_last(8, &mut candles);
    assert_eq!(candles.len(), 3);

    store.append_futures_trade(trade(now + 1.0 / 86_400.0, 125.0, 2.0));
    candles.clear();
    store
        .readers()
        .candles_5m
        .unwrap()
        .copy_last(8, &mut candles);
    assert_eq!(candles.len(), 3);
    // Snapshot candles are sealed — a trade does NOT touch them (reference: the live candle is separate from the ring).
    assert_eq!(candles[2].close, 115.0);
    assert_eq!(candles[2].high, 120.0);
    assert_eq!(candles[2].volume, 2_000.0);

    // refresh with a time >= the trade (in prod `now` is always >= the time of the last trade),
    // otherwise the live candle (now+1s) would fall outside the delta window.
    store.refresh_derived_analytics(mt(now + 1.0 / 86_400.0));
    let derived = store.derived_snapshot();
    // The trade went into the live candle (Delphi `FCandle`), exposed separately from the sealed ring.
    let live = derived.current_candle.expect("live candle from trade");
    assert_eq!(live.close, 125.0);
    assert_eq!(live.high, 125.0);
    assert_eq!(live.volume, 250.0);
    assert!((derived.candle_deltas.fifteen_minutes - 38.8888888889).abs() < 1e-6);
    assert_eq!(derived.candle_volumes.fifteen_minutes, 4_750.0);
    assert_eq!(derived.candle_volumes.one_hour, 4_750.0);
    assert_eq!(derived.trade_deltas.fifteen_minutes, 0.0);
    assert!((derived.deltas.fifteen_minutes - 38.8888888889).abs() < 1e-6);
}

#[test]
// parity: MoonBot MarketsU.pas:TMarket.RecalcPumpQ guard `High(Deep5m) < 2`
fn candle_derived_requires_three_sealed_candles() {
    let mut store = MarketHistoryStore::new(MarketHistoryConfig {
        futures_trades_capacity: 8,
        spot_trades_capacity: 0,
        liquidation_capacity: 0,
        mm_orders_capacity: 0,
        last_price_capacity: 0,
        mini_candles_capacity: 0,
        candles_5m_capacity: 8,
    });
    let now = 45_000.0;
    store.replace_candles_5m_from_snapshot(
        &[
            Candle5mRow {
                time: mt(now - 5.0 / 1440.0),
                low: 90.0,
                high: 110.0,
                close: 100.0,
                open: 95.0,
                volume: 1_000.0,
            },
            Candle5mRow {
                time: mt(now),
                low: 100.0,
                high: 120.0,
                close: 115.0,
                open: 105.0,
                volume: 2_000.0,
            },
        ],
        mt(now),
    );

    store.append_futures_trade(trade(now + 1.0 / 86_400.0, 125.0, 2.0));
    store.refresh_derived_analytics(mt(now + 1.0 / 86_400.0));
    let derived = store.derived_snapshot();
    assert!(
        derived.current_candle.is_some(),
        "live FCandle stays visible"
    );
    assert_eq!(derived.candle_deltas, DerivedDeltaSnapshot::default());
    assert_eq!(derived.candle_volumes, CandleVolumeSnapshot::default());
}

#[test]
// parity: MoonBot MarketsU.pas:TMarkets.ApplyRecvdStream clears old Deep5m holes
fn candles_snapshot_older_than_eleven_minutes_clears_ring() {
    let mut store = MarketHistoryStore::new(MarketHistoryConfig {
        futures_trades_capacity: 0,
        spot_trades_capacity: 0,
        liquidation_capacity: 0,
        mm_orders_capacity: 0,
        last_price_capacity: 0,
        mini_candles_capacity: 0,
        candles_5m_capacity: 8,
    });
    let now = 45_000.0;
    store.replace_candles_5m_from_snapshot(
        &[
            Candle5mRow {
                time: mt(now - 20.0 / 1440.0),
                low: 90.0,
                high: 110.0,
                close: 100.0,
                open: 95.0,
                volume: 1_000.0,
            },
            Candle5mRow {
                time: mt(now - 12.0 / 1440.0),
                low: 100.0,
                high: 120.0,
                close: 115.0,
                open: 105.0,
                volume: 2_000.0,
            },
        ],
        mt(now),
    );

    let mut candles = Vec::new();
    store
        .readers()
        .candles_5m
        .unwrap()
        .copy_last(8, &mut candles);
    assert!(
        candles.is_empty(),
        "stale snapshot is a hole, not partial history to keep"
    );
    assert_eq!(
        store.derived_snapshot().candle_deltas,
        DerivedDeltaSnapshot::default()
    );
}

#[test]
fn futures_trades_roll_current_candle_after_five_minutes() {
    let mut store = MarketHistoryStore::new(MarketHistoryConfig {
        futures_trades_capacity: 8,
        spot_trades_capacity: 0,
        liquidation_capacity: 0,
        mm_orders_capacity: 0,
        last_price_capacity: 0,
        mini_candles_capacity: 0,
        candles_5m_capacity: 8,
    });
    let now = 45_000.0;
    store.replace_candles_5m_from_snapshot(
        &[Candle5mRow {
            time: mt(now),
            low: 100.0,
            high: 110.0,
            close: 105.0,
            open: 101.0,
            volume: 1_000.0,
        }],
        mt(now),
    );

    // The first trade of the next period — accumulates into a separate live
    // accumulator (Delphi `FCandle`), is NOT pushed into the sealed ring.
    let t1 = now + 6.0 / 1440.0;
    store.append_futures_trade(trade(t1, 120.0, 2.0));

    let mut candles = Vec::new();
    store
        .readers()
        .candles_5m
        .unwrap()
        .copy_last(8, &mut candles);
    assert_eq!(
        candles.len(),
        1,
        "snapshot candle is sealed; live candle is separate, not in the ring"
    );
    assert_eq!(candles[0].time, mt(now));
    assert_eq!(candles[0].close, 105.0);
    store.refresh_derived_analytics(mt(t1));
    let live = store
        .derived_snapshot()
        .current_candle
        .expect("live candle accumulating");
    assert_eq!(live.open, 120.0);
    assert_eq!(live.close, 120.0);

    // The second trade after >5 min — the current candle is sealed into the ring
    // (end-stamped with the seal time), a new live candle starts (Delphi Recalc5mCandle roll).
    let t2 = t1 + 6.0 / 1440.0;
    store.append_futures_trade(trade(t2, 130.0, 1.0));
    candles.clear();
    store
        .readers()
        .candles_5m
        .unwrap()
        .copy_last(8, &mut candles);
    assert_eq!(
        candles.len(),
        2,
        "first live candle is sealed and added to the ring"
    );
    assert_eq!(candles[0].time, mt(now));
    assert_eq!(
        candles[1].time,
        mt(t2),
        "sealed candle is stamped with the seal time (end of period)"
    );
    assert_eq!(candles[1].open, 120.0);
    assert_eq!(candles[1].close, 120.0);
    assert_eq!(candles[1].volume, 240.0);
    store.refresh_derived_analytics(mt(t2));
    let live2 = store
        .derived_snapshot()
        .current_candle
        .expect("new live candle after roll");
    assert_eq!(live2.open, 130.0);
}

#[test]
fn retained_trades_update_current_candle_and_derived_volumes() {
    let mut store = MarketHistoryStore::new(MarketHistoryConfig {
        futures_trades_capacity: 8,
        spot_trades_capacity: 0,
        liquidation_capacity: 0,
        mm_orders_capacity: 0,
        last_price_capacity: 0,
        mini_candles_capacity: 0,
        candles_5m_capacity: 8,
    });
    let now = 45_000.0;
    store.append_futures_trade(trade(now - 10.0 / 86_400.0, 100.0, 2.0));
    store.append_futures_trade(trade(now - 5.0 / 86_400.0, 110.0, -1.0));
    store.refresh_derived_analytics(mt(now));

    let derived = store.derived_snapshot();
    assert_eq!(derived.trade_volumes.one_minute.buy_value, 200.0);
    assert_eq!(derived.trade_volumes.one_minute.sell_value, 110.0);
    assert_eq!(derived.trade_volumes.one_minute.min_price, 100.0);
    assert_eq!(derived.trade_volumes.one_minute.max_price, 110.0);
    assert_eq!(
        derived.trade_deltas.one_minute, 0.0,
        "cfg.DeltasByTrades defaults to false in the core"
    );
    assert_eq!(derived.candle_deltas.one_minute, 0.0);
    assert_eq!(
        derived.candle_volumes.five_minutes, 0.0,
        "Delphi RecalcPumpQ exits before candle-derived values while Deep5m has fewer than 3 sealed candles"
    );
    assert_eq!(derived.deltas.one_minute, 0.0);

    store.set_deltas_by_trades(true);
    store.refresh_derived_analytics(mt(now));
    let derived = store.derived_snapshot();
    assert!((derived.trade_deltas.one_minute - 10.0).abs() < 1e-9);
    assert!((derived.deltas.one_minute - 10.0).abs() < 1e-9);
}

#[test]
// parity: MoonBot MarketsU.pas:TMarket.RecalcPumpQ
fn combined_long_deltas_do_not_drop_below_one_hour() {
    let trade = DerivedDeltaSnapshot {
        one_hour: 12.0,
        ..DerivedDeltaSnapshot::default()
    };
    let candles = DerivedDeltaSnapshot {
        two_hours: 4.0,
        three_hours: 5.0,
        twenty_four_hours: 6.0,
        seventy_two_hours: 7.0,
        ..DerivedDeltaSnapshot::default()
    };
    let last_price = DerivedDeltaSnapshot {
        fifteen_minutes: 13.0,
        one_hour: 14.0,
        ..DerivedDeltaSnapshot::default()
    };

    let combined = combine_deltas(trade, candles, last_price);

    assert_eq!(combined.fifteen_minutes, 13.0);
    assert_eq!(combined.one_hour, 14.0);
    assert_eq!(combined.two_hours, 14.0);
    assert_eq!(combined.three_hours, 14.0);
    assert_eq!(combined.twenty_four_hours, 14.0);
    assert_eq!(
        combined.seventy_two_hours, 7.0,
        "Delphi RecalcPumpQ only floors 2h/3h/24h by Last1hDelta; 72h stays its own source"
    );
}

#[test]
fn candle_long_delta_windows_match_delphi_trunc_hour_buckets() {
    let now = 45_000.0;
    let mut store = MarketHistoryStore::new(MarketHistoryConfig {
        futures_trades_capacity: 0,
        spot_trades_capacity: 0,
        liquidation_capacity: 0,
        mm_orders_capacity: 0,
        last_price_capacity: 0,
        mini_candles_capacity: 0,
        candles_5m_capacity: 8,
    });
    store.replace_candles_5m_from_snapshot(
        &[
            Candle5mRow {
                time: mt(now - 25.0 / 24.0),
                low: 100.0,
                high: 220.0,
                close: 100.0,
                open: 100.0,
                volume: 16.0,
            },
            Candle5mRow {
                time: mt(now - 24.5 / 24.0),
                low: 100.0,
                high: 150.0,
                close: 100.0,
                open: 100.0,
                volume: 4.0,
            },
            Candle5mRow {
                time: mt(now - 3.5 / 24.0),
                low: 100.0,
                high: 140.0,
                close: 100.0,
                open: 100.0,
                volume: 2.0,
            },
            Candle5mRow {
                time: mt(now - 3.0 / 24.0),
                low: 100.0,
                high: 190.0,
                close: 100.0,
                open: 100.0,
                volume: 8.0,
            },
            Candle5mRow {
                time: mt(now - 2.5 / 24.0),
                low: 100.0,
                high: 130.0,
                close: 100.0,
                open: 100.0,
                volume: 1.0,
            },
        ],
        mt(now - 2.5 / 24.0),
    );

    store.refresh_derived_analytics(mt(now));
    let derived = store.derived_snapshot();

    assert!((derived.candle_deltas.two_hours - 30.0).abs() < 1e-9);
    assert!((derived.candle_deltas.three_hours - 90.0).abs() < 1e-9);
    assert!((derived.candle_deltas.twenty_four_hours - 90.0).abs() < 1e-9);
    assert_eq!(
            derived.candle_volumes.twenty_four_hours, 11.0,
            "candle volumes keep exact 24h semantics; only Delphi long delta fields use h<= bucket windows"
        );
}

#[test]
// parity: MoonBot MarketsU.pas:TMarket.RecalcPumpQ (h<= bucket windows)
fn candle_windows_exclude_exact_old_boundary() {
    let now = 45_000.0;
    let mut store = MarketHistoryStore::new(MarketHistoryConfig {
        futures_trades_capacity: 0,
        spot_trades_capacity: 0,
        liquidation_capacity: 0,
        mm_orders_capacity: 0,
        last_price_capacity: 0,
        mini_candles_capacity: 0,
        candles_5m_capacity: 8,
    });
    store.replace_candles_5m_from_snapshot(
        &[
            Candle5mRow {
                time: mt(now - 15.0 / 1440.0),
                low: 100.0,
                high: 200.0,
                close: 100.0,
                open: 100.0,
                volume: 5.0,
            },
            Candle5mRow {
                time: mt(now - (15.0 * 60.0 - 1.0) / SECONDS_PER_DAY),
                low: 100.0,
                high: 150.0,
                close: 100.0,
                open: 100.0,
                volume: 3.0,
            },
            Candle5mRow {
                time: mt(now),
                low: 100.0,
                high: 100.0,
                close: 100.0,
                open: 100.0,
                volume: 0.0,
            },
        ],
        mt(now),
    );

    store.refresh_derived_analytics(mt(now));
    let derived = store.derived_snapshot();

    assert!((derived.candle_deltas.fifteen_minutes - 50.0).abs() < 1e-9);
    assert_eq!(derived.candle_volumes.fifteen_minutes, 3.0);
}

#[test]
fn candle_derived_long_tail_uses_only_newest_five_hundred_rows() {
    let now = 45_000.0;
    let mut store = MarketHistoryStore::new(MarketHistoryConfig {
        futures_trades_capacity: 0,
        spot_trades_capacity: 0,
        liquidation_capacity: 0,
        mm_orders_capacity: 0,
        last_price_capacity: 0,
        mini_candles_capacity: 0,
        candles_5m_capacity: 600,
    });
    let candles = (0..501)
        .map(|idx| {
            let is_excluded_oldest = idx == 0;
            Candle5mRow {
                time: mt(now - (500 - idx) as f64 * 5.0 / 1440.0),
                open: if is_excluded_oldest { 1.0 } else { 100.0 },
                close: 100.0,
                high: 100.0,
                low: if is_excluded_oldest { 1.0 } else { 100.0 },
                volume: 1.0,
            }
        })
        .collect::<Vec<_>>();

    store.replace_candles_5m_from_snapshot(&candles, mt(now));

    let mut retained = Vec::new();
    store
        .readers()
        .candles_5m
        .unwrap()
        .copy_last(600, &mut retained);
    assert_eq!(retained.len(), 501);
    assert_eq!(
        store.derived_snapshot().candle_deltas.seventy_two_hours,
        0.0
    );
    assert_eq!(store.last_refresh_work.candle_rows_visited, 500);
}

#[test]
fn derived_refresh_work_is_bounded_by_baskets_and_candle_limit() {
    let now = MoonTime::from_unix_millis(1_800_000_000_000);
    let mut store = MarketHistoryStore::new(MarketHistoryConfig {
        futures_trades_capacity: 4,
        spot_trades_capacity: 0,
        liquidation_capacity: 0,
        mm_orders_capacity: 0,
        last_price_capacity: 5_000,
        mini_candles_capacity: 0,
        candles_5m_capacity: 1_000,
    });
    store.diag_fill_to_capacity(now, 3_600_000);

    store.trade_analytics_dirty = true;
    store.last_price_analytics_dirty = true;
    store.sealed_candle_analytics_dirty = true;
    store.refresh_derived_analytics(now);

    assert_eq!(
        store.last_refresh_work.trade_buckets_visited,
        crate::state::history::ROLLING_VOLUME_BUCKETS
    );
    assert_eq!(
        store.last_refresh_work.last_price_buckets_visited,
        crate::state::history::ROLLING_PRICE_RANGE_BUCKETS
    );
    assert_eq!(store.last_refresh_work.candle_rows_visited, 500);
    assert!(store.last_refresh_work.published);

    store.refresh_derived_analytics(now);
    assert_eq!(
        store.last_refresh_work,
        derived::DerivedRefreshWork::default()
    );

    store.append_futures_trade(TradeHistoryRow {
        time: MoonTime::from_unix_millis(now.unix_millis() + 1_000),
        price: 101.0,
        qty: 2.0,
    });
    store.refresh_derived_analytics(MoonTime::from_unix_millis(now.unix_millis() + 1_000));
    assert_eq!(
        store.last_refresh_work.trade_buckets_visited,
        crate::state::history::ROLLING_VOLUME_BUCKETS
    );
    assert_eq!(store.last_refresh_work.last_price_buckets_visited, 0);
    assert_eq!(
        store.last_refresh_work.candle_rows_visited, 0,
        "a live trade must overlay the cached candle aggregate without rescanning sealed history"
    );
    assert!(store.last_refresh_work.published);
}

#[test]
fn unchanged_price_keeps_history_without_recomputing_ranges() {
    let mut store = MarketHistoryStore::new(MarketHistorySizing::Compact.resolve(None));
    let now = MoonTime::from_unix_millis(1_800_000_000_000);
    for price in [99.0, 101.0, 100.0] {
        store.append_last_price(price, now, 99.0, 101.0, true, false);
    }
    store.refresh_derived_analytics(now);
    let before = store.derived_snapshot();
    assert!(before.last_price_deltas.one_minute > 0.0);

    store.append_last_price(100.0, now, 99.0, 101.0, true, false);
    store.refresh_derived_analytics(now);
    assert_eq!(store.readers.last_prices.as_ref().unwrap().bounds().len, 4);
    assert_eq!(store.derived_snapshot(), before);
    assert_eq!(store.last_refresh_work, derived::DerivedRefreshWork::default());

    // Expiry still updates analytics without a new price or a dirty flag.
    let expired = MoonTime::from_unix_millis(now.unix_millis() + 3_600_000);
    store.refresh_derived_analytics(expired);
    assert_eq!(store.derived_snapshot().last_price_deltas, DerivedDeltaSnapshot::default());
    assert_eq!(store.last_refresh_work.last_price_buckets_visited, 120);
}

#[test]
fn price_ranges_recover_when_clock_returns_to_a_populated_bucket() {
    let mut store = MarketHistoryStore::new(MarketHistorySizing::Compact.resolve(None));
    let now = MoonTime::from_unix_millis(1_800_000_000_000);
    for price in [99.0, 101.0] {
        store.append_last_price(price, now, 99.0, 101.0, true, false);
    }
    store.refresh_derived_analytics(now);
    let before = store.derived_snapshot();
    store.refresh_derived_analytics(MoonTime::from_unix_millis(now.unix_millis() - 120_000));
    assert_eq!(store.derived_snapshot().last_price_deltas, DerivedDeltaSnapshot::default());
    store.append_last_price(100.0, now, 99.0, 101.0, true, false);
    store.refresh_derived_analytics(now);
    assert_eq!(store.derived_snapshot(), before);
}

#[test]
fn price_invalidation_matches_forced_refresh_across_bucket_changes_and_reordering() {
    let config = MarketHistorySizing::Compact.resolve(None);
    let mut cached = MarketHistoryStore::new(config);
    let mut forced = MarketHistoryStore::new(config);
    let start = 1_800_000_000_000i64;
    for (offset, price) in [
        (0, 100.0), (1, 90.0), (2, 110.0), (3, 100.0),
        (5_000, 100.0), (60_000, 100.0), (60_001, 120.0),
        (1, 80.0), (300_000, 100.0), (0, 70.0),
        (3_600_000, 100.0), (0, 50.0), (3_605_000, 100.0),
    ] {
        let time = MoonTime::from_unix_millis(start + offset);
        for store in [&mut cached, &mut forced] {
            store.append_last_price(price, time, 90.0, 110.0, true, false);
        }
        forced.last_price_analytics_dirty = true;
        cached.refresh_derived_analytics(time);
        forced.refresh_derived_analytics(time);
        assert_eq!(cached.derived_snapshot(), forced.derived_snapshot(), "offset={offset}");
    }
}

#[test]
fn batched_price_invalidation_matches_previous_refresh_behavior() {
    let config = MarketHistorySizing::Compact.resolve(None);
    let mut cached = MarketHistoryStore::new(config);
    let mut previous = MarketHistoryStore::new(config);
    let start = 1_800_000_000_000i64;
    let mut random = 12345u64;
    let mut now_ms = start;
    for step in 0..4_000 {
        random = random.wrapping_mul(6364136223846793005).wrapping_add(1);
        let advance = [0, 1, 4_999, 5_000, 60_000, 3_600_000, -120_000][(random >> 32) as usize % 7];
        now_ms += advance;
        // Zero to three arrivals before maintenance, including reordered points.
        for index in 0..random % 4 {
            let offset = [0, -1, -60_000, -3_600_000][(random >> (index + 8)) as usize % 4];
            let time = MoonTime::from_unix_millis(now_ms + offset);
            let price = [90.0, 100.0, 100.0, 110.0][(random >> (index + 16)) as usize % 4];
            assert_eq!(
                cached.append_last_price(price, time, 90.0, 110.0, true, false),
                previous.append_last_price(price, time, 90.0, 110.0, true, false),
            );
            // Before the optimization, every retained price invalidated analytics.
            previous.last_price_analytics_dirty = true;
        }
        let now = MoonTime::from_unix_millis(now_ms);
        cached.refresh_derived_analytics(now);
        previous.refresh_derived_analytics(now);
        assert_eq!(cached.derived_snapshot(), previous.derived_snapshot(), "step={step}");
        assert_eq!(
            cached.readers.last_prices.as_ref().unwrap().bounds(),
            previous.readers.last_prices.as_ref().unwrap().bounds(),
        );
    }
}

#[test]
fn unchanged_price_restores_ranges_after_idle_clock_rollback() {
    let mut store = MarketHistoryStore::new(MarketHistorySizing::Compact.resolve(None));
    let now = MoonTime::from_unix_millis(1_800_000_000_000);
    for price in [99.0, 101.0] {
        store.append_last_price(price, now, 99.0, 101.0, true, false);
    }
    store.refresh_derived_analytics(now);
    let before = store.derived_snapshot();
    store.refresh_derived_analytics(MoonTime::from_unix_millis(now.unix_millis() - 3_600_000));
    assert_eq!(store.derived_snapshot().last_price_deltas, DerivedDeltaSnapshot::default());
    // Maintenance reaches the populated time bucket before a price arrives.
    store.refresh_derived_analytics(now);
    store.append_last_price(100.0, now, 99.0, 101.0, true, false);
    store.refresh_derived_analytics(now);
    assert_eq!(store.derived_snapshot(), before);
}

#[test]
#[ignore = "diagnostic CPU benchmark; run with --ignored --nocapture"]
fn derived_refresh_full_rings_cpu_benchmark() {
    use std::hint::black_box;
    use std::time::Instant;

    use crate::client::thread_cpu::ThreadCpuTimer;

    const MAX_CONFIG: MarketHistoryConfig = MarketHistoryConfig {
        futures_trades_capacity: 200_000,
        spot_trades_capacity: 150_000,
        liquidation_capacity: 50_000,
        mm_orders_capacity: 50_000,
        last_price_capacity: 80_000,
        mini_candles_capacity: 50_000,
        candles_5m_capacity: 20_000,
    };
    const REALISTIC_MARKETS: usize = 500;
    const REALISTIC_LAST_PRICES: usize = 7_200;
    const REALISTIC_CANDLES: usize = 500;
    const REALISTIC_TICKS: usize = 3;

    let now = MoonTime::from_unix_millis(1_800_000_000_000);

    let mut max_store = MarketHistoryStore::new(MAX_CONFIG);
    max_store.diag_fill_to_capacity(now, 3_600_000);
    max_store.trade_analytics_dirty = true;
    max_store.last_price_analytics_dirty = true;
    max_store.sealed_candle_analytics_dirty = true;
    let max_cpu = ThreadCpuTimer::start();
    let max_wall = Instant::now();
    max_store.refresh_derived_analytics(now);
    let max_wall = max_wall.elapsed();
    let max_cpu = max_cpu.elapsed();
    black_box(max_store.derived_snapshot());
    eprintln!(
        "DERIVED_CPU max-one-market last_rows={} candle_rows={} wall_us={} thread_cpu_ns={:?} thread_cycles={:?}",
        MAX_CONFIG.last_price_capacity,
        MAX_CONFIG.candles_5m_capacity,
        max_wall.as_micros(),
        max_cpu.time.map(|value| value.as_nanos()),
        max_cpu.cycles
    );

    let realistic_config = MarketHistoryConfig {
        futures_trades_capacity: 1,
        spot_trades_capacity: 0,
        liquidation_capacity: 0,
        mm_orders_capacity: 0,
        last_price_capacity: REALISTIC_LAST_PRICES,
        mini_candles_capacity: 0,
        candles_5m_capacity: REALISTIC_CANDLES,
    };
    let names = (0..REALISTIC_MARKETS)
        .map(|idx| format!("PERF{idx:04}USDT"))
        .collect::<Vec<_>>();
    let mut registry = MarketHistoryRegistry::new(realistic_config);
    registry.configure_markets(&names, Some(&TradeStorageScope::All));
    for name in &names {
        registry
            .get_mut(name)
            .expect("configured benchmark market")
            .diag_fill_to_capacity(now, 3_600_000);
    }

    for name in &names {
        registry
            .get_mut(name)
            .expect("configured benchmark market")
            .trade_analytics_dirty = true;
        registry
            .get_mut(name)
            .expect("configured benchmark market")
            .last_price_analytics_dirty = true;
        registry
            .get_mut(name)
            .expect("configured benchmark market")
            .sealed_candle_analytics_dirty = true;
    }
    registry.refresh_derived_analytics(now);

    let realistic_cpu = ThreadCpuTimer::start();
    let realistic_wall = Instant::now();
    for _ in 0..REALISTIC_TICKS {
        for name in &names {
            registry
                .get_mut(name)
                .expect("configured benchmark market")
                .trade_analytics_dirty = true;
            registry
                .get_mut(name)
                .expect("configured benchmark market")
                .last_price_analytics_dirty = true;
            registry
                .get_mut(name)
                .expect("configured benchmark market")
                .sealed_candle_analytics_dirty = true;
        }
        registry.refresh_derived_analytics(now);
    }
    let realistic_wall = realistic_wall.elapsed();
    let realistic_cpu = realistic_cpu.elapsed();
    black_box(registry.get(&names[0]).unwrap().derived_snapshot());
    eprintln!(
        "DERIVED_CPU forced-all markets={} ticks={} last_rows_per_market={} candle_rows_per_market={} wall_us={} wall_us_per_tick={} thread_cpu_ns={:?} thread_cycles={:?}",
        REALISTIC_MARKETS,
        REALISTIC_TICKS,
        REALISTIC_LAST_PRICES,
        REALISTIC_CANDLES,
        realistic_wall.as_micros(),
        realistic_wall.as_micros() / REALISTIC_TICKS as u128,
        realistic_cpu.time.map(|value| value.as_nanos()),
        realistic_cpu.cycles
    );

    let idle_cpu = ThreadCpuTimer::start();
    let idle_wall = Instant::now();
    for _ in 0..REALISTIC_TICKS {
        registry.refresh_derived_analytics(now);
    }
    let idle_wall = idle_wall.elapsed();
    let idle_cpu = idle_cpu.elapsed();
    eprintln!(
        "DERIVED_CPU idle markets={} ticks={} wall_us={} wall_us_per_tick={} thread_cycles={:?}",
        REALISTIC_MARKETS,
        REALISTIC_TICKS,
        idle_wall.as_micros(),
        idle_wall.as_micros() / REALISTIC_TICKS as u128,
        idle_cpu.cycles
    );

    let trade_cpu = ThreadCpuTimer::start();
    let trade_wall = Instant::now();
    for tick in 0..REALISTIC_TICKS {
        let trade_time = MoonTime::from_unix_millis(now.unix_millis() + tick as i64 * 250);
        for name in names.iter().take(REALISTIC_MARKETS) {
            registry
                .get_mut(name)
                .expect("configured benchmark market")
                .append_futures_trade(TradeHistoryRow {
                    time: trade_time,
                    price: 100.0 + tick as f32 * 0.01,
                    qty: 1.0,
                });
        }
        registry.refresh_derived_analytics(trade_time);
    }
    let trade_wall = trade_wall.elapsed();
    let trade_cpu = trade_cpu.elapsed();
    eprintln!(
        "DERIVED_CPU live-trades markets={} ticks={} wall_us={} wall_us_per_tick={} thread_cycles={:?}",
        REALISTIC_MARKETS,
        REALISTIC_TICKS,
        trade_wall.as_micros(),
        trade_wall.as_micros() / REALISTIC_TICKS as u128,
        trade_cpu.cycles
    );

    let last_price_cpu = ThreadCpuTimer::start();
    let last_price_wall = Instant::now();
    for tick in 0..REALISTIC_TICKS {
        let price_time = MoonTime::from_unix_millis(now.unix_millis() + tick as i64 * 250);
        for name in &names {
            registry
                .get_mut(name)
                .expect("configured benchmark market")
                .append_last_price(
                    100.0 + tick as f64 * 0.01,
                    price_time,
                    99.0,
                    101.0,
                    true,
                    false,
                );
        }
        registry.refresh_derived_analytics(price_time);
    }
    let last_price_wall = last_price_wall.elapsed();
    let last_price_cpu = last_price_cpu.elapsed();
    eprintln!(
        "DERIVED_CPU live-last-price markets={} ticks={} wall_us={} wall_us_per_tick={} thread_cycles={:?}",
        REALISTIC_MARKETS,
        REALISTIC_TICKS,
        last_price_wall.as_micros(),
        last_price_wall.as_micros() / REALISTIC_TICKS as u128,
        last_price_cpu.cycles
    );

    for name in &names {
        registry
            .get_mut(name)
            .expect("configured benchmark market")
            .sealed_candle_analytics_dirty = true;
    }
    let candle_cpu = ThreadCpuTimer::start();
    let candle_wall = Instant::now();
    registry.refresh_derived_analytics(now);
    let candle_wall = candle_wall.elapsed();
    let candle_cpu = candle_cpu.elapsed();
    eprintln!(
        "DERIVED_CPU candle-seal markets={} candle_rows_per_market={} wall_us={} thread_cycles={:?}",
        REALISTIC_MARKETS,
        REALISTIC_CANDLES,
        candle_wall.as_micros(),
        candle_cpu.cycles
    );

    const COMPONENT_PASSES: usize = 20;
    let volume_component_wall = Instant::now();
    for _ in 0..COMPONENT_PASSES {
        for name in &names {
            let store = registry.get(name).expect("configured benchmark market");
            black_box(store.rolling_volumes.snapshot(now));
        }
    }
    let volume_component_wall = volume_component_wall.elapsed();

    let price_component_wall = Instant::now();
    for _ in 0..COMPONENT_PASSES {
        for name in &names {
            let store = registry.get(name).expect("configured benchmark market");
            black_box(
                store
                    .rolling_last_price_ranges
                    .snapshot(now, store.eps_profile.eps),
            );
        }
    }
    let price_component_wall = price_component_wall.elapsed();

    let publish_component_wall = Instant::now();
    for _ in 0..COMPONENT_PASSES {
        for name in &names {
            let store = registry.get(name).expect("configured benchmark market");
            store
                .read_handle
                .publish(&store.rolling_volumes, store.derived);
        }
    }
    let publish_component_wall = publish_component_wall.elapsed();
    eprintln!(
        "DERIVED_CPU components markets={} passes={} volume_snapshot_us_per_pass={} last_price_snapshot_us_per_pass={} publish_us_per_pass={}",
        REALISTIC_MARKETS,
        COMPONENT_PASSES,
        volume_component_wall.as_micros() / COMPONENT_PASSES as u128,
        price_component_wall.as_micros() / COMPONENT_PASSES as u128,
        publish_component_wall.as_micros() / COMPONENT_PASSES as u128,
    );
}

#[cfg(feature = "trade-feed")]
#[test]
fn trade_feed_matches_full_statistics_across_chart_transitions() {
    let config = MarketHistoryConfig::from_total_memory_bytes(32 * GB, 1);
    let mut full = MarketHistoryStore::new(config);
    let mut light = MarketHistoryStore::new_with_eps_profile(config, EpsProfile::default(), false);
    light.live_analytics = true;
    let now = 45000.;
    let sealed = [12., 7., 2.].map(|age| Candle5mRow {
        open: 90., close: 100., low: 80., high: 120., volume: 1000., time: mt(now - age / 1440.),
    });
    for store in [&mut full, &mut light] {
        store.replace_candles_5m_from_snapshot(&sealed, mt(now));
    }
    for i in 0..20 {
        if i == 6 || i == 14 {
            light.configure_chart(config, i == 6);
        }
        let price = 100. + f64::from(i);
        let days = now + f64::from(i) / 86400.;
        for store in [&mut full, &mut light] {
            store.append_futures_stream_trade(days, 0, days, price as f32, -2., &mut TradesPacketTimeShift::new());
            store.append_last_price(price, mt(days), 99., 100., true, false);
            store.set_deltas_by_trades(i > 15);
            store.refresh_derived_analytics(mt(days));
        }
        assert_eq!(light.derived_snapshot(), full.derived_snapshot());
    }
    let stats = light.derived_snapshot();
    assert!(stats.trade_volumes.one_minute.total_value() > 0.);
    assert!(stats.last_price_deltas.one_minute > 0.);
    assert!(stats.trade_deltas.one_minute > 0.);
    assert!(stats.candle_volumes.one_hour > 0.);
}

#[test]
fn heatmap_merge_pairs_takers_preserves_multiplicity_and_handles_late_live() {
    let mut cfg = MarketHistoryConfig::default();
    cfg.mm_orders_capacity = 6;
    let mut store = MarketHistoryStore::new(cfg);
    let entry = |ms, id| {
        let taker = [id; 20];
        (MMOrderHistoryRow { time: MoonTime::from_unix_millis(ms), volume: -125., q: 0.25 },
            MMOrderCompanionData { taker, color: hl_address_color(taker) })
    };
    let read = |s: &MarketHistoryStore| {
        let mut base = Vec::new();
        let mut wallets = Vec::new();
        let a = s.readers.mm_orders.as_ref().unwrap().copy_last(6, &mut base);
        let b = s.readers.mm_order_companion.as_ref().unwrap().copy_last(6, &mut wallets);
        assert_eq!(a.next_seq, b.next_seq);
        base.into_iter().zip(wallets).collect::<Vec<_>>()
    };
    for (row, wallet) in [entry(10, 1), entry(20, 3), entry(30, 4), entry(40, 5)] {
        store.append_mm_order_with_companion(row, Some(wallet));
    }
    let mut archive = crate::commands::market_history::MarketHistoryArchive {
        heatmap: Some(vec![entry(20, 2), entry(20, 2), entry(20, 3), entry(30, 4)]),
        ..Default::default()
    };
    let expected = vec![entry(10, 1), entry(20, 2), entry(20, 2), entry(20, 3), entry(30, 4), entry(40, 5)];
    for _ in 0..3 {
        store.merge_market_history_archive(&archive, MoonTime::from_unix_millis(50));
        assert_eq!(read(&store), expected);
    }
    let mut shift = TradesPacketTimeShift::from_shift(Some(0.));
    let mut late = |id| store.append_mm_stream_order(25569., 30, 25569., -125., 0.25, Some([id;20]), &mut shift).1;
    assert!(late(4).is_none());
    assert!(late(9).is_some());
    archive.heatmap = Some(vec![]);
    store.merge_market_history_archive(&archive, MoonTime::from_unix_millis(50));
    archive.heatmap = None;
    store.merge_market_history_archive(&archive, MoonTime::from_unix_millis(50));
    assert_eq!(read(&store), [expected[1..].to_vec(), vec![entry(30,9)]].concat());
}

#[test]
fn delphi_heatmap_survives_retry_capacity_and_a_later_live_group() {
    let bytes = include_bytes!("../../../tests/fixtures/chart-heatmap-v1.bin");
    let archive = crate::commands::market_history::parse_market_history_reader(&bytes[..], bytes.len(), true).unwrap();
    let mut store = MarketHistoryStore::new(MarketHistoryConfig { mm_orders_capacity: 4, ..Default::default() });
    let map = archive.heatmap.as_ref().unwrap();
    let (last, taker) = map[498];
    store.append_mm_order_with_companion(last, Some(taker));
    let newest = MMOrderHistoryRow { time: MoonTime::from_unix_millis(last.time.unix_millis() + 1), ..last };
    store.append_mm_order_with_companion(newest, Some(taker));
    for _ in 0..2 {
        store.merge_market_history_archive(&archive, newest.time);
        let mut orders = vec![];
        let mut takers = vec![];
        store.readers.mm_orders.as_ref().unwrap().copy_last(4, &mut orders);
        store.readers.mm_order_companion.as_ref().unwrap().copy_last(4, &mut takers);
        let pairs: Vec<_> = orders.into_iter().zip(takers).collect();
        assert_eq!(pairs, [map[496], map[497], map[498], (newest, taker)]);
    }
}

#[test]
fn short_history_preserves_active_charts_and_only_flags_real_archive_loss() {
    let cfg = MarketHistorySizing::Auto.resolve(None);
    let mut reg = MarketHistoryRegistry::new(cfg);
    let select = |name: &str| Some(Arc::new([name.to_owned()].into()));
    reg.configure_markets(&["A", "B"], Some(&TradeStorageScope::All));
    for name in ["A", "B"] {
        let store = reg.get_mut(name).unwrap();
        for i in 0..3_000 {
            store.append_futures_trade(archive_trade(i * 100, 1.0));
        }
    }
    let a = reg.readers("A").unwrap().futures_trades.unwrap();
    let b = reg.readers("B").unwrap();
    let active = a.bounds();
    reg.set_full_markets(select("A"));
    assert_eq!(a.bounds(), active);
    assert_eq!(b.futures_trades.as_ref().unwrap().bounds().len, 2_000);
    assert!(b.mini_candles.as_ref().unwrap().bounds().len > 0);
    assert_eq!(b.last_prices.as_ref().unwrap().capacity(), 500);
    assert_eq!(b.mm_orders.as_ref().unwrap().capacity(), cfg.mm_orders_capacity);
    assert_eq!(b.candles_5m.as_ref().unwrap().capacity(), cfg.candles_5m_capacity);
    assert!(b.archive_trimmed());
    reg.set_full_markets(select("B"));
    assert_eq!(b.futures_trades.as_ref().unwrap().capacity(), cfg.futures_trades_capacity);
    assert!(b.archive_trimmed());
    let now = MoonTime::from_unix_millis(299_999);
    let store = reg.get_mut("B").unwrap();
    let before = store.rolling_volumes_snapshot(now);
    store.merge_market_history_archive(&Default::default(), now);
    assert_eq!(store.rolling_volumes_snapshot(now), before);
    assert!(!b.archive_trimmed());
    reg.configure_markets(&["A", "B", "C"], Some(&TradeStorageScope::All));
    let c = reg.readers("C").unwrap();
    assert_eq!(c.spot_trades.as_ref().unwrap().capacity(), 2_000);
    for i in 0..2_001 {
        let store = reg.get_mut("C").unwrap();
        store.append_spot_trade(archive_trade(i, 1.0));
        store.append_mark_price(100., now, true);
    }
    assert!(!c.archive_trimmed());
    reg.set_full_markets(None);
    assert_eq!(c.spot_trades.as_ref().unwrap().capacity(), cfg.spot_trades_capacity);
    assert!(!c.archive_trimmed());
    reg.set_full_markets(Some(Arc::default()));
    for i in 0..500 {
        reg.get_mut("C").unwrap().append_last_price(100., archive_trade(i, 1.).time, 99., 101., true, false);
    }
    assert!(!c.archive_trimmed());
    reg.get_mut("C").unwrap().append_last_price(101., now, 99., 101., true, false);
    assert!(c.archive_trimmed());
}

#[test]
fn short_history_keeps_exact_utc_bars_when_a_full_five_minutes_no_longer_fits() {
    use crate::state::TradeBarInterval::{FiveMinutes, Minute};
    use std::collections::VecDeque;
    let cfg = MarketHistoryConfig { futures_trades_capacity: 48_000, ..Default::default() };
    let mut full = MarketHistoryStore::new(cfg);
    let mut short = MarketHistoryStore::new(cfg);
    let full_tape = full.readers().futures_trades.unwrap();
    let readers = short.readers();
    let tape = readers.futures_trades.as_ref().unwrap();
    let rows: Vec<_> = (0..14_400).map(|i| TradeHistoryRow {
        price: 100.0 + (i % 37) as f32 * 0.123,
        ..archive_trade(i * 25, (i % 11 - 5) as f32 * 0.113)
    }).collect();
    let compare = || {
        for interval in [Minute, FiveMinutes] {
            let (mut expected, mut actual) = (VecDeque::new(), VecDeque::new());
            full_tape.copy_utc_bars(interval, MoonTime::MIN, &mut expected);
            assert_eq!(tape.copy_utc_bars(interval, MoonTime::MIN, &mut actual), Some(MoonTime::ZERO));
            assert_eq!(actual, expected);
            assert_eq!(actual.len(), if interval == Minute { 6 } else { 2 });
        }
    };
    short.set_short(cfg, true);
    for &row in &rows {
        short.append_futures_trade(row);
        full.append_futures_trade(row);
    }
    let now = MoonTime::from_unix_millis(360_000);
    short.refresh_derived_analytics(now);
    full.refresh_derived_analytics(now);
    assert_eq!(short.derived_snapshot(), full.derived_snapshot());
    assert!(readers.archive_trimmed());
    assert!(tape.read_at_seq(tape.bounds().oldest_seq).unwrap().unix_millis() > 300_000);
    compare();
    short.set_short(cfg, false);
    compare();
    for start in [4_000, 0] {
        let archive = crate::commands::market_history::MarketHistoryArchive {
            futures_trades: rows[start..].to_vec(), ..Default::default()
        };
        short.merge_market_history_archive(&archive, now);
        assert!(!readers.archive_trimmed());
        compare();
        short.set_short(cfg, true);
        compare();
        short.set_short(cfg, false);
    }
}

#[test]
fn cached_current_bar_freezes_the_whole_move_before_the_card_is_rendered() {
    use crate::state::TradeBarInterval::{FiveMinutes, Minute};
    let cfg = MarketHistoryConfig { futures_trades_capacity: 12_000, ..Default::default() };
    let mut store = MarketHistoryStore::new(cfg);
    let tape = store.readers().futures_trades.unwrap();
    let now = MoonTime::from_unix_millis(540_000);
    // 40 trades/s. Only the last 50 seconds fit in a short tape.
    for i in 0..9_600 {
        let price = match i { 0 => 100., 1 => 90., _ => 99. };
        store.append_futures_trade(TradeHistoryRow { price, ..archive_trade(300_000 + i * 25, -1.) });
    }
    assert_eq!(tape.cached_current_utc_bar(FiveMinutes, now), None);
    store.set_short(cfg, true);
    let frozen = tape.cached_current_utc_bar(FiveMinutes, now).unwrap();
    assert_eq!(frozen.open_time.unix_millis(), 300_000);
    assert_eq!((frozen.open, frozen.high, frozen.low, frozen.close), (100., 100., 90., 99.));
    assert_eq!((frozen.volume, frozen.quote_volume), (9_600., 950_392.));
    assert_eq!(tape.cached_current_utc_bar(Minute, now), None);
    assert_eq!(tape.cached_current_utc_bar(FiveMinutes, MoonTime::ZERO), None);
    store.append_futures_trade(TradeHistoryRow { time: now, price: 105., qty: 2. });
    let live = tape.cached_current_utc_bar(FiveMinutes, now).unwrap();
    assert_eq!((live.high, live.close, live.volume), (105., 105., 9_602.));
    assert_eq!((frozen.high, frozen.close, frozen.volume), (100., 99., 9_600.));
    assert_eq!(tape.cached_current_utc_bar(FiveMinutes, MoonTime::from_unix_millis(600_000)), None);
}

#[test]
fn short_tape_covers_a_day_of_closed_bars_plus_the_forming_bar() {
    use crate::state::TradeBarInterval::{FiveMinutes, Minute};
    let cfg = MarketHistorySizing::Compact.resolve(None);
    let mut store = MarketHistoryStore::new(cfg);
    store.set_short(cfg, true);
    for i in 0..=3_000 {
        store.append_spot_trade(archive_trade(i * 60_000, -1.0));
    }
    let tape = store.readers().spot_trades.unwrap();
    let mut bars = std::collections::VecDeque::new();
    tape.copy_utc_bars(Minute, MoonTime::ZERO, &mut bars);
    assert_eq!(bars.len(), 1_000);
    let from = MoonTime::from_unix_millis((3_000 - 1_440) * 60_000);
    assert_eq!(tape.copy_utc_bars(FiveMinutes, from, &mut bars), Some(from));
    assert_eq!(bars.len(), 289);
    assert_eq!(bars[0].volume, 5.);
    assert_eq!(bars[288].volume, 1.);
    let now = bars[288].open_time;
    assert_eq!(tape.cached_current_utc_bar(FiveMinutes, now), Some(bars[288]));
    assert_eq!(tape.cached_current_utc_bar(Minute, now), Some(bars[288]));
    assert!(!store.readers().archive_trimmed());
}
