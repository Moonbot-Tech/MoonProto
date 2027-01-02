//! Market-level retained-history registry.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use super::*;

#[derive(Default)]
pub(crate) struct MarketHistoryRegistry {
    default_config: MarketHistoryConfig,
    full_markets: FullMarkets,
    eps_profile: crate::state::eps::EpsProfile,
    deltas_by_trades: bool,
    stores: HashMap<SharedMarketName, MarketHistoryStore>,
}

impl MarketHistoryRegistry {
    pub(crate) fn new(default_config: MarketHistoryConfig) -> Self {
        Self {
            default_config,
            full_markets: None,
            eps_profile: crate::state::eps::EpsProfile::default(),
            deltas_by_trades: false,
            stores: HashMap::new(),
        }
    }

    pub(crate) fn set_eps_profile(&mut self, eps_profile: crate::state::eps::EpsProfile) {
        if self.eps_profile == eps_profile {
            return;
        }
        self.eps_profile = eps_profile;
        for store in self.stores.values_mut() {
            store.set_eps_profile(eps_profile);
        }
    }

    pub(crate) fn set_deltas_by_trades(&mut self, enabled: bool) {
        if self.deltas_by_trades == enabled {
            return;
        }
        self.deltas_by_trades = enabled;
        for store in self.stores.values_mut() {
            store.set_deltas_by_trades(enabled);
        }
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.stores.len()
    }

    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self.stores.is_empty()
    }

    #[cfg(test)]
    pub(crate) fn contains_market(&self, market_name: &str) -> bool {
        self.stores.contains_key(market_name)
    }

    #[cfg(test)]
    pub(crate) fn get(&self, market_name: &str) -> Option<&MarketHistoryStore> {
        self.stores.get(market_name)
    }

    pub(crate) fn get_mut(&mut self, market_name: &str) -> Option<&mut MarketHistoryStore> {
        self.stores.get_mut(market_name)
    }

    pub(crate) fn set_full_markets(&mut self, names: FullMarkets) {
        match (&self.full_markets, &names) {
            (None, None) => return,
            (Some(old), Some(new)) => {
                for name in old.symmetric_difference(new) {
                    if let Some(store) = self.stores.get_mut(name.as_str()) {
                        store.set_short(self.default_config, !new.contains(name));
                    }
                }
            }
            (Some(set), None) | (None, Some(set)) => {
                for (name, store) in &mut self.stores {
                    if !set.contains(name.as_ref()) {
                        store.set_short(self.default_config, names.is_some());
                    }
                }
            }
        }
        self.full_markets = names;
    }

    pub(crate) fn configure_markets<S>(
        &mut self,
        market_names: &[S],
        scope: Option<&TradeStorageScope>,
    ) -> usize
    where
        S: AsRef<str>,
    {
        let Some(scope) = scope else {
            self.stores.clear();
            return 0;
        };

        let mut desired = HashSet::with_capacity(market_names.len());
        for name in market_names {
            let name = name.as_ref();
            if !scope.contains(name) {
                continue;
            }
            let name = SharedMarketName::from(name);
            desired.insert(name);
        }
        self.stores.retain(|name, _| desired.contains(name));
        for name in desired {
            #[cfg(feature = "trade-feed")]
            let chart = scope.chart(&name);
            #[cfg(not(feature = "trade-feed"))]
            let chart = true;
            #[cfg(feature = "trade-feed")]
            let live = matches!(scope, TradeStorageScope::Feed(feed) if feed.analytics(&name));
            let short = self.full_markets.as_ref().is_some_and(|set| !set.contains(name.as_ref()));
            let _store = self.stores.entry(name).or_insert_with(|| {
                let mut store = MarketHistoryStore::new_with_eps_profile(self.default_config, self.eps_profile, chart);
                if short {
                    store.set_short(self.default_config, true);
                }
                store.set_deltas_by_trades(self.deltas_by_trades);
                store
            });
            #[cfg(feature = "trade-feed")]
            {
                if _store.chart != chart {
                    _store.configure_chart(self.default_config, chart);
                    if short {
                        _store.set_short(self.default_config, true);
                    }
                }
                _store.live_analytics = live;
            }
        }
        self.stores.len()
    }

    #[cfg(test)]
    pub(crate) fn readers(&self, market_name: &str) -> Option<MarketHistoryReaders> {
        self.stores
            .get(market_name)
            .map(MarketHistoryStore::readers)
    }

    #[cfg(test)]
    pub(crate) fn read_handle(&self, market_name: &str) -> Option<MarketHistoryReadHandle> {
        self.stores
            .get(market_name)
            .map(MarketHistoryStore::read_handle)
    }

    pub(crate) fn read_handles(&self) -> Vec<(Arc<str>, MarketHistoryReadHandle)> {
        self.stores
            .iter()
            .map(|(name, store)| (Arc::clone(name), store.read_handle()))
            .collect()
    }

    // parity: MoonBot MarketsU.pas:TMarket.ResizeOrdersHistory
    pub(crate) fn compact_evicted_futures(&mut self, now_time: MoonTime) -> usize {
        self.stores
            .values_mut()
            .map(|store| store.compact_evicted_futures(now_time))
            .sum()
    }

    pub(crate) fn refresh_derived_analytics(&mut self, now_time: MoonTime) {
        for store in self.stores.values_mut() {
            store.refresh_derived_analytics(now_time);
        }
    }

    pub(crate) fn warm_up_next_market(
        &mut self,
        page_size: usize,
        market_index: &mut usize,
    ) -> usize {
        if self.stores.is_empty() || page_size == 0 {
            *market_index = 0;
            return 0;
        }
        if *market_index >= self.stores.len() {
            *market_index = 0;
        }

        let touched = self
            .stores
            .values_mut()
            .nth(*market_index)
            .map_or(0, |store| store.warm_up_memory(page_size));
        *market_index += 1;
        touched
    }

    #[cfg(any(test, feature = "diagnostics"))]
    pub(crate) fn diag_fill_market_history_to_capacity(
        &mut self,
        market_name: &str,
        now_time: MoonTime,
        span_ms: i64,
    ) -> bool {
        let Some(store) = self.stores.get_mut(market_name) else {
            return false;
        };
        store.diag_fill_to_capacity(now_time, span_ms);
        true
    }
}
