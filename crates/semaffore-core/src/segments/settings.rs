//! The [`SegmentSetup`] that the bootstrap file describes.

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use semaffore_config::{Bootstrap, BreakerSettings};

use super::{
    BreakerTuning, CallBound, ConnStates, DEFAULT_CALL_TIMEOUT, Normalize, SegmentSetup, Ticker,
};
use crate::poll::Waiter;
use crate::store::Store;

impl SegmentSetup {
    /// The setup of the `segments` block of the bootstrap file over the stores and key prefixes of its connections,
    /// with the clock of the caches and the waiter that ends a lookup call.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    /// use semaffore_config::Bootstrap;
    /// use semaffore_core::{SegmentSetup, SystemTicker, TimerWaiter};
    ///
    /// let bootstrap = Bootstrap::from_yaml_with(
    ///     "version: 2\nconnections:\n  one: {type: file, path: .}\nflagSets:\n  sources:\n    - {connection: one, prefix: src}\n",
    ///     &Default::default(),
    /// )
    /// .unwrap();
    /// let setup = SegmentSetup::from_bootstrap(
    ///     &bootstrap,
    ///     Default::default(),
    ///     Default::default(),
    ///     Arc::new(SystemTicker::start()),
    ///     Arc::new(TimerWaiter),
    /// );
    /// assert_eq!((setup.max_id, setup.stores.len()), (0, 0));
    /// ```
    #[must_use]
    pub fn from_bootstrap(
        bootstrap: &Bootstrap,
        stores: BTreeMap<String, Arc<dyn Store>>,
        prefixes: BTreeMap<String, String>,
        clock: Arc<dyn Ticker>,
        waiter: Arc<dyn Waiter>,
    ) -> Self {
        let call_timeout = Self::call_timeout_of(bootstrap);
        Self {
            states: ConnStates::default(),
            call: CallBound::new(Some(call_timeout), waiter)
                .with_breaker_off(breaker_tuning(bootstrap))
                .with_breaker(breaker_on(bootstrap).then(|| breaker_tuning(bootstrap)))
                .with_concurrency(concurrency_limit(bootstrap)),
            stores,
            prefixes,
            clock,
            lru: bootstrap.segments.and_then(|s| s.lru),
            max_id: bootstrap
                .segments
                .and_then(|s| s.resolver)
                .and_then(|r| r.max_id_bytes)
                .and_then(|n| usize::try_from(n).ok())
                .unwrap_or(0),
            normalize: normalize(bootstrap),
        }
    }

    /// `segments.resolver.callTimeout` of the bootstrap file, or its default: the bound of one lookup call, which a
    /// store adapter takes too.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::Bootstrap;
    /// use semaffore_core::{DEFAULT_CALL_TIMEOUT, SegmentSetup};
    ///
    /// let bootstrap = Bootstrap::from_yaml_with(
    ///     "version: 2\nconnections:\n  one: {type: file, path: .}\nflagSets:\n  sources:\n    - {connection: one, prefix: src}\n",
    ///     &Default::default(),
    /// )
    /// .unwrap();
    /// assert_eq!(SegmentSetup::call_timeout_of(&bootstrap), DEFAULT_CALL_TIMEOUT);
    /// ```
    #[must_use]
    pub fn call_timeout_of(bootstrap: &Bootstrap) -> Duration {
        bootstrap
            .segments
            .and_then(|s| s.resolver)
            .and_then(|r| r.call_timeout)
            .map_or(DEFAULT_CALL_TIMEOUT, semaffore_config::Duration::get)
    }
}

/// `segments.resolver.default.normalize`, none when unset.
fn normalize(bootstrap: &Bootstrap) -> Normalize {
    let written = bootstrap
        .segments
        .and_then(|s| s.resolver)
        .and_then(|r| r.default)
        .and_then(|t| t.normalize);
    match written {
        Some(semaffore_config::Normalize::TrimLower) => Normalize::TrimLower,
        Some(semaffore_config::Normalize::None) | None => Normalize::None,
    }
}

/// The settings of `segments.resolver.default.breaker`.
fn breaker_tuning(bootstrap: &Bootstrap) -> BreakerTuning {
    let breaker = default_breaker(bootstrap);
    BreakerTuning::new(
        breaker.and_then(|b| b.failures),
        breaker
            .and_then(|b| b.cooldown)
            .map(semaffore_config::Duration::get),
    )
}

/// Is the breaker of the default block on? It is unless `enabled: false`.
fn breaker_on(bootstrap: &Bootstrap) -> bool {
    default_breaker(bootstrap).and_then(|b| b.enabled) != Some(false)
}

fn default_breaker(bootstrap: &Bootstrap) -> Option<BreakerSettings> {
    bootstrap
        .segments
        .and_then(|s| s.resolver)
        .and_then(|r| r.default)
        .and_then(|d| d.breaker)
}

/// `segments.resolver.default.concurrency.limit`; `None`, no cap, when unset or 0.
fn concurrency_limit(bootstrap: &Bootstrap) -> Option<NonZeroUsize> {
    let limit = bootstrap
        .segments
        .and_then(|s| s.resolver)
        .and_then(|r| r.default)
        .and_then(|d| d.concurrency)
        .and_then(|c| c.limit)?;
    NonZeroUsize::new(usize::try_from(limit).unwrap_or(0))
}
