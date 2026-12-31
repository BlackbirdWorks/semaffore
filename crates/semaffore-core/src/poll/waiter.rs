//! The clock of the loops and the spread of their waits.

use std::time::Duration;

use crate::source::BoxFuture;

/// Waits for the next pass.
pub trait Waiter: Send + Sync {
    /// Resolves when the pass that follows should start.
    fn wait(&self, delay: Duration) -> BoxFuture<'_, ()>;
}

/// The waiter of a running relay: a timer.
#[derive(Debug, Clone, Copy, Default)]
pub struct TimerWaiter;

impl Waiter for TimerWaiter {
    fn wait(&self, delay: Duration) -> BoxFuture<'_, ()> {
        Box::pin(tokio::time::sleep(delay))
    }
}

/// A small generator of the jitter: xorshift, seeded by the caller. The jitter spreads the polls of many replicas, it
/// is not a secret.
#[derive(Debug, Clone, Copy)]
pub struct Spread(u64);

impl Spread {
    /// A generator from a seed (zero is replaced).
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::Spread;
    ///
    /// let mut spread = Spread::new(1);
    /// assert!((0.0..=1.0).contains(&spread.next_unit()));
    /// ```
    #[must_use]
    pub const fn new(seed: u64) -> Self {
        Self(if seed == 0 {
            0x9E37_79B9_7F4A_7C15
        } else {
            seed
        })
    }

    /// A generator of its own for another lane: the lanes of a relay do not share one phase.
    #[must_use]
    pub fn fork(&mut self) -> Self {
        self.next_unit();
        Self::new(self.0.rotate_left(23) ^ 0xA5A5_A5A5_5A5A_5A5A)
    }

    /// The next number in `[0, 1]`.
    pub fn next_unit(&mut self) -> f64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        f64::from(u32::try_from(self.0 >> 32).unwrap_or(u32::MAX)) / f64::from(u32::MAX)
    }
}
