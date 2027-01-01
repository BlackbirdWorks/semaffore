//! The sync types of this crate, behind one switch: the ones of the shipped build, or under `cfg(loom)` the ones that
//! the model checker drives (`tests/loom`, `docs/dev/model-checking.md`). The shipped build names the same types as
//! without the switch.

#[cfg(not(loom))]
pub(crate) use {
    arc_swap::ArcSwap,
    parking_lot::Mutex,
    std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, AtomicU64},
};

#[cfg(loom)]
pub(crate) use loom::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, AtomicU64};
#[cfg(loom)]
pub(crate) use model::{ArcSwap, Mutex};

#[cfg(loom)]
mod model {
    //! `parking_lot` and `arc-swap` do not run under loom. These two stand in for them in a model build, with the same
    //! calls: each operation is one step under a loom mutex, which is what the real type promises (a lock, and a cell
    //! whose loads and compare-and-swap are linearizable). So the models check what this crate does with them, not
    //! the crates themselves.

    use std::ops::Deref;
    use std::sync::{Arc, PoisonError};

    use arc_swap as _;
    use loom::sync::MutexGuard;
    use parking_lot as _;

    #[derive(Debug, Default)]
    pub(crate) struct Mutex<T>(loom::sync::Mutex<T>);

    impl<T> Mutex<T> {
        pub(crate) fn lock(&self) -> MutexGuard<'_, T> {
            self.0.lock().unwrap_or_else(PoisonError::into_inner)
        }
    }

    #[derive(Debug)]
    pub(crate) struct ArcSwap<T>(Mutex<Arc<T>>);

    /// As `arc_swap::Guard`: it derefs to the `Arc` that was read.
    pub(crate) struct Guard<T>(Arc<T>);

    impl<T> Deref for Guard<T> {
        type Target = Arc<T>;

        fn deref(&self) -> &Arc<T> {
            &self.0
        }
    }

    impl<T> ArcSwap<T> {
        pub(crate) fn from_pointee(value: T) -> Self {
            Self(Mutex(loom::sync::Mutex::new(Arc::new(value))))
        }

        pub(crate) fn load(&self) -> Guard<T> {
            Guard(self.load_full())
        }

        pub(crate) fn load_full(&self) -> Arc<T> {
            Arc::clone(&self.0.lock())
        }

        pub(crate) fn compare_and_swap(&self, current: &Arc<T>, new: Arc<T>) -> Guard<T> {
            let mut held = self.0.lock();
            let found = Arc::clone(&held);
            if Arc::ptr_eq(&found, current) {
                *held = new;
            }
            drop(held);
            Guard(found)
        }
    }
}
