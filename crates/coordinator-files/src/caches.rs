/*!
 * [`StoreCaches`]: what the engines keep in memory of one database, shared by every
 * connection of the process that has it open: caches of its files, and the rows of an
 * engine that keeps them in memory only.
 */

use std::any::{Any, TypeId};
use std::sync::{Arc, Mutex, PoisonError};

/**
 * The in-memory state the engines keep of one database: one value of each type an
 * engine asks for, made on first use and shared by every connection of the process that
 * has the database open (see [`FileStore::caches`](crate::FileStore::caches)). A value is
 * a cache of the database's files (`ColumnStore`' marks and blocks), or the RAM-resident
 * versions of a `MemoryStore` table backed by its durable journal. An engine keys its value by
 * a type of its own, so engines never share one; the value synchronizes itself,
 * since connections may run on several threads.
 *
 * The values live as long as the database is open in the process: an on-disk
 * database's are held by its [`DirectoryLock`](crate::DirectoryLock), so they go when the
 * last connection does, and a database opened again starts with empty ones, as does a
 * directory replaced under the same path. An in-memory store's are its own.
 *
 * # Examples
 *
 * ```
 * use std::sync::atomic::{AtomicU32, Ordering};
 * use coordinator_files::StoreCaches;
 *
 * let caches = StoreCaches::default();
 * caches.get::<AtomicU32>().store(7, Ordering::Relaxed);
 * assert_eq!(caches.get::<AtomicU32>().load(Ordering::Relaxed), 7); // the same value
 * ```
 */
#[derive(Default)]
pub struct StoreCaches {
    slots: Mutex<Vec<(TypeId, Arc<dyn Any + Send + Sync>)>>,
}

impl StoreCaches {
    /**
     * The database's value of type `T`, made with `T::default()` on first use.
     *
     * # Returns
     *
     * The one value of `T` every connection to the database shares.
     */
    pub fn get<T: Default + Send + Sync + 'static>(&self) -> Arc<T> {
        self.get_with(T::default)
    }

    /**
     * The database's value of type `T`, made by `init` when no value exists yet.
     * Later callers reuse the existing value and do not run their factories.
     */
    pub fn get_with<T: Send + Sync + 'static>(&self, init: impl FnOnce() -> T) -> Arc<T> {
        let id = TypeId::of::<T>();
        // A slot is added in one push, so a panic elsewhere cannot leave the list
        // half-updated: a poisoned lock is taken over.
        let mut slots = self.slots.lock().unwrap_or_else(PoisonError::into_inner);
        let any = match slots.iter().find(|(t, _)| *t == id) {
            Some((_, any)) => Arc::clone(any),
            None => {
                let any: Arc<dyn Any + Send + Sync> = Arc::new(init());
                slots.push((id, Arc::clone(&any)));
                any
            }
        };
        // The slot of `TypeId::of::<T>()` holds a `T`.
        any.downcast::<T>()
            .unwrap_or_else(|_| unreachable!("the slot of a type holds that type"))
    }

    /**
     * Return the existing database value of type `T` if already initialized, or `None`
     * without allocating or running any factory.
     *
     * Used by read-only telemetry scrapers so inspecting cache or registry metrics never
     * lazily instantiates unused subsystems.
     *
     * # Returns
     *
     * `Some(Arc<T>)` when a slot for `T` already exists, otherwise `None`.
     */
    pub fn try_get<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        let id = TypeId::of::<T>();
        let slots = self.slots.lock().unwrap_or_else(PoisonError::into_inner);
        let any = slots
            .iter()
            .find(|(t, _)| *t == id)
            .map(|(_, a)| Arc::clone(a))?;
        Some(
            any.downcast::<T>()
                .unwrap_or_else(|_| unreachable!("the slot of a type holds that type")),
        )
    }
}

impl std::fmt::Debug for StoreCaches {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let slots = self
            .slots
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len();
        f.debug_struct("StoreCaches")
            .field("slots", &slots)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    #[test]
    fn a_factory_initializes_a_slot_only_once() {
        let caches = StoreCaches::default();
        let first = caches.get_with(|| AtomicUsize::new(7));
        let second = caches.get_with(|| panic!("the existing value must be reused"));
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(second.load(std::sync::atomic::Ordering::Relaxed), 7);
        assert!(Arc::ptr_eq(&first, &caches.get::<AtomicUsize>()));
    }

    #[test]
    fn try_get_does_not_initialize_missing_slots() {
        let caches = StoreCaches::default();
        assert!(caches.try_get::<AtomicUsize>().is_none());
        assert!(caches.try_get::<AtomicUsize>().is_none());
        let created = caches.get_with(|| AtomicUsize::new(42));
        let found = caches
            .try_get::<AtomicUsize>()
            .expect("slot exists after initialization");
        assert!(Arc::ptr_eq(&created, &found));
        assert_eq!(found.load(std::sync::atomic::Ordering::Relaxed), 42);
    }
}
