//! A group's per-bucket state, allocated the first time a bucket is used.
//!
//! Every store has [`GROUP_COUNT`] groups, and every group has room for
//! [`BUCKET_COUNT`] buckets so that it can fan out without moving anything a
//! lock-free reader holds. Kept inline, that room is about 4.6 KB a group and
//! 1.2 MB a store before a single bucket is read, and a process that keeps
//! many small stores open (one per bundle, say) pays it for each one.
//!
//! These hold the same per-bucket slots and flags behind one `OnceLock` each:
//! a group nobody has read or written costs a pointer per kind. The split in
//! the API is the point. Reads ([`LazyFlags::load`], [`LazyFlags::take`],
//! [`LazyFlags::iter`], [`LazySlots::get`]) never allocate, and answer what an
//! untouched inline array would: `false`, or no bucket. Only a write
//! allocates ([`LazyFlags::set`], [`LazyFlags::at`], [`LazySlots::get_or_init`]).
//!
//! Ordering is unchanged. A flag is set only after `OnceLock` has published
//! its array, so a reader that finds no array reads a flag nobody had set,
//! which is what it would have read from an inline `false`.
//!
//! [`GROUP_COUNT`]: super::immutable_store::GROUP_COUNT

use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};

use super::immutable_store::BUCKET_COUNT;

/// One flag per bucket, allocated when the first is set.
#[derive(Default)]
pub struct LazyFlags(OnceLock<Box<[AtomicBool; BUCKET_COUNT]>>);

impl LazyFlags {
    pub const fn new() -> Self {
        Self(OnceLock::new())
    }

    /// The flag of bucket `index`; `false` when none has ever been set.
    #[inline]
    pub fn load(&self, index: usize, order: Ordering) -> bool {
        self.0.get().is_some_and(|flags| flags[index].load(order))
    }

    /// Clear the flag of bucket `index` and return what it was. Never allocates:
    /// a flag never set is already clear.
    #[inline]
    pub fn take(&self, index: usize, order: Ordering) -> bool {
        self.0
            .get()
            .is_some_and(|flags| flags[index].swap(false, order))
    }

    /// Clear the flag of bucket `index`, if any flag here was ever set.
    #[inline]
    pub fn clear(&self, index: usize, order: Ordering) {
        if let Some(flags) = self.0.get() {
            flags[index].store(false, order);
        }
    }

    /// Set the flag of bucket `index`.
    #[inline]
    pub fn set(&self, index: usize, order: Ordering) {
        self.all()[index].store(true, order);
    }

    /// The flag of bucket `index` itself, for a caller that will set it later
    /// (a guard that re-arms on failure, an access stamp). Allocates.
    #[inline]
    pub fn at(&self, index: usize) -> &AtomicBool {
        &self.all()[index]
    }

    /// Every flag, allocated. For a caller that sets flags it picks later.
    pub fn all(&self) -> &[AtomicBool; BUCKET_COUNT] {
        self.0
            .get_or_init(|| Box::new(std::array::from_fn(|_| AtomicBool::new(false))))
    }

    /// Whether any flag is set. Never allocates.
    pub fn any(&self, order: Ordering) -> bool {
        self.0
            .get()
            .is_some_and(|flags| flags.iter().any(|flag| flag.load(order)))
    }

    /// Whether any flag here was ever set: `false` means every flag is clear.
    #[inline]
    pub fn is_allocated(&self) -> bool {
        self.0.get().is_some()
    }

    /// Every bucket's flag, in bucket order. Never allocates.
    pub fn iter(&self, order: Ordering) -> impl Iterator<Item = bool> + '_ {
        (0..BUCKET_COUNT).map(move |index| self.load(index, order))
    }
}

/// One lazily created value per bucket, the slot array itself allocated when
/// the first value is.
pub struct LazySlots<T>(OnceLock<Box<[OnceLock<T>; BUCKET_COUNT]>>);

impl<T> Default for LazySlots<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> LazySlots<T> {
    pub const fn new() -> Self {
        Self(OnceLock::new())
    }

    /// The value of bucket `index`, if it has been created. Never allocates.
    #[inline]
    pub fn get(&self, index: usize) -> Option<&T> {
        self.0.get().and_then(|slots| slots[index].get())
    }

    /// The value of bucket `index`, created by `init` on first use.
    #[inline]
    pub fn get_or_init(&self, index: usize, init: impl FnOnce() -> T) -> &T {
        self.0
            .get_or_init(|| Box::new([const { OnceLock::new() }; BUCKET_COUNT]))[index]
            .get_or_init(init)
    }

    /// Every value created so far, in bucket order. Never allocates.
    pub fn initialized(&self) -> impl Iterator<Item = &T> + '_ {
        self.0
            .get()
            .into_iter()
            .flat_map(|slots| slots.iter().filter_map(OnceLock::get))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_of_untouched_flags_are_clear_and_allocate_nothing() {
        let flags = LazyFlags::new();
        assert!(!flags.load(7, Ordering::Relaxed));
        assert!(!flags.take(7, Ordering::Relaxed));
        flags.clear(7, Ordering::Relaxed);
        assert!(!flags.any(Ordering::Relaxed));
        assert!(flags.iter(Ordering::Relaxed).all(|set| !set));
        assert_eq!(flags.iter(Ordering::Relaxed).count(), BUCKET_COUNT);
        assert!(!flags.is_allocated());
    }

    #[test]
    fn a_set_flag_reads_back_until_taken() {
        let flags = LazyFlags::new();
        flags.set(3, Ordering::Relaxed);
        assert!(flags.is_allocated());
        assert!(flags.load(3, Ordering::Relaxed));
        assert!(!flags.load(4, Ordering::Relaxed));
        assert!(flags.any(Ordering::Relaxed));
        assert!(flags.take(3, Ordering::Relaxed));
        assert!(!flags.load(3, Ordering::Relaxed));
        flags.at(9).store(true, Ordering::Relaxed);
        assert!(flags.load(9, Ordering::Relaxed));
        flags.clear(9, Ordering::Relaxed);
        assert!(!flags.any(Ordering::Relaxed));
    }

    #[test]
    fn slots_are_created_once_and_listed_in_order() {
        let slots: LazySlots<u32> = LazySlots::new();
        assert!(slots.get(0).is_none());
        assert_eq!(slots.initialized().count(), 0);
        assert_eq!(*slots.get_or_init(5, || 50), 50);
        assert_eq!(*slots.get_or_init(5, || 99), 50, "created once");
        assert_eq!(*slots.get_or_init(2, || 20), 20);
        assert_eq!(slots.get(5), Some(&50));
        assert_eq!(slots.initialized().copied().collect::<Vec<_>>(), [20, 50]);
    }

    /// What this module is for: an untouched group's state is a few pointers,
    /// not an array per kind.
    #[test]
    fn untouched_state_is_a_pointer_not_an_array() {
        assert!(std::mem::size_of::<LazyFlags>() <= 16);
        assert!(std::mem::size_of::<LazySlots<std::sync::Arc<u8>>>() <= 16);
    }
}
