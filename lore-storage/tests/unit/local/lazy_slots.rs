//! The lazily allocated per-bucket state of a group (`local::lazy_slots`).

use std::sync::atomic::Ordering;

use lore_storage::local::immutable_store::BUCKET_COUNT;
use lore_storage::local::lazy_slots::{LazyFlags, LazySlots};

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
