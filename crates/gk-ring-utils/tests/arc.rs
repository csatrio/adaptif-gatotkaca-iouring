//! `GkRingArc` through the public API only, as code outside the crate uses it.

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering::SeqCst},
};

use gk_ring_utils::{GkRingArc, GkRingCount, Intrusive, gk_ring_arc, gk_ring_arc_struct};

gk_ring_arc_struct! {
    #[derive(Clone)]
    struct Probe {
        text: String,
        drops: Arc<AtomicUsize>,
    }
}

impl Drop for Probe {
    fn drop(&mut self) {
        self.drops.fetch_add(1, SeqCst);
    }
}

fn probe() -> (GkRingArc<Probe>, Arc<AtomicUsize>) {
    let drops = Arc::new(AtomicUsize::new(0));
    let text = String::from("x");
    (gk_ring_arc!(Probe { text, drops: drops.clone() }), drops)
}

/// A type written by hand, not with `gk_ring_arc_struct!`.
struct Manual {
    refs: GkRingCount,
    value: u32,
}

// SAFETY: `gk_count` returns the inline `refs` field, and no code replaces it through `&self`.
unsafe impl Intrusive for Manual {
    fn gk_count(&self) -> &GkRingCount {
        &self.refs
    }
}

#[test]
fn handles_are_send_and_sync() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<GkRingArc<Probe>>();
    assert_send_sync::<GkRingArc<Manual>>();
    assert_send_sync::<GkRingCount>();
}

#[test]
fn clones_share_one_value_and_the_last_drop_frees_it() {
    let (a, drops) = probe();
    let b = a.clone();
    assert_eq!(GkRingArc::strong_count(&a), 2);
    assert!(GkRingArc::ptr_eq(&a, &b));
    drop(a);
    assert_eq!((b.text.as_str(), drops.load(SeqCst)), ("x", 0));
    drop(b);
    assert_eq!(drops.load(SeqCst), 1);
}

#[test]
fn a_hand_written_intrusive_impl_works_with_the_handle() {
    let m = GkRingArc::new(Manual { refs: GkRingCount::default(), value: 7 });
    let raw = GkRingArc::into_raw(m.clone());
    assert_eq!(GkRingArc::strong_count(&m), 2);
    // SAFETY: `raw` comes from `into_raw` on this allocation, and is taken back here once.
    let back = unsafe { GkRingArc::from_raw(raw) };
    drop(m);
    assert_eq!((back.value, GkRingArc::strong_count(&back)), (7, 1));
}
