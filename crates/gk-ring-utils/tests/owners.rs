//! Owners that go at the same moment on several threads, in every way an owner can go; a value whose `Drop` or `Clone` panics; and
//! whether anything is left over after many rounds. All of it runs under miri.

use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{
        Arc, Barrier,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    thread,
};

use gk_ring_utils::{GkRingArc, gk_ring_arc, gk_ring_arc_struct};

thread_local! {
    /// The bytes this thread holds: what it took less what it gave back.
    static HELD: Cell<isize> = const { Cell::new(0) };
}

struct Counting;

// SAFETY: the allocator of the system does the work. The count is a cell of the thread without a destructor.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let _ = HELD.try_with(|held| held.set(held.get() + layout.size() as isize));
        // SAFETY: the caller's layout, handed on.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        let _ = HELD.try_with(|held| held.set(held.get() - layout.size() as isize));
        // SAFETY: the caller's pointer and layout, handed on.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

fn held() -> isize {
    HELD.with(Cell::get)
}

/// Counts when it is dropped.
#[derive(Clone)]
struct Counted(Arc<AtomicUsize>);

impl Drop for Counted {
    fn drop(&mut self) {
        self.0.fetch_add(1, SeqCst);
    }
}

gk_ring_arc_struct! {
    #[derive(Clone)]
    struct Probe {
        text: String,
        inner: Counted,
    }
}

fn probe() -> (GkRingArc<Probe>, Arc<AtomicUsize>) {
    let drops = Arc::new(AtomicUsize::new(0));
    (gk_ring_arc!(Probe { text: String::from("x"), inner: Counted(drops.clone()) }), drops)
}

/// How an owner goes.
fn leave(owner: GkRingArc<Probe>, way: usize) -> usize {
    match way % 5 {
        0 => {
            drop(owner);
            0
        }
        1 => usize::from(GkRingArc::into_inner(owner).is_some_and(|value| value.text == "x")),
        // UNWRAP: does not panic; it is what is tested.
        2 => match GkRingArc::try_unwrap(owner) {
            Ok(value) => usize::from(value.text == "x"),
            Err(owner) => {
                drop(owner);
                0
            }
        },
        3 => {
            let raw = GkRingArc::into_raw(owner.clone());
            drop(owner);
            // SAFETY: from `into_raw` just now, and taken back once.
            usize::from(GkRingArc::into_inner(unsafe { GkRingArc::from_raw(raw) }).is_some())
        }
        _ => {
            let mut owner = owner;
            let alone = GkRingArc::get_mut(&mut owner).is_some();
            let clone = owner.clone();
            drop(owner);
            usize::from(alone && GkRingArc::strong_count(&clone) != 1) + usize::from(GkRingArc::into_inner(clone).is_some())
        }
    }
}

#[test]
fn owners_that_go_at_once_free_the_value_once() {
    const THREADS: usize = 4;
    let rounds = if cfg!(miri) { 15 } else { 5_000 };
    for round in 0..rounds {
        let (first, drops) = probe();
        let start = Arc::new(Barrier::new(THREADS));
        let threads: Vec<_> = (0..THREADS)
            .map(|thread| {
                let (owners, start) = ([first.clone(), first.clone()], start.clone());
                thread::spawn(move || {
                    start.wait();
                    let [one, other] = owners;
                    leave(one, round + thread) + leave(other, round / 5 + thread)
                })
            })
            .collect();
        drop(first);
        let mut got = 0;
        for thread in threads {
            let Ok(values) = thread.join() else { panic!("a thread panicked") };
            got += values;
        }
        assert!(got <= 1, "round {round}: {got} threads got the value");
        assert_eq!(drops.load(SeqCst), 1, "round {round}");
    }
}

gk_ring_arc_struct! {
    /// Panics as it is dropped, or as it is cloned.
    struct Fails {
        on_clone: bool,
        inner: Counted,
        text: String,
    }
}

impl Drop for Fails {
    fn drop(&mut self) {
        if !self.on_clone && !thread::panicking() {
            std::panic::resume_unwind(Box::new("planned"));
        }
    }
}

impl Clone for Fails {
    fn clone(&self) -> Self {
        std::panic::resume_unwind(Box::new("planned"))
    }
}

#[test]
fn a_value_that_panics_as_it_goes_is_freed_all_the_same() {
    let rounds = if cfg!(miri) { 20 } else { 20_000 };
    let round = |drops: &Arc<AtomicUsize>| {
        let owner = gk_ring_arc!(Fails { on_clone: false, inner: Counted(drops.clone()), text: String::from("some bytes on the heap") });
        let clone = owner.clone();
        // Not the last: nothing happens.
        drop(owner);
        assert!(catch_unwind(AssertUnwindSafe(|| drop(clone))).is_err(), "the last owner drops the value");

        let mut owner = gk_ring_arc!(Fails { on_clone: true, inner: Counted(drops.clone()), text: String::from("some bytes on the heap") });
        let clone = owner.clone();
        assert!(catch_unwind(AssertUnwindSafe(|| GkRingArc::make_mut(&mut owner).text.clear())).is_err(), "it has to be cloned");
        assert!(GkRingArc::ptr_eq(&owner, &clone) && GkRingArc::strong_count(&owner) == 2 && owner.text.len() == 22);
        drop(clone);
        assert!(GkRingArc::get_mut(&mut owner).is_some());
    };
    let drops = Arc::new(AtomicUsize::new(0));
    round(&drops);
    assert_eq!(drops.load(SeqCst), 2, "what is in a value that panicked is dropped too");
    for _ in 0..rounds {
        round(&drops);
    }
    let few = held();
    for _ in 0..2 * rounds {
        round(&drops);
    }
    assert_eq!(held(), few, "something is left of each");
    assert_eq!(drops.load(SeqCst), 2 + 6 * rounds);
}

#[test]
fn owners_that_come_and_go_leave_nothing() {
    let rounds = if cfg!(miri) { 20 } else { 100_000 };
    let round = |way: usize| {
        let (owner, drops) = probe();
        let mut clones: Vec<_> = (0..3).map(|_| owner.clone()).collect();
        let got: usize = clones.drain(..).enumerate().map(|(at, clone)| leave(clone, way + at)).sum();
        assert_eq!((got, GkRingArc::strong_count(&owner), drops.load(SeqCst)), (0, 1, 0));
        let mut owner = owner;
        let shared = owner.clone();
        GkRingArc::make_mut(&mut owner).text.push('y');
        assert_eq!((shared.text.as_str(), owner.text.as_str()), ("x", "xy"));
        assert_eq!(leave(shared, way), usize::from(matches!(way % 5, 1..=4)));
        // The value that was moved out is shared again.
        // UNWRAP: does not panic; it is what is tested.
        let Ok(value) = GkRingArc::try_unwrap(owner) else { panic!("it is the only owner") };
        let again = GkRingArc::new(value);
        assert_eq!(GkRingArc::strong_count(&again.clone()), 2);
        drop(again);
        assert_eq!(drops.load(SeqCst), 2);
    };
    for way in 0..rounds {
        round(way);
    }
    let few = held();
    for way in 0..2 * rounds {
        round(way);
    }
    assert_eq!(held(), few, "something is left of each");
}
