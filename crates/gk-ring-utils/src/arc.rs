//! [`GkRingArc`], an intrusive reference-counted pointer: [`Arc`](std::sync::Arc) with one `u64` count that lives inside the
//! value, and no weak pointers. Adapted from `GkArc` of `adaptif-gatotkaca-threadpool`, whose count is a `u32`.
//!
//! Invariants:
//! - In a shared allocation the count is the number of owners: live [`GkRingArc`]s plus pointers from
//!   [`GkRingArc::into_raw`] not yet taken back.
//! - Every [`GkRingCount`] a caller can own or borrow mutably reads 1. It starts at 1 (`new` and `clone` too), and the last
//!   owner puts it back to 1 before the value is dropped or moved out. So moving or swapping whole values through `&mut`
//!   never puts a wrong count in a [`GkRingArc`].
//! - Only this module reads or writes a count: [`GkRingCount`] has no other operations.

use std::{
    borrow::Borrow,
    cmp::Ordering,
    fmt,
    hash::{Hash, Hasher},
    marker::PhantomData,
    ops::Deref,
    ptr::NonNull,
    sync::atomic::{
        AtomicU64,
        Ordering::{Acquire, Relaxed, Release},
    },
};

/// A clone beyond this many owners aborts the process, as `Arc` does. The headroom above it keeps
/// the count from wrapping while other threads are between their increment and the abort.
const MAX_REFS: u64 = i64::MAX as u64;

/// The intrusive count of a [`GkRingArc`] value, added to a struct by
/// [`gk_ring_arc_struct!`](crate::gk_ring_arc_struct).
///
/// It takes no part in the value it is in: all counts compare equal and hash to nothing, and a
/// clone is a new count of 1. So the struct around it can derive those traits.
pub struct GkRingCount(AtomicU64);

impl GkRingCount {
    /// The count of a value with one owner.
    #[inline]
    pub fn new() -> Self {
        Self(AtomicU64::new(1))
    }
}

impl Default for GkRingCount {
    /// The same as [`GkRingCount::new`]: a count of 1.
    fn default() -> Self {
        Self::new()
    }
}

impl Clone for GkRingCount {
    fn clone(&self) -> Self {
        Self::new()
    }
}

impl fmt::Debug for GkRingCount {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("GkRingCount")
    }
}

impl PartialEq for GkRingCount {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl Eq for GkRingCount {}

impl PartialOrd for GkRingCount {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for GkRingCount {
    fn cmp(&self, _: &Self) -> Ordering {
        Ordering::Equal
    }
}

impl Hash for GkRingCount {
    fn hash<H: Hasher>(&self, _: &mut H) {}
}

/// A type that carries its own reference count. Implemented by
/// [`gk_ring_arc_struct!`](crate::gk_ring_arc_struct).
///
/// # Safety
/// `gk_count` must return the same [`GkRingCount`] on every call, one stored inline in `self` as a
/// field that no code replaces through `&self`.
pub unsafe trait Intrusive {
    /// The count inside `self`.
    fn gk_count(&self) -> &GkRingCount;
}

/// A shared owner of a `T` that counts its owners in itself: one 64-bit pointer wide, one allocation.
///
/// As with `Arc`, the functions take no `self`, so they do not hide the methods of `T`. Declare
/// the struct with [`gk_ring_arc_struct!`](crate::gk_ring_arc_struct) and create the handle with
/// [`gk_ring_arc!`](crate::gk_ring_arc). The struct must be declared in the crate that calls `gk_ring_arc!`,
/// because the count field is `pub(crate)`.
///
/// ```
/// use gk_ring_utils::{GkRingArc, gk_ring_arc, gk_ring_arc_struct};
///
/// gk_ring_arc_struct! {
///     struct Node { id: u32 }
/// }
///
/// let a = gk_ring_arc!(Node { id: 1 });
/// let b = a.clone();
/// assert_eq!(GkRingArc::strong_count(&b), 2);
/// assert_eq!(b.id, 1);
/// ```
pub struct GkRingArc<T: Intrusive> {
    ptr: NonNull<T>,
    /// A `GkRingArc` owns a `T`: it may drop it.
    _owns: PhantomData<T>,
}

// SAFETY: a `GkRingArc` on another thread gives `&T` there (needs `T: Sync`) and may be the last
// owner, which drops or moves out the `T` there (needs `T: Send`). The count is atomic.
unsafe impl<T: Intrusive + Send + Sync> Send for GkRingArc<T> {}
// SAFETY: `&GkRingArc` gives `&T` and, through `clone`, a new `GkRingArc`: the same two requirements.
unsafe impl<T: Intrusive + Send + Sync> Sync for GkRingArc<T> {}

impl<T: Intrusive> GkRingArc<T> {
    /// Move `value` to the heap, with one owner. [`gk_ring_arc!`](crate::gk_ring_arc) is the short form.
    #[inline]
    pub fn new(value: T) -> Self {
        // `value` is owned, so its count is 1 (module invariants).
        Self { ptr: NonNull::from(Box::leak(Box::new(value))), _owns: PhantomData }
    }

    #[inline]
    fn count(&self) -> &AtomicU64 {
        &self.gk_count().0
    }

    /// Give up one share, and return the allocation if it was the last.
    ///
    /// # Safety
    /// Call it once per handle, and do not use the handle afterwards.
    #[inline]
    unsafe fn release(&mut self) -> Option<Box<T>> {
        // `Release`: what this owner did with the value happens before the last owner frees it.
        if self.count().fetch_sub(1, Release) != 1 {
            return None;
        }
        // SAFETY: the count went to 0, so this was the last owner.
        Some(unsafe { self.take_last() })
    }

    /// The allocation, once the caller has taken the count from 1 to 0.
    ///
    /// # Safety
    /// The caller is the last owner, calls this once, and does not use the handle afterwards.
    #[inline]
    unsafe fn take_last(&mut self) -> Box<T> {
        // See the other owners' writes before the value is dropped or moved: the count's value
        // comes from the read-modify-writes that follow their `Release` decrements, so an
        // `Acquire` load of it synchronizes with each of them. (`fence(Acquire)` would do as
        // well, but ThreadSanitizer does not model fences and then reports this drop as a race;
        // std's `Arc` makes the same choice under the sanitizer.)
        self.count().load(Acquire);
        // Back to 1 before the caller of `drop` or the new owner sees the value (module
        // invariants).
        self.count().store(1, Relaxed);
        // SAFETY: the pointer is from `Box::leak` in `new`, and no other owner is left to use it.
        unsafe { Box::from_raw(self.ptr.as_ptr()) }
    }
}

/// The functions of `Arc`, without those for weak pointers.
impl<T: Intrusive> GkRingArc<T> {
    /// Whether both point to the same allocation.
    #[inline]
    pub fn ptr_eq(this: &Self, other: &Self) -> bool {
        this.ptr == other.ptr
    }

    /// The number of owners. Another thread can change it at any time.
    #[inline]
    pub fn strong_count(this: &Self) -> u64 {
        this.count().load(Relaxed)
    }

    /// The address of the value, valid while an owner exists.
    #[inline]
    pub fn as_ptr(this: &Self) -> *const T {
        this.ptr.as_ptr()
    }

    /// Give up the handle but keep its share of the count. Take it back with
    /// [`from_raw`](Self::from_raw), or the value leaks.
    #[inline]
    pub fn into_raw(this: Self) -> *const T {
        Self::as_ptr(&std::mem::ManuallyDrop::new(this))
    }

    /// Take back a share given up by [`into_raw`](Self::into_raw).
    ///
    /// # Safety
    /// `ptr` must come from `into_raw`, and each `into_raw` is taken back at most once.
    #[inline]
    pub unsafe fn from_raw(ptr: *const T) -> Self {
        // SAFETY: the caller got `ptr` from `into_raw`, which returns a non-null pointer.
        let ptr = unsafe { NonNull::new_unchecked(ptr.cast_mut()) };
        Self { ptr, _owns: PhantomData }
    }

    /// `&mut` to the value, if this is its only owner.
    #[inline]
    pub fn get_mut(this: &mut Self) -> Option<&mut T> {
        // `Acquire` pairs with the `Release` decrement of the owners that left.
        if this.count().load(Acquire) != 1 {
            return None;
        }
        // SAFETY: the count is 1, so `this` is the only owner. No other can appear while `this`
        // is borrowed mutably, and the returned borrow keeps it so.
        Some(unsafe { this.ptr.as_mut() })
    }

    /// `&mut` to the value, first cloning it into a new allocation if it has other owners.
    pub fn make_mut(this: &mut Self) -> &mut T
    where
        T: Clone,
    {
        if this.count().load(Acquire) != 1 {
            *this = Self::new(T::clone(this));
        }
        // SAFETY: `this` is the only owner, either found so or just created, and the returned
        // borrow of `this` keeps it so.
        unsafe { this.ptr.as_mut() }
    }

    /// The value, if this is its only owner; otherwise `this` back. It never panics: only the name is that of
    /// [`Arc::try_unwrap`](std::sync::Arc::try_unwrap).
    pub fn try_unwrap(this: Self) -> Result<T, Self> {
        if this.count().compare_exchange(1, 0, Relaxed, Relaxed).is_err() {
            return Err(this);
        }
        // SAFETY: the exchange from 1 made `this` the last owner, and it is forgotten, so its
        // `drop` does not release the share a second time.
        Ok(unsafe { *std::mem::ManuallyDrop::new(this).take_last() })
    }

    /// Give up this share; the value, if it was the last one. Of several threads that call this on
    /// all the owners, exactly one gets the value.
    pub fn into_inner(this: Self) -> Option<T> {
        let mut this = std::mem::ManuallyDrop::new(this);
        // SAFETY: `this` is forgotten, so this is the only release of its share.
        unsafe { this.release() }.map(|value| *value)
    }
}

impl<T: Intrusive> Clone for GkRingArc<T> {
    #[inline]
    fn clone(&self) -> Self {
        // `Relaxed` is enough: the new owner comes from an existing one, and handing it to
        // another thread synchronizes by itself.
        if self.count().fetch_add(1, Relaxed) > MAX_REFS {
            std::process::abort();
        }
        Self { ptr: self.ptr, _owns: PhantomData }
    }
}

impl<T: Intrusive> Drop for GkRingArc<T> {
    #[inline]
    fn drop(&mut self) {
        // SAFETY: `drop` runs once per handle, and the handle is gone after it.
        drop(unsafe { self.release() });
    }
}

impl<T: Intrusive> Deref for GkRingArc<T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &T {
        // SAFETY: the value lives while `self` holds its share, and is mutated only through a
        // unique owner borrowed mutably.
        unsafe { self.ptr.as_ref() }
    }
}

impl<T: Intrusive> AsRef<T> for GkRingArc<T> {
    fn as_ref(&self) -> &T {
        self
    }
}

impl<T: Intrusive> Borrow<T> for GkRingArc<T> {
    fn borrow(&self) -> &T {
        self
    }
}

impl<T: Intrusive + fmt::Debug> fmt::Debug for GkRingArc<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&**self, f)
    }
}

impl<T: Intrusive + fmt::Display> fmt::Display for GkRingArc<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&**self, f)
    }
}

impl<T: Intrusive + PartialEq> PartialEq for GkRingArc<T> {
    fn eq(&self, other: &Self) -> bool {
        **self == **other
    }
}

impl<T: Intrusive + Eq> Eq for GkRingArc<T> {}

impl<T: Intrusive + PartialOrd> PartialOrd for GkRingArc<T> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        (**self).partial_cmp(&**other)
    }
}

impl<T: Intrusive + Ord> Ord for GkRingArc<T> {
    fn cmp(&self, other: &Self) -> Ordering {
        (**self).cmp(&**other)
    }
}

impl<T: Intrusive + Hash> Hash for GkRingArc<T> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        (**self).hash(state);
    }
}

/// Declare a struct with named fields that [`GkRingArc`](crate::GkRingArc) can hold: it gets a
/// `gk_refs: GkRingCount` field and implements [`Intrusive`](crate::Intrusive). Type parameters are
/// bare names (no bounds or lifetimes).
#[macro_export]
macro_rules! gk_ring_arc_struct {
    (
        $(#[$meta:meta])*
        $vis:vis struct $name:ident $(<$($param:ident),+>)? {
            $($(#[$field_meta:meta])* $field_vis:vis $field:ident : $ty:ty),* $(,)?
        }
    ) => {
        $(#[$meta])*
        $vis struct $name $(<$($param),+>)? {
            pub(crate) gk_refs: $crate::GkRingCount,
            $($(#[$field_meta])* $field_vis $field: $ty,)*
        }

        // SAFETY: `gk_count` returns the inline `gk_refs` field, and `GkRingCount` has no operation
        // that replaces it through `&self`.
        unsafe impl $(<$($param),+>)? $crate::Intrusive for $name $(<$($param),+>)? {
            #[inline]
            fn gk_count(&self) -> &$crate::GkRingCount {
                &self.gk_refs
            }
        }
    };
}

/// Create a [`GkRingArc`](crate::GkRingArc) of a struct declared with [`gk_ring_arc_struct!`](crate::gk_ring_arc_struct),
/// written as a struct literal without the count: `gk_ring_arc!(Node { id: 1, name })`.
#[macro_export]
macro_rules! gk_ring_arc {
    ($name:ident $(::<$($arg:ty),+>)? { $($field:ident $(: $value:expr)?),* $(,)? }) => {
        $crate::GkRingArc::new($name $(::<$($arg),+>)? {
            gk_refs: $crate::GkRingCount::new(),
            $($field $(: $value)?,)*
        })
    };
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashSet,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering::SeqCst},
        },
    };

    use super::*;

    gk_ring_arc_struct! {
        /// Owns memory, and counts its drops.
        #[derive(Debug, Clone)]
        struct Probe {
            text: String,
            drops: Arc<AtomicUsize>,
        }
    }

    impl Drop for Probe {
        fn drop(&mut self) {
            // The last owner restored the count before this ran.
            assert_eq!(self.gk_refs.0.load(SeqCst), 1);
            self.drops.fetch_add(1, SeqCst);
        }
    }

    gk_ring_arc_struct! {
        #[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
        struct Pair<A, B> {
            a: A,
            b: B,
        }
    }

    fn probe() -> (GkRingArc<Probe>, Arc<AtomicUsize>) {
        let drops = Arc::new(AtomicUsize::new(0));
        let text = String::from("x");
        (gk_ring_arc!(Probe { text, drops: drops.clone() }), drops)
    }

    #[test]
    fn last_owner_drops_the_value_once() {
        let (a, drops) = probe();
        let b = a.clone();
        assert_eq!(GkRingArc::strong_count(&a), 2);
        assert!(GkRingArc::ptr_eq(&a, &b));
        drop(a);
        assert_eq!(drops.load(SeqCst), 0);
        assert_eq!(b.text, "x");
        assert_eq!(GkRingArc::strong_count(&b), 1);
        drop(b);
        assert_eq!(drops.load(SeqCst), 1);
    }

    #[test]
    fn count_and_handle_are_64_bits_each() {
        assert_eq!(size_of::<GkRingCount>(), size_of::<u64>());
        assert_eq!(size_of::<GkRingArc<Probe>>(), size_of::<u64>());
        assert_eq!(size_of::<Option<GkRingArc<Probe>>>(), size_of::<u64>());
    }

    #[test]
    fn get_mut_needs_a_single_owner() {
        let (mut a, _) = probe();
        let b = a.clone();
        assert!(GkRingArc::get_mut(&mut a).is_none());
        drop(b);
        let Some(value) = GkRingArc::get_mut(&mut a) else { panic!("`a` is the only owner") };
        value.text.push('y');
        assert_eq!(a.text, "xy");
    }

    #[test]
    fn make_mut_clones_only_when_shared() {
        let (mut a, drops) = probe();
        let unique = GkRingArc::as_ptr(&a);
        GkRingArc::make_mut(&mut a).text.push('1');
        assert_eq!(GkRingArc::as_ptr(&a), unique);

        let b = a.clone();
        GkRingArc::make_mut(&mut a).text.push('2');
        assert!(!GkRingArc::ptr_eq(&a, &b));
        assert_eq!((a.text.as_str(), b.text.as_str()), ("x12", "x1"));
        assert_eq!((GkRingArc::strong_count(&a), GkRingArc::strong_count(&b)), (1, 1));
        drop((a, b));
        assert_eq!(drops.load(SeqCst), 2);
    }

    #[test]
    fn try_unwrap_and_into_inner_need_the_last_owner() {
        let (a, drops) = probe();
        let b = a.clone();
        // UNWRAP: does not panic; it is what is tested, here and below.
        let Err(a) = GkRingArc::try_unwrap(a) else { panic!("`b` is an owner too") };
        assert!(GkRingArc::into_inner(a).is_none());
        // UNWRAP: as above.
        let Ok(value) = GkRingArc::try_unwrap(b) else { panic!("`b` is the only owner") };
        assert_eq!(drops.load(SeqCst), 0);
        // A value moved out can be shared again, with a count of 1.
        let c = GkRingArc::new(value);
        assert_eq!(GkRingArc::strong_count(&c), 1);
        assert!(GkRingArc::into_inner(c).is_some());
        assert_eq!(drops.load(SeqCst), 1);
    }

    #[test]
    fn raw_pointer_keeps_its_share() {
        let (a, drops) = probe();
        let raw = GkRingArc::into_raw(a.clone());
        drop(a);
        assert_eq!(drops.load(SeqCst), 0);
        // SAFETY: `raw` is from `into_raw` and is taken back only here.
        let back = unsafe { GkRingArc::from_raw(raw) };
        assert_eq!((back.text.as_str(), GkRingArc::strong_count(&back)), ("x", 1));
        drop(back);
        assert_eq!(drops.load(SeqCst), 1);
    }

    /// Swapping whole values through `&mut` moves their counts too, which are all 1.
    #[test]
    fn swapped_values_keep_a_correct_count() {
        let (mut a, drops) = probe();
        let (mut b, _) = probe();
        match (GkRingArc::get_mut(&mut a), GkRingArc::get_mut(&mut b)) {
            (Some(a), Some(b)) => std::mem::swap(a, b),
            _ => panic!("each has one owner"),
        }
        let c = a.clone();
        assert_eq!((GkRingArc::strong_count(&c), GkRingArc::strong_count(&b)), (2, 1));
        drop((a, b, c));
        assert_eq!(drops.load(SeqCst), 1);
    }

    #[test]
    fn comparisons_and_hash_are_the_value_s() {
        let a = gk_ring_arc!(Pair::<u32, &str> { a: 1, b: "one" });
        let b = gk_ring_arc!(Pair { a: 1, b: "one" });
        let c = gk_ring_arc!(Pair { a: 2, b: "two" });
        let _shared = a.clone();
        assert!(!GkRingArc::ptr_eq(&a, &b));
        assert_eq!(a, b);
        assert!(a < c);
        assert_eq!(HashSet::from([a, b, c]).len(), 2);
    }

    #[test]
    fn owners_on_several_threads_drop_the_value_once() {
        let (a, drops) = probe();
        let rounds = if cfg!(miri) { 20 } else { 10_000 };
        let threads: Vec<_> = (0..2)
            .map(|_| {
                let a = a.clone();
                std::thread::spawn(move || {
                    for _ in 0..rounds {
                        assert_eq!(a.clone().text, "x");
                    }
                })
            })
            .collect();
        drop(a);
        for t in threads {
            assert!(t.join().is_ok());
        }
        assert_eq!(drops.load(SeqCst), 1);
    }

    /// The count goes on where one of 32 bits would have wrapped to 0 and freed the value.
    #[test]
    fn count_passes_32_bits() {
        let (a, drops) = probe();
        a.count().store(u64::from(u32::MAX), SeqCst);
        let b = a.clone();
        assert_eq!(GkRingArc::strong_count(&a), 1 << 32);
        drop(b);
        assert_eq!((drops.load(SeqCst), a.text.as_str()), (0, "x"));
        a.count().store(1, SeqCst);
        drop(a);
        assert_eq!(drops.load(SeqCst), 1);
    }
}
