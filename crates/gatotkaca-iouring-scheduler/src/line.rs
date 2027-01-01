//! The operations that wait for a slot of the ring, in the order they came.

use std::{cell::RefCell, collections::VecDeque, task::Waker};

use gatotkaca_iouring_contracts::work::Place;

#[derive(Default)]
pub(crate) struct Line {
    waiting: RefCell<Waiting>,
}

#[derive(Default)]
struct Waiting {
    /// By their numbers, the smallest first.
    wakers: VecDeque<(u64, Waker)>,
    /// The number of the next one.
    next: u64,
}

impl Waiting {
    /// Where the one of `place` stands. The error is of no use.
    fn find(&self, place: Place) -> Result<usize, usize> {
        match place {
            Place::New => Err(0),
            Place::Number(number) => self.wakers.binary_search_by_key(&number, |(number, _)| *number),
        }
    }
}

// Cloning and dropping a waker is code of the executor: done while the line is not borrowed.
impl Line {
    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.waiting.borrow().wakers.len()
    }

    /// Keep the place of an operation, or give it one at the end. The last waker counts.
    pub(crate) fn wait(&self, place: Place, waker: &Waker) -> Place {
        let known = {
            let waiting = self.waiting.borrow();
            waiting.find(place).is_ok_and(|index| waiting.wakers[index].1.will_wake(waker))
        };
        if known {
            return place;
        }
        let new = waker.clone();
        let mut waiting = self.waiting.borrow_mut();
        // Looked up again: that code can have used the ring.
        if let Ok(index) = waiting.find(place) {
            let old = std::mem::replace(&mut waiting.wakers[index].1, new);
            drop(waiting);
            drop(old);
            return place;
        }
        let number = waiting.next;
        waiting.next += 1;
        waiting.wakers.push_back((number, new));
        Place::Number(number)
    }

    pub(crate) fn leave(&self, place: Place) {
        let mut waiting = self.waiting.borrow_mut();
        let left = waiting.find(place).map(|index| waiting.wakers.remove(index));
        drop(waiting);
        drop(left);
    }

    /// Wake the first `count`, which lose their place. One that finds no slot after all goes to the end.
    pub(crate) fn wake(&self, count: usize) {
        for _ in 0..count {
            // Taken out before it runs, so that a panic leaves the others for the next call.
            let first = self.waiting.borrow_mut().wakers.pop_front();
            let Some((_, waker)) = first else { return };
            waker.wake();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering::Relaxed},
        },
        task::Wake,
    };

    use super::*;

    #[derive(Default)]
    struct Count(AtomicUsize);
    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Relaxed);
        }
    }

    fn task() -> (Arc<Count>, Waker) {
        let count = Arc::new(Count::default());
        (count.clone(), Waker::from(count))
    }

    #[test]
    fn a_place_is_kept_and_the_last_waker_counts() {
        let line = Line::default();
        let ((a, first), (b, second), (c, third)) = (task(), task(), task());
        let place = line.wait(Place::New, &first);
        let behind = line.wait(Place::New, &second);
        assert_ne!(place, behind);
        assert_eq!((line.wait(place, &first), line.wait(place, &third), line.len()), (place, place, 2));
        assert_eq!((Arc::strong_count(&a), Arc::strong_count(&c)), (2, 3), "the first waker is let go");
        line.wake(1);
        assert_eq!([&a, &b, &c].map(|count| count.0.load(Relaxed)), [0, 0, 1]);
        // Who was woken has lost the place, and goes to the end.
        assert_ne!(line.wait(place, &third), place);
        line.wake(1);
        assert_eq!([&a, &b, &c].map(|count| count.0.load(Relaxed)), [0, 1, 1]);
        line.wake(5);
        assert_eq!((c.0.load(Relaxed), line.len()), (2, 0));
    }

    #[test]
    fn leaving_takes_out_one_and_only_that() {
        let line = Line::default();
        let tasks = [task(), task(), task()];
        let places = tasks.each_ref().map(|(_, waker)| line.wait(Place::New, waker));
        for place in [places[1], places[1], Place::New, Place::Number(99)] {
            line.leave(place);
            assert_eq!(line.len(), 2);
        }
        assert_eq!(tasks.each_ref().map(|(count, _)| Arc::strong_count(count)), [3, 2, 3]);
        line.wake(2);
        assert_eq!(tasks.each_ref().map(|(count, _)| count.0.load(Relaxed)), [1, 0, 1]);
    }

    thread_local! {
        static LINE: Line = Line::default();
    }

    /// A task that uses the line whenever it can: it must not be borrowed meanwhile.
    struct Nosy(Arc<AtomicUsize>);

    impl Nosy {
        fn look(&self) {
            LINE.with(|line| line.leave(line.wait(Place::New, Waker::noop())));
            self.0.fetch_add(1, Relaxed);
        }
    }

    impl Wake for Nosy {
        fn wake(self: Arc<Self>) {
            self.look();
        }
    }

    impl Drop for Nosy {
        fn drop(&mut self) {
            self.look();
        }
    }

    #[test]
    fn the_code_of_a_task_may_use_the_line() {
        let looks = Arc::new(AtomicUsize::new(0));
        let wait = || LINE.with(|line| line.wait(Place::New, &Waker::from(Arc::new(Nosy(looks.clone())))));
        // Dropped as another waker takes its place, as it leaves, and after it was woken.
        let replaced = wait();
        LINE.with(|line| line.wait(replaced, Waker::noop()));
        assert_eq!(looks.load(Relaxed), 1);
        LINE.with(|line| line.leave(wait()));
        assert_eq!(looks.load(Relaxed), 2);
        wait();
        LINE.with(|line| line.wake(2));
        assert_eq!((looks.load(Relaxed), LINE.with(Line::len)), (4, 0));
    }
}
