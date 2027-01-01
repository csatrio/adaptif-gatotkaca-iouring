//! `sleep` and `timeout` on a wheel that the test drives, with a time of its own. Without a ring and a thread, so that miri runs it: the
//! wheel links each timer where it lies inside of these futures.

use std::{
    future::{Future, pending, ready},
    io::ErrorKind,
    pin::{Pin, pin},
    task::{Context, Poll, Waker},
    time::{Duration, Instant},
};

use gatotkaca_iouring_scheduler::timers::{
    Deadline,
    adaptif_gatotkaca_timers::{TimerLocalWheel, contracts::TimerDrive},
    sleep_until, timeout, timeout_at,
};

fn poll<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(Waker::noop()))
}

#[test]
fn a_sleep_is_reset_and_given_up_where_it_lies() {
    let start = Instant::now();
    let at = |millis| start + Duration::from_millis(millis);
    let wheel = TimerLocalWheel::new(start);
    let mut first = pin!(sleep_until(&wheel, at(10)));
    let mut boxed = Box::pin(sleep_until(&wheel, at(10)));
    assert!(poll(first.as_mut()).is_pending() && poll(boxed.as_mut()).is_pending());
    first.as_mut().reset(at(30));
    drop(boxed);
    assert!(wheel.fire_due(at(10)).is_ok_and(|woke| !woke));
    assert!(poll(first.as_mut()).is_pending() && first.deadline() == Deadline::At(at(30)));
    assert!(wheel.fire_due(at(30)).is_ok_and(|woke| woke));
    assert!(matches!(poll(first.as_mut()), Poll::Ready(Ok(()))));
}

#[test]
fn a_timeout_ends_with_what_comes_first() {
    let start = Instant::now();
    let wheel = TimerLocalWheel::new(start);
    let done = pin!(timeout(&wheel, Duration::MAX, ready(3)));
    assert!(matches!(poll(done), Poll::Ready(Ok(3))));
    let mut limited = pin!(timeout_at(&wheel, start + Duration::from_millis(5), pending::<()>()));
    assert!(poll(limited.as_mut()).is_pending());
    assert!(wheel.fire_due(start + Duration::from_millis(5)).is_ok_and(|woke| woke));
    assert!(matches!(poll(limited), Poll::Ready(Err(error)) if error.kind() == ErrorKind::TimedOut));
}

#[test]
fn who_waits_on_stopped_timers_is_told() {
    let wheel = TimerLocalWheel::new(Instant::now());
    let mut waits = pin!(sleep_until(&wheel, Deadline::Never));
    assert!(poll(waits.as_mut()).is_pending());
    assert!(wheel.stop().is_ok());
    assert!(matches!(poll(waits), Poll::Ready(Err(error)) if error.kind() == ErrorKind::NotConnected));
}
