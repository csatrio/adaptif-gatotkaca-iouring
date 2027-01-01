//! An operation whose result nobody waits for at the moment. It gives its slot back as soon as the kernel is done, and not only when somebody asks
//! for the result, which is kept here.

use std::{cell::RefCell, mem, rc::Rc, task::Waker};

use gatotkaca_iouring_contracts::{
    completion::{Completion, Completions, to_result},
    work::{Idle, Place},
};

use super::{
    Operation,
    shared::Shared,
    slots::{HandedOver, LetGo, Token},
};

/// What may happen to an operation while it is [set aside](super::Op::set_aside).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WhileAside {
    /// It goes on to its end: for one that ends by itself soon, such as a read of a file.
    GoesOn,
    /// The scheduler may have it cancelled for another that waits for a slot: for one that can last, such as a receive.
    MayStop,
}

/// The slot holds it until the last completion, as the operation in it has what the kernel works on. The [`Op`](super::Op) holds it too.
pub(super) struct Aside<O> {
    shared: Rc<Shared>,
    token: Token,
    // Not borrowed while code of others runs.
    state: RefCell<State<O>>,
}

enum State<O> {
    /// The kernel is not done with it.
    InFlight(InFlight<O>),
    /// The result was not asked for yet.
    Over(O, i32, u32),
    /// The ring closed while the kernel was not done with it, and its future is still there: no result comes any more.
    Lost(O),
    /// It went back to its future, or the future is gone.
    Gone,
}

struct InFlight<O> {
    operation: O,
    /// The task to be woken at the end, or one that does nothing.
    waker: Waker,
    /// Where the offer of its slot stands.
    offer: Place,
    whose: Whose,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Whose {
    /// Of a future that nobody polls at the moment.
    Idle,
    /// The same, and it is being cancelled.
    Stopping,
    /// The future was dropped.
    Nobody,
}

/// What a task finds that asks for the result.
pub(super) enum Taken<O> {
    /// It is in flight, and in its slot as before.
    Back(Token, O),
    Over(O, i32, u32),
    /// The ring closed while the kernel may still have used it.
    Lost(O),
    /// There is nothing to have yet, and the task will be woken.
    Not,
}

impl<O: Operation> Aside<O> {
    /// Put the operation of `token` aside.
    pub(super) fn new(shared: Rc<Shared>, token: Token, operation: O) -> Rc<Self> {
        let in_flight = InFlight { operation, waker: Waker::noop().clone(), offer: Place::New, whose: Whose::Idle };
        let this = Rc::new(Self { shared, token, state: RefCell::new(State::InFlight(in_flight)) });
        let handed = this.shared.core.borrow_mut().slots.hand_over(token, this.clone());
        match handed {
            HandedOver::InFlight(was) => drop(was),
            HandedOver::Done(res, flags) => _ = this.finish(res, flags),
            // The ring closed before: the future hears of it, and what the kernel may still use is never freed.
            HandedOver::Lost => this.closed(),
        }
        this
    }

    pub(super) fn token(&self) -> Token {
        self.token
    }

    /// Let others have its slot, if the kernel is not done. Not for one that must happen, like a close.
    pub(super) fn offer(self: &Rc<Self>) {
        let is_new = matches!(&*self.state.borrow(), State::InFlight(InFlight { offer: Place::New, .. }));
        if is_new && O::CANCEL_ON_DROP {
            let owner = Rc::downgrade(self);
            let place = self.shared.queue.offer_slot(owner);
            if let State::InFlight(in_flight) = &mut *self.state.borrow_mut() {
                in_flight.offer = place;
            }
        }
    }

    /// A task asks for the result.
    pub(super) fn take(&self, waker: &Waker) -> Taken<O> {
        // Code of the executor, which can drive the ring: called while nothing is borrowed.
        let waker = waker.clone();
        let owner = self.shared.core.borrow_mut().slots.take_back(self.token);
        let mut state = self.state.borrow_mut();
        let (taken, offer, waker) = match (mem::replace(&mut *state, State::Gone), &owner) {
            (State::InFlight(in_flight), LetGo::Owner(_)) => (Taken::Back(self.token, in_flight.operation), in_flight.offer, waker),
            // The completion is on its way here.
            (State::InFlight(mut in_flight), _) => {
                let was = mem::replace(&mut in_flight.waker, waker);
                *state = State::InFlight(in_flight);
                (Taken::Not, Place::New, was)
            }
            (State::Over(operation, res, flags), _) => (Taken::Over(operation, res, flags), Place::New, waker),
            (State::Lost(operation), _) => (Taken::Lost(operation), Place::New, waker),
            (State::Gone, _) => (Taken::Not, Place::New, waker),
        };
        drop(state);
        self.shared.queue.withdraw_slot(offer);
        drop((owner, waker));
        taken
    }

    /// The future is dropped.
    pub(super) fn give_up(&self) {
        let mut state = self.state.borrow_mut();
        match mem::replace(&mut *state, State::Gone) {
            State::InFlight(mut in_flight) => {
                let whose = mem::replace(&mut in_flight.whose, Whose::Nobody);
                let was = mem::replace(&mut in_flight.waker, Waker::noop().clone());
                *state = State::InFlight(in_flight);
                drop(state);
                drop(was);
                if O::CANCEL_ON_DROP && whose != Whose::Stopping {
                    self.shared.cancel_or_later(self.token);
                }
            }
            State::Over(operation, res, flags) => {
                drop(state);
                operation.discard(to_result(res), flags);
            }
            // The kernel may still use what is in it: it is never freed.
            State::Lost(operation) => mem::forget(operation),
            State::Gone => {}
        }
    }

    /// The kernel is done. Returns the task to wake.
    fn finish(&self, res: i32, flags: u32) -> Waker {
        let mut state = self.state.borrow_mut();
        let in_flight = match mem::replace(&mut *state, State::Gone) {
            State::InFlight(in_flight) => in_flight,
            other => {
                *state = other;
                return Waker::noop().clone();
            }
        };
        let InFlight { operation, waker, offer, whose } = in_flight;
        if whose == Whose::Nobody {
            drop(state);
            self.shared.queue.withdraw_slot(offer);
            operation.discard(to_result(res), flags);
        } else {
            *state = State::Over(operation, res, flags);
            drop(state);
            self.shared.queue.withdraw_slot(offer);
        }
        waker
    }
}

impl<O: Operation> Completions for Aside<O> {
    fn completed(&self, completion: Completion) {
        // The slot hands on the first result, after the last completion.
        self.finish(completion.res, completion.flags).wake();
    }

    /// The ring closed while the kernel had the operation. Its future hears of it when it is polled, so the task that waits is woken. Without a
    /// future the operation stays here, where the slot keeps it for the kernel.
    fn closed(&self) {
        let mut state = self.state.borrow_mut();
        let in_flight = match mem::replace(&mut *state, State::Gone) {
            State::InFlight(in_flight) if in_flight.whose != Whose::Nobody => in_flight,
            other => return *state = other,
        };
        let InFlight { operation, waker, offer, .. } = in_flight;
        *state = State::Lost(operation);
        drop(state);
        self.shared.queue.withdraw_slot(offer);
        waker.wake();
    }
}

impl<O: Operation> Idle for Aside<O> {
    fn stop_if_idle(&self) -> bool {
        match &mut *self.state.borrow_mut() {
            State::InFlight(in_flight) => match in_flight.whose {
                Whose::Idle => in_flight.whose = Whose::Stopping,
                Whose::Stopping | Whose::Nobody => return true,
            },
            State::Over(..) | State::Lost(_) | State::Gone => return false,
        }
        self.shared.cancel_or_later(self.token);
        true
    }
}
