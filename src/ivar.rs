use std::cell::RefCell;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use crate::wake::{WaitSlot, Waiters};

enum State<T> {
    Empty(Waiters),
    Full(T),
}

pub struct Ivar<T>(Rc<RefCell<State<T>>>);

impl<T> Ivar<T> {
    pub fn new() -> Ivar<T> {
        Ivar(Rc::new(RefCell::new(State::Empty(Waiters::default()))))
    }

    pub fn fill(&self, value: T) -> Result<(), T> {
        let woken = {
            let mut st = self.0.borrow_mut();
            let State::Empty(waiters) = &mut *st else {
                return Err(value);
            };
            let woken = waiters.take();
            *st = State::Full(value);
            woken
        };
        woken.wake();
        Ok(())
    }

    pub fn is_full(&self) -> bool {
        matches!(*self.0.borrow(), State::Full(_))
    }
}

impl<T: Clone> Ivar<T> {
    pub fn peek(&self) -> Option<T> {
        match &*self.0.borrow() {
            State::Full(v) => Some(v.clone()),
            State::Empty(_) => None,
        }
    }

    pub fn read(&self) -> IvarRead<T> {
        IvarRead {
            ivar: self.clone(),
            slot: WaitSlot::default(),
        }
    }
}

impl<T> Default for Ivar<T> {
    fn default() -> Ivar<T> {
        Ivar::new()
    }
}

impl<T> Clone for Ivar<T> {
    fn clone(&self) -> Ivar<T> {
        Ivar(self.0.clone())
    }
}

impl<T> fmt::Debug for Ivar<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Ivar")
            .field("full", &self.is_full())
            .finish()
    }
}

pub struct IvarRead<T> {
    ivar: Ivar<T>,
    slot: WaitSlot,
}

impl<T: Clone> Future for IvarRead<T> {
    type Output = T;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
        let this = &mut *self;
        let mut st = this.ivar.0.borrow_mut();
        match &mut *st {
            State::Full(v) => Poll::Ready(v.clone()),
            State::Empty(waiters) => {
                waiters.register(&mut this.slot, cx);
                Poll::Pending
            }
        }
    }
}

impl<T> Drop for IvarRead<T> {
    fn drop(&mut self) {
        let old = match &mut *self.ivar.0.borrow_mut() {
            State::Empty(waiters) => waiters.cancel(&mut self.slot),
            State::Full(_) => None,
        };
        drop(old);
    }
}

impl<T> fmt::Debug for IvarRead<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IvarRead")
            .field("ivar", &self.ivar)
            .finish_non_exhaustive()
    }
}
