use std::cell::{Cell, RefCell};
use std::fmt;
use std::rc::{Rc, Weak};

use crate::pipe::{PipeReader, pipe};

type Callback<T> = Rc<RefCell<dyn FnMut(&T)>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Subscriber(u64);

struct Inner<T> {
    subs: RefCell<Vec<(Subscriber, Callback<T>)>>,
    pending: RefCell<Vec<Subscriber>>,
    writing: Cell<bool>,
    next: Cell<u64>,
}

impl<T> Inner<T> {
    fn remove(&self, s: Subscriber) -> bool {
        let mut subs = self.subs.borrow_mut();
        let Some(i) = subs.iter().position(|(id, _)| *id == s) else {
            return false;
        };
        let old = subs.remove(i);
        drop(subs);
        drop(old);
        true
    }
}

struct WriteGuard<'a, T>(&'a Inner<T>);

impl<T> Drop for WriteGuard<'_, T> {
    fn drop(&mut self) {
        self.0.writing.set(false);
        let pending = self.0.pending.take();
        for s in pending {
            self.0.remove(s);
        }
    }
}

pub struct Bus<T>(Rc<Inner<T>>);

impl<T> Bus<T> {
    pub fn new() -> Bus<T> {
        Bus(Rc::new(Inner {
            subs: RefCell::new(Vec::new()),
            pending: RefCell::new(Vec::new()),
            writing: Cell::new(false),
            next: Cell::new(0),
        }))
    }

    pub fn write(&self, value: &T) {
        assert!(
            !self.0.writing.get(),
            "Bus::write called from a subscriber of the same bus"
        );
        self.0.writing.set(true);
        let _guard = WriteGuard(&self.0);
        let n = self.0.subs.borrow().len();
        for i in 0..n {
            let f = self.0.subs.borrow()[i].1.clone();
            (f.borrow_mut())(value);
        }
    }

    pub fn subscribe(&self, f: impl FnMut(&T) + 'static) -> Subscriber {
        let id = Subscriber(self.0.next.get());
        self.0.next.set(id.0 + 1);
        self.0
            .subs
            .borrow_mut()
            .push((id, Rc::new(RefCell::new(f))));
        id
    }

    pub fn unsubscribe(&self, s: Subscriber) -> bool {
        let live = self.0.subs.borrow().iter().any(|(id, _)| *id == s);
        if !live || self.0.pending.borrow().contains(&s) {
            return false;
        }
        if self.0.writing.get() {
            self.0.pending.borrow_mut().push(s);
            true
        } else {
            self.0.remove(s)
        }
    }

    pub fn len(&self) -> usize {
        self.0.subs.borrow().len() - self.0.pending.borrow().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl<T: Clone + 'static> Bus<T> {
    pub fn subscribe_pipe(&self, budget: usize) -> PipeReader<T> {
        let (w, r) = pipe(budget);
        let bus: Weak<Inner<T>> = Rc::downgrade(&self.0);
        let me: Rc<Cell<Option<Subscriber>>> = Rc::new(Cell::new(None));
        let id = me.clone();
        let s = self.subscribe(move |v: &T| {
            if w.write(v.clone()).is_err()
                && let (Some(bus), Some(s)) = (bus.upgrade(), id.take())
            {
                Bus(bus).unsubscribe(s);
            }
        });
        me.set(Some(s));
        r
    }
}

impl<T> Default for Bus<T> {
    fn default() -> Bus<T> {
        Bus::new()
    }
}

impl<T> Clone for Bus<T> {
    fn clone(&self) -> Bus<T> {
        Bus(self.0.clone())
    }
}

impl<T> fmt::Debug for Bus<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Bus")
            .field("subscribers", &self.len())
            .field("writing", &self.0.writing.get())
            .finish()
    }
}
