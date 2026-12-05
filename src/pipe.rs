use std::cell::RefCell;
use std::collections::VecDeque;
use std::error::Error;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use crate::wake::{WaitSlot, Waiters};

struct State<T> {
    queue: VecDeque<T>,
    budget: usize,
    writers: usize,
    closed: bool,
    read_closed: bool,
    reader: Waiters,
    pushback: Waiters,
}

impl<T> State<T> {
    fn below_budget(&self) -> bool {
        self.queue.len() <= self.budget || self.closed || self.read_closed
    }
}

pub fn pipe<T>(budget: usize) -> (PipeWriter<T>, PipeReader<T>) {
    let state = Rc::new(RefCell::new(State {
        queue: VecDeque::new(),
        budget,
        writers: 1,
        closed: false,
        read_closed: false,
        reader: Waiters::default(),
        pushback: Waiters::default(),
    }));
    (PipeWriter(state.clone()), PipeReader(state))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Closed<T>(pub T);

impl<T> fmt::Display for Closed<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("pipe closed")
    }
}

impl<T: fmt::Debug> Error for Closed<T> {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadNow {
    Empty,
    Closed,
}

pub struct PipeWriter<T>(Rc<RefCell<State<T>>>);

impl<T> PipeWriter<T> {
    pub fn write(&self, value: T) -> Result<(), Closed<T>> {
        let woken = {
            let mut st = self.0.borrow_mut();
            if st.closed || st.read_closed {
                return Err(Closed(value));
            }
            st.queue.push_back(value);
            st.reader.take()
        };
        woken.wake();
        Ok(())
    }

    pub fn pushback(&self) -> Pushback<'_, T> {
        Pushback {
            state: &self.0,
            slot: WaitSlot::default(),
        }
    }

    pub async fn send(&self, value: T) -> Result<(), Closed<T>> {
        self.write(value)?;
        self.pushback().await;
        Ok(())
    }

    pub fn len(&self) -> usize {
        self.0.borrow().queue.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.borrow().queue.is_empty()
    }

    pub fn is_closed(&self) -> bool {
        let st = self.0.borrow();
        st.closed || st.read_closed
    }

    pub fn close(&self) {
        close(&self.0);
    }

    pub fn closed(&self) -> WhenClosed<'_, T> {
        WhenClosed {
            state: &self.0,
            slot: WaitSlot::default(),
        }
    }
}

fn close<T>(state: &RefCell<State<T>>) {
    let (reader, pushback) = {
        let mut st = state.borrow_mut();
        if st.closed {
            return;
        }
        st.closed = true;
        (st.reader.take(), st.pushback.take())
    };
    reader.wake();
    pushback.wake();
}

impl<T> Clone for PipeWriter<T> {
    fn clone(&self) -> PipeWriter<T> {
        self.0.borrow_mut().writers += 1;
        PipeWriter(self.0.clone())
    }
}

impl<T> Drop for PipeWriter<T> {
    fn drop(&mut self) {
        let last = {
            let mut st = self.0.borrow_mut();
            st.writers -= 1;
            st.writers == 0
        };
        if last {
            close(&self.0);
        }
    }
}

impl<T> fmt::Debug for PipeWriter<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PipeWriter")
            .field("len", &self.len())
            .field("closed", &self.is_closed())
            .finish()
    }
}

pub struct PipeReader<T>(Rc<RefCell<State<T>>>);

impl<T> PipeReader<T> {
    pub fn read(&mut self) -> PipeRead<'_, T> {
        PipeRead {
            state: &self.0,
            slot: WaitSlot::default(),
        }
    }

    pub fn read_batch<'a>(&'a mut self, max: usize, out: &'a mut Vec<T>) -> PipeReadBatch<'a, T> {
        PipeReadBatch {
            state: &self.0,
            max: max.max(1),
            out,
            slot: WaitSlot::default(),
        }
    }

    pub fn read_now(&mut self) -> Result<T, ReadNow> {
        let (value, woken) = {
            let mut st = self.0.borrow_mut();
            let Some(v) = st.queue.pop_front() else {
                return Err(if st.closed {
                    ReadNow::Closed
                } else {
                    ReadNow::Empty
                });
            };
            let woken = st.below_budget().then(|| st.pushback.take());
            (v, woken)
        };
        if let Some(w) = woken {
            w.wake();
        }
        Ok(value)
    }

    pub fn len(&self) -> usize {
        self.0.borrow().queue.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.borrow().queue.is_empty()
    }
}

fn poll_take<T, R>(
    state: &RefCell<State<T>>,
    cx: &Context<'_>,
    slot: &mut WaitSlot,
    take: impl FnOnce(&mut VecDeque<T>) -> R,
) -> Poll<Option<R>> {
    let (value, woken) = {
        let mut st = state.borrow_mut();
        if st.queue.is_empty() {
            if st.closed {
                return Poll::Ready(None);
            }
            let old = st.reader.register(slot, cx);
            drop(st);
            drop(old);
            return Poll::Pending;
        }
        let value = take(&mut st.queue);
        let woken = (st.below_budget() && !st.pushback.is_empty()).then(|| st.pushback.take());
        (value, woken)
    };
    if let Some(w) = woken {
        w.wake();
    }
    Poll::Ready(Some(value))
}

fn cancel<T>(state: &RefCell<State<T>>, slot: &mut WaitSlot, pushback: bool) {
    let old = {
        let mut st = state.borrow_mut();
        if pushback {
            st.pushback.cancel(slot)
        } else {
            st.reader.cancel(slot)
        }
    };
    drop(old);
}

pub struct Pushback<'a, T> {
    state: &'a RefCell<State<T>>,
    slot: WaitSlot,
}

impl<T> Future for Pushback<'_, T> {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = &mut *self;
        let mut st = this.state.borrow_mut();
        if st.below_budget() {
            return Poll::Ready(());
        }
        let old = st.pushback.register(&mut this.slot, cx);
        drop(st);
        drop(old);
        Poll::Pending
    }
}

impl<T> Drop for Pushback<'_, T> {
    fn drop(&mut self) {
        cancel(self.state, &mut self.slot, true);
    }
}

impl<T> fmt::Debug for Pushback<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Pushback").finish_non_exhaustive()
    }
}

pub struct WhenClosed<'a, T> {
    state: &'a RefCell<State<T>>,
    slot: WaitSlot,
}

impl<T> Future for WhenClosed<'_, T> {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = &mut *self;
        let mut st = this.state.borrow_mut();
        if st.closed || st.read_closed {
            return Poll::Ready(());
        }
        let old = st.pushback.register(&mut this.slot, cx);
        drop(st);
        drop(old);
        Poll::Pending
    }
}

impl<T> Drop for WhenClosed<'_, T> {
    fn drop(&mut self) {
        cancel(self.state, &mut self.slot, true);
    }
}

impl<T> fmt::Debug for WhenClosed<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WhenClosed").finish_non_exhaustive()
    }
}

pub struct PipeRead<'a, T> {
    state: &'a RefCell<State<T>>,
    slot: WaitSlot,
}

impl<T> Future for PipeRead<'_, T> {
    type Output = Option<T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        let this = &mut *self;
        poll_take(this.state, cx, &mut this.slot, |q| {
            q.pop_front().expect("queue is not empty")
        })
    }
}

impl<T> Drop for PipeRead<'_, T> {
    fn drop(&mut self) {
        cancel(self.state, &mut self.slot, false);
    }
}

impl<T> fmt::Debug for PipeRead<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PipeRead").finish_non_exhaustive()
    }
}

pub struct PipeReadBatch<'a, T> {
    state: &'a RefCell<State<T>>,
    max: usize,
    out: &'a mut Vec<T>,
    slot: WaitSlot,
}

impl<T> Future for PipeReadBatch<'_, T> {
    type Output = usize;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<usize> {
        let this = &mut *self;
        let (max, out) = (this.max, &mut *this.out);
        poll_take(this.state, cx, &mut this.slot, |q| {
            let n = q.len().min(max);
            out.extend(q.drain(..n));
            n
        })
        .map(|n| n.unwrap_or(0))
    }
}

impl<T> Drop for PipeReadBatch<'_, T> {
    fn drop(&mut self) {
        cancel(self.state, &mut self.slot, false);
    }
}

impl<T> fmt::Debug for PipeReadBatch<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PipeReadBatch")
            .field("max", &self.max)
            .finish_non_exhaustive()
    }
}

impl<T> Drop for PipeReader<T> {
    fn drop(&mut self) {
        let (items, woken) = {
            let mut st = self.0.borrow_mut();
            st.read_closed = true;
            (std::mem::take(&mut st.queue), st.pushback.take())
        };
        drop(items);
        woken.wake();
    }
}

impl<T> fmt::Debug for PipeReader<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PipeReader")
            .field("len", &self.len())
            .finish()
    }
}
