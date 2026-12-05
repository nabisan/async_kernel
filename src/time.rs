use std::cell::RefCell;
use std::error::Error;
use std::fmt;
use std::future::Future;
use std::mem;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use time_ns::{Span, Time};
use timing_wheel::{Alarm, Config as WheelConfig, StartError, TimingWheel};

use crate::wake::Wake;

struct TimeShared {
    wheel: RefCell<TimingWheel<Wake>>,
    fired: RefCell<Vec<Wake>>,
}

#[derive(Clone)]
pub struct TimeSource(Rc<TimeShared>);

impl TimeSource {
    pub fn new(config: &WheelConfig, start: Time) -> Result<TimeSource, StartError> {
        Ok(TimeSource(Rc::new(TimeShared {
            wheel: RefCell::new(TimingWheel::new(config, start)?),
            fired: RefCell::new(Vec::new()),
        })))
    }

    pub fn now(&self) -> Time {
        self.0.wheel.borrow().now()
    }

    pub fn next_alarm(&self) -> Option<Time> {
        self.0.wheel.borrow().min_alarm_time()
    }

    pub fn at(&self, at: Time) -> Sleep {
        Sleep {
            time: self.clone(),
            at,
            alarm: None,
        }
    }

    pub fn after(&self, span: Span) -> Sleep {
        self.at(self.now().checked_add(span).unwrap_or(Time::MAX))
    }

    pub fn interval(&self, start: Time, every: Span) -> Interval {
        assert!(every > Span::ZERO, "interval span must be positive");
        Interval {
            time: self.clone(),
            next: start,
            every,
            sleep: None,
        }
    }

    pub fn with_timeout<F: Future>(&self, span: Span, future: F) -> Timeout<F> {
        Timeout {
            inner: Box::pin(future),
            sleep: self.after(span),
        }
    }

    pub fn advance_to(&self, to: Time) -> usize {
        let mut fired = mem::take(&mut *self.0.fired.borrow_mut());
        {
            let mut wheel = self.0.wheel.borrow_mut();
            wheel.advance(to, |_, w| fired.push(w));
            wheel.fire_past(|_, w| fired.push(w));
        }
        let n = fired.len();
        for w in fired.drain(..) {
            w.wake();
        }
        *self.0.fired.borrow_mut() = fired;
        n
    }

    pub(crate) fn clear(&self) {
        self.0.wheel.borrow_mut().clear();
    }
}

impl fmt::Debug for TimeSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let wheel = self.0.wheel.borrow();
        f.debug_struct("TimeSource")
            .field("now", &wheel.now())
            .field("alarms", &wheel.len())
            .finish()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Elapsed {
    pub at: Time,
}

impl fmt::Display for Elapsed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "deadline {} passed", self.at)
    }
}

impl Error for Elapsed {}

pub struct Sleep {
    time: TimeSource,
    at: Time,
    alarm: Option<Alarm>,
}

impl Sleep {
    pub fn deadline(&self) -> Time {
        self.at
    }
}

impl Future for Sleep {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = &mut *self;
        let shared = this.time.0.clone();
        let mut wheel = shared.wheel.borrow_mut();
        if wheel.now() >= this.at {
            let old = this.alarm.take().and_then(|a| wheel.remove(a));
            drop(wheel);
            drop(old);
            return Poll::Ready(());
        }
        let old = match this.alarm.map(|a| wheel.get_mut(a)) {
            Some(Some(w)) if w.same(cx) => None,
            Some(Some(w)) => Some(mem::replace(w, Wake::from_cx(cx))),
            Some(None) | None => {
                this.alarm = wheel.add(this.at, Wake::from_cx(cx)).ok();
                None
            }
        };
        drop(wheel);
        drop(old);
        Poll::Pending
    }
}

impl Drop for Sleep {
    fn drop(&mut self) {
        if let Some(a) = self.alarm.take() {
            let old = self.time.0.wheel.borrow_mut().remove(a);
            drop(old);
        }
    }
}

impl fmt::Debug for Sleep {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sleep")
            .field("at", &self.at)
            .field("registered", &self.alarm.is_some())
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Tick {
    pub at: Time,
    pub skipped: u64,
}

pub struct Interval {
    time: TimeSource,
    next: Time,
    every: Span,
    sleep: Option<Sleep>,
}

impl Interval {
    pub fn tick(&mut self) -> NextTick<'_> {
        NextTick(self)
    }

    pub fn poll_tick(&mut self, cx: &mut Context<'_>) -> Poll<Tick> {
        let now = self.time.now();
        if now >= self.next {
            let behind = (now - self.next).ns() / self.every.ns();
            let at = Time::from_unix_ns(self.next.unix_ns() + behind * self.every.ns());
            self.next = at.checked_add(self.every).unwrap_or(Time::MAX);
            self.sleep = None;
            return Poll::Ready(Tick {
                at,
                skipped: behind.cast_unsigned(),
            });
        }
        let (time, next) = (&self.time, self.next);
        let sleep = self.sleep.get_or_insert_with(|| time.at(next));
        match Pin::new(sleep).poll(cx) {
            Poll::Ready(()) => self.poll_tick(cx),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl fmt::Debug for Interval {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Interval")
            .field("next", &self.next)
            .field("every", &self.every)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
pub struct NextTick<'a>(&'a mut Interval);

impl Future for NextTick<'_> {
    type Output = Tick;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Tick> {
        self.0.poll_tick(cx)
    }
}

pub struct Timeout<F: Future> {
    inner: Pin<Box<F>>,
    sleep: Sleep,
}

impl<F: Future> Future for Timeout<F> {
    type Output = Result<F::Output, Elapsed>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if let Poll::Ready(v) = self.inner.as_mut().poll(cx) {
            return Poll::Ready(Ok(v));
        }
        let at = self.sleep.deadline();
        match Pin::new(&mut self.sleep).poll(cx) {
            Poll::Ready(()) => Poll::Ready(Err(Elapsed { at })),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<F: Future> fmt::Debug for Timeout<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Timeout")
            .field("sleep", &self.sleep)
            .finish_non_exhaustive()
    }
}
