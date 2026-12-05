use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::error::Error;
use std::fmt;
use std::future::Future;
use std::mem;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Waker};

use time_ns::{Span, Time};
use timing_wheel::{Config as WheelConfig, LevelBits, Precision, StartError};

use crate::time::TimeSource;
use crate::wake::{self, Inbox, Priority, TaskId, TaskWaker, Wake};

type BoxFuture = Pin<Box<dyn Future<Output = ()>>>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    pub wheel: WheelConfig,
    pub max_jobs_per_cycle: usize,
    pub capacity: usize,
}

impl Default for Config {
    fn default() -> Config {
        let precision = Precision::floor_pow2(Span::nanoseconds(1 << 17)).expect("positive span");
        let bits = LevelBits::new(&[14, 15, 9, 6]).expect("valid level bits");
        Config {
            wheel: WheelConfig::new(precision, bits),
            max_jobs_per_cycle: 500,
            capacity: 0,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Cycle {
    pub normal: usize,
    pub low: usize,
    pub alarms: usize,
    pub more: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stalled {
    pub now: Time,
    pub tasks: usize,
}

impl fmt::Display for Stalled {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "stalled at {} with {} pending tasks and no alarm",
            self.now, self.tasks
        )
    }
}

impl Error for Stalled {}

struct Slot {
    generation: u32,
    future: Option<BoxFuture>,
    task: Option<(Arc<TaskWaker>, Waker)>,
}

struct State {
    slots: Vec<Slot>,
    free: Vec<u32>,
    ready: [VecDeque<TaskId>; 2],
    yielders: Vec<Wake>,
    tasks: usize,
}

pub(crate) struct Shared {
    state: RefCell<State>,
    inbox: Arc<Inbox>,
}

impl Shared {
    pub(crate) fn push_ready(&self, id: TaskId, priority: Priority) {
        self.state.borrow_mut().ready[priority.index()].push_back(id);
    }

    fn spawn(self: &Rc<Shared>, priority: Priority, future: BoxFuture) {
        let mut st = self.state.borrow_mut();
        let index = if let Some(i) = st.free.pop() {
            i
        } else {
            let i = u32::try_from(st.slots.len()).expect("fewer than 2^32 tasks");
            st.slots.push(Slot {
                generation: 0,
                future: None,
                task: None,
            });
            i
        };
        let slot = &mut st.slots[index as usize];
        let id = TaskId {
            index,
            generation: slot.generation,
        };
        let task = Arc::new(TaskWaker {
            id,
            priority,
            queued: AtomicBool::new(true),
            inbox: self.inbox.clone(),
        });
        let waker = Waker::from(task.clone());
        slot.future = Some(future);
        slot.task = Some((task, waker));
        st.tasks += 1;
        st.ready[priority.index()].push_back(id);
    }

    fn free(&self, id: TaskId) -> Option<BoxFuture> {
        let mut st = self.state.borrow_mut();
        let slot = &mut st.slots[id.index as usize];
        slot.generation = slot.generation.wrapping_add(1);
        let future = slot.future.take();
        let task = slot.task.take();
        st.free.push(id.index);
        st.tasks -= 1;
        drop(st);
        drop(task);
        future
    }
}

struct PollGuard<'a> {
    shared: &'a Shared,
    id: TaskId,
    armed: bool,
}

impl Drop for PollGuard<'_> {
    fn drop(&mut self) {
        wake::leave();
        if self.armed {
            drop(self.shared.free(self.id));
        }
    }
}

struct CycleGuard<'a>(&'a Inbox);

impl CycleGuard<'_> {
    fn enter(inbox: &Inbox) -> CycleGuard<'_> {
        inbox.in_cycle.store(true, Ordering::Release);
        CycleGuard(inbox)
    }
}

impl Drop for CycleGuard<'_> {
    fn drop(&mut self) {
        self.0.in_cycle.store(false, Ordering::Release);
    }
}

pub struct Scheduler {
    shared: Rc<Shared>,
    time: TimeSource,
    max_jobs: usize,
    cycles: u64,
    drained: Vec<(TaskId, Priority)>,
}

impl Scheduler {
    pub fn new(config: &Config, start: Time) -> Result<Scheduler, StartError> {
        let time = TimeSource::new(&config.wheel, start)?;
        let shared = Rc::new(Shared {
            state: RefCell::new(State {
                slots: Vec::with_capacity(config.capacity),
                free: Vec::new(),
                ready: [VecDeque::new(), VecDeque::new()],
                yielders: Vec::new(),
                tasks: 0,
            }),
            inbox: Arc::new(Inbox::new()),
        });
        Ok(Scheduler {
            shared,
            time,
            max_jobs: config.max_jobs_per_cycle.max(1),
            cycles: 0,
            drained: Vec::new(),
        })
    }

    pub fn handle(&self) -> Handle {
        Handle {
            shared: self.shared.clone(),
            time: self.time.clone(),
        }
    }

    pub fn time_source(&self) -> TimeSource {
        self.time.clone()
    }

    pub fn now(&self) -> Time {
        self.time.now()
    }

    pub fn next_alarm(&self) -> Option<Time> {
        self.time.next_alarm()
    }

    pub fn num_tasks(&self) -> usize {
        self.shared.state.borrow().tasks
    }

    pub fn cycle_count(&self) -> u64 {
        self.cycles
    }

    pub fn is_idle(&self) -> bool {
        let st = self.shared.state.borrow();
        st.ready.iter().all(VecDeque::is_empty)
            && st.yielders.is_empty()
            && self.shared.inbox.is_empty()
    }

    pub fn set_wake_hook(&self, hook: impl Fn() + Send + Sync + 'static) {
        self.shared.inbox.set_hook(Arc::new(hook));
    }

    pub fn run_cycle(&mut self, now: Time) -> Cycle {
        self.cycles += 1;
        let inbox = self.shared.inbox.clone();
        let _cycle = CycleGuard::enter(&inbox);
        let yielders = mem::take(&mut self.shared.state.borrow_mut().yielders);
        for w in yielders {
            w.wake();
        }
        self.drain_inbox();
        let alarms = self.time.advance_to(now);
        let mut ran = [0; 2];
        loop {
            let next = {
                let mut st = self.shared.state.borrow_mut();
                (0..2)
                    .filter(|&p| ran[p] < self.max_jobs)
                    .find_map(|p| st.ready[p].pop_front().map(|id| (p, id)))
            };
            let Some((p, id)) = next else { break };
            if self.poll(id) {
                ran[p] += 1;
            }
            self.drain_inbox();
        }
        Cycle {
            normal: ran[0],
            low: ran[1],
            alarms,
            more: !self.is_idle(),
        }
    }

    pub fn advance_by_alarms(&mut self, to: Time) {
        self.run_until_idle(self.now());
        while let Some(t) = self.time.next_alarm().filter(|&t| t <= to) {
            self.run_until_idle(t);
        }
        self.run_until_idle(to);
    }

    pub fn block_on<T: 'static>(
        &mut self,
        future: impl Future<Output = T> + 'static,
    ) -> Result<T, Stalled> {
        let mut task = self.handle().spawn(future);
        loop {
            self.run_until_idle(self.now());
            if let Some(v) = task.take() {
                return Ok(v);
            }
            match self.time.next_alarm() {
                Some(t) => self.run_until_idle(t),
                None => {
                    return Err(Stalled {
                        now: self.now(),
                        tasks: self.num_tasks(),
                    });
                }
            }
        }
    }

    fn run_until_idle(&mut self, now: Time) {
        while self.run_cycle(now).more {}
    }

    fn drain_inbox(&mut self) {
        self.shared.inbox.drain_into(&mut self.drained);
        if self.drained.is_empty() {
            return;
        }
        let mut st = self.shared.state.borrow_mut();
        for (id, p) in self.drained.drain(..) {
            st.ready[p.index()].push_back(id);
        }
    }

    fn poll(&mut self, id: TaskId) -> bool {
        let (mut future, task, waker) = {
            let mut st = self.shared.state.borrow_mut();
            let slot = &mut st.slots[id.index as usize];
            if slot.generation != id.generation {
                return false;
            }
            let (Some(future), Some((task, waker))) = (slot.future.take(), slot.task.as_ref())
            else {
                return false;
            };
            (future, task.clone(), waker.clone())
        };
        task.queued.store(false, Ordering::Release);
        wake::enter(self.shared.clone(), task, waker.clone());
        let mut guard = PollGuard {
            shared: &self.shared,
            id,
            armed: true,
        };
        let done = future
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_ready();
        if done {
            drop(guard);
            drop(future);
        } else {
            guard.armed = false;
            drop(guard);
            self.shared.state.borrow_mut().slots[id.index as usize].future = Some(future);
        }
        true
    }
}

impl Drop for Scheduler {
    fn drop(&mut self) {
        let futures: Vec<BoxFuture> = {
            let mut st = self.shared.state.borrow_mut();
            st.ready.iter_mut().for_each(VecDeque::clear);
            st.tasks = 0;
            st.slots
                .iter_mut()
                .filter_map(|s| {
                    s.task = None;
                    s.future.take()
                })
                .collect()
        };
        drop(futures);
        let yielders = mem::take(&mut self.shared.state.borrow_mut().yielders);
        drop(yielders);
        self.time.clear();
    }
}

impl fmt::Debug for Scheduler {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Scheduler")
            .field("now", &self.now())
            .field("tasks", &self.num_tasks())
            .field("cycles", &self.cycles)
            .finish_non_exhaustive()
    }
}

#[derive(Clone)]
pub struct Handle {
    shared: Rc<Shared>,
    time: TimeSource,
}

impl Handle {
    pub fn spawn<T: 'static>(&self, future: impl Future<Output = T> + 'static) -> Task<T> {
        self.spawn_with(Priority::Normal, future)
    }

    pub fn spawn_with<T: 'static>(
        &self,
        priority: Priority,
        future: impl Future<Output = T> + 'static,
    ) -> Task<T> {
        let out = Rc::new(TaskOut {
            value: RefCell::new(None),
            waiter: RefCell::new(None),
            done: Cell::new(false),
        });
        let set = out.clone();
        self.shared.spawn(
            priority,
            Box::pin(async move {
                let v = future.await;
                *set.value.borrow_mut() = Some(v);
                set.done.set(true);
                let w = set.waiter.borrow_mut().take();
                if let Some(w) = w {
                    w.wake();
                }
            }),
        );
        Task { out }
    }

    pub fn time_source(&self) -> TimeSource {
        self.time.clone()
    }

    pub fn yield_now(&self) -> Yield {
        Yield {
            shared: self.shared.clone(),
            yielded: false,
        }
    }
}

impl fmt::Debug for Handle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Handle").finish_non_exhaustive()
    }
}

struct TaskOut<T> {
    value: RefCell<Option<T>>,
    waiter: RefCell<Option<Wake>>,
    done: Cell<bool>,
}

pub struct Task<T> {
    out: Rc<TaskOut<T>>,
}

impl<T> Task<T> {
    pub fn is_finished(&self) -> bool {
        self.out.done.get()
    }

    fn take(&mut self) -> Option<T> {
        self.out.value.borrow_mut().take()
    }
}

impl<T> Future for Task<T> {
    type Output = T;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
        if let Some(v) = self.out.value.borrow_mut().take() {
            return Poll::Ready(v);
        }
        assert!(
            !self.out.done.get(),
            "Task polled after it returned its value"
        );
        let mut waiter = self.out.waiter.borrow_mut();
        if !waiter.as_ref().is_some_and(|w| w.same(cx)) {
            *waiter = Some(Wake::from_cx(cx));
        }
        Poll::Pending
    }
}

impl<T> fmt::Debug for Task<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Task")
            .field("finished", &self.is_finished())
            .finish_non_exhaustive()
    }
}

pub struct Yield {
    shared: Rc<Shared>,
    yielded: bool,
}

impl Future for Yield {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.yielded {
            return Poll::Ready(());
        }
        self.yielded = true;
        self.shared
            .state
            .borrow_mut()
            .yielders
            .push(Wake::from_cx(cx));
        Poll::Pending
    }
}

impl fmt::Debug for Yield {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Yield")
            .field("yielded", &self.yielded)
            .finish_non_exhaustive()
    }
}
