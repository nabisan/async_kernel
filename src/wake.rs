use std::cell::RefCell;
use std::mem;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Wake as StdWake, Waker};

use crate::scheduler::Shared;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Priority {
    Normal,
    Low,
}

impl Priority {
    pub(crate) fn index(self) -> usize {
        match self {
            Priority::Normal => 0,
            Priority::Low => 1,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct TaskId {
    pub(crate) index: u32,
    pub(crate) generation: u32,
}

pub(crate) type Hook = Arc<dyn Fn() + Send + Sync>;

pub(crate) struct Inbox {
    state: Mutex<InboxState>,
    pending: AtomicBool,
    pub(crate) in_cycle: AtomicBool,
}

struct InboxState {
    ids: Vec<(TaskId, Priority)>,
    hook: Option<Hook>,
}

impl Inbox {
    pub(crate) fn new() -> Inbox {
        Inbox {
            state: Mutex::new(InboxState {
                ids: Vec::new(),
                hook: None,
            }),
            pending: AtomicBool::new(false),
            in_cycle: AtomicBool::new(false),
        }
    }

    fn push(&self, id: TaskId, priority: Priority) {
        let hook = {
            let mut s = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            let first = s.ids.is_empty();
            s.ids.push((id, priority));
            self.pending.store(true, Ordering::Release);
            if first && !self.in_cycle.load(Ordering::Acquire) {
                s.hook.clone()
            } else {
                None
            }
        };
        if let Some(hook) = hook {
            hook();
        }
    }

    pub(crate) fn drain_into(&self, out: &mut Vec<(TaskId, Priority)>) {
        if !self.pending.load(Ordering::Acquire) {
            return;
        }
        let mut s = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        self.pending.store(false, Ordering::Release);
        mem::swap(&mut s.ids, out);
    }

    pub(crate) fn is_empty(&self) -> bool {
        !self.pending.load(Ordering::Acquire)
    }

    pub(crate) fn set_hook(&self, hook: Hook) {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .hook = Some(hook);
    }
}

pub(crate) struct TaskWaker {
    pub(crate) id: TaskId,
    pub(crate) priority: Priority,
    pub(crate) queued: AtomicBool,
    pub(crate) inbox: Arc<Inbox>,
}

impl StdWake for TaskWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if !self.queued.swap(true, Ordering::AcqRel) {
            self.inbox.push(self.id, self.priority);
        }
    }
}

struct Current {
    shared: Rc<Shared>,
    task: Arc<TaskWaker>,
    waker: Waker,
}

thread_local! {
    static CURRENT: RefCell<Option<Current>> = const { RefCell::new(None) };
}

pub(crate) fn enter(shared: Rc<Shared>, task: Arc<TaskWaker>, waker: Waker) {
    CURRENT.with_borrow_mut(|c| {
        *c = Some(Current {
            shared,
            task,
            waker,
        });
    });
}

pub(crate) fn leave() {
    let old = CURRENT.with_borrow_mut(Option::take);
    drop(old);
}

pub(crate) enum Wake {
    Local(Rc<Shared>, Arc<TaskWaker>),
    Foreign(Waker),
}

impl Wake {
    pub(crate) fn from_cx(cx: &Context<'_>) -> Wake {
        CURRENT.with_borrow(|c| match c {
            Some(c) if cx.waker().will_wake(&c.waker) => {
                Wake::Local(c.shared.clone(), c.task.clone())
            }
            _ => Wake::Foreign(cx.waker().clone()),
        })
    }

    pub(crate) fn same(&self, cx: &Context<'_>) -> bool {
        match self {
            Wake::Local(_, task) => CURRENT.with_borrow(|c| {
                c.as_ref()
                    .is_some_and(|c| Arc::ptr_eq(&c.task, task) && cx.waker().will_wake(&c.waker))
            }),
            Wake::Foreign(w) => w.will_wake(cx.waker()),
        }
    }

    pub(crate) fn wake(self) {
        match self {
            Wake::Local(shared, task) => {
                if !task.queued.swap(true, Ordering::AcqRel) {
                    shared.push_ready(task.id, task.priority);
                }
            }
            Wake::Foreign(w) => w.wake(),
        }
    }
}

#[derive(Default)]
pub(crate) struct Waiters {
    epoch: u64,
    list: Vec<Option<Wake>>,
}

#[derive(Default, Debug)]
pub(crate) struct WaitSlot(Option<(u64, usize)>);

impl Waiters {
    pub(crate) fn register(&mut self, slot: &mut WaitSlot, cx: &Context<'_>) {
        if let Some((epoch, i)) = slot.0
            && epoch == self.epoch
        {
            match &self.list[i] {
                Some(w) if w.same(cx) => {}
                _ => self.list[i] = Some(Wake::from_cx(cx)),
            }
            return;
        }
        slot.0 = Some((self.epoch, self.list.len()));
        self.list.push(Some(Wake::from_cx(cx)));
    }

    pub(crate) fn cancel(&mut self, slot: &mut WaitSlot) -> Option<Wake> {
        let old = match slot.0.take() {
            Some((epoch, i)) if epoch == self.epoch => self.list[i].take(),
            _ => None,
        };
        while self.list.last().is_some_and(Option::is_none) {
            self.list.pop();
        }
        old
    }

    pub(crate) fn take(&mut self) -> Woken {
        self.epoch += 1;
        Woken(mem::take(&mut self.list))
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.list.iter().all(Option::is_none)
    }
}

#[must_use]
pub(crate) struct Woken(Vec<Option<Wake>>);

impl Woken {
    pub(crate) fn wake(self) {
        for w in self.0.into_iter().flatten() {
            w.wake();
        }
    }
}
