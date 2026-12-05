use std::cell::{Cell, RefCell};
use std::future::{Future, poll_fn};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, mpsc};
use std::task::{Context, Poll, Wake, Waker};

use async_kernel::{
    Bus, Closed, Config, Cycle, Elapsed, Ivar, Priority, ReadNow, Scheduler, Stalled, Tick, pipe,
};
use time_ns::{Span, Time};

type Log = Rc<RefCell<Vec<String>>>;

fn t(ns: i64) -> Time {
    Time::from_unix_ns(ns)
}

fn ms(n: i64) -> Time {
    t(n * 1_000_000)
}

fn sched() -> Scheduler {
    Scheduler::new(&Config::default(), t(0)).expect("start at epoch")
}

fn log() -> Log {
    Rc::new(RefCell::new(Vec::new()))
}

fn push(log: &Log, s: impl Into<String>) {
    log.borrow_mut().push(s.into());
}

fn lines(log: &Log) -> Vec<String> {
    log.borrow().clone()
}

#[test]
fn spawn_order_and_priority() {
    let mut s = sched();
    let hd = s.handle();
    let ev = log();
    for (p, name) in [
        (Priority::Low, "low"),
        (Priority::Normal, "n1"),
        (Priority::Normal, "n2"),
    ] {
        let ev = ev.clone();
        hd.spawn_with(p, async move { push(&ev, name) });
    }
    let c = s.run_cycle(t(0));
    assert_eq!(
        c,
        Cycle {
            normal: 2,
            low: 1,
            alarms: 0,
            more: false
        }
    );
    assert_eq!(lines(&ev), ["n1", "n2", "low"]);
    assert_eq!(s.num_tasks(), 0);
}

#[test]
fn budget_per_cycle() {
    let config = Config {
        max_jobs_per_cycle: 2,
        ..Config::default()
    };
    let mut s = Scheduler::new(&config, t(0)).expect("start");
    let hd = s.handle();
    for _ in 0..5 {
        hd.spawn(async {});
    }
    assert_eq!((s.run_cycle(t(0)).normal, s.run_cycle(t(0)).normal), (2, 2));
    let last = s.run_cycle(t(0));
    assert_eq!((last.normal, last.more), (1, false));
}

#[test]
fn wakes_before_alarms_in_a_cycle() {
    let mut s = sched();
    let hd = s.handle();
    let ts = s.time_source();
    let ev = log();
    let iv = Ivar::new();
    let (ev1, r) = (ev.clone(), iv.read());
    hd.spawn(async move {
        r.await;
        push(&ev1, "data");
    });
    let ev2 = ev.clone();
    hd.spawn(async move {
        ts.at(t(100)).await;
        push(&ev2, "timer");
    });
    s.run_cycle(t(0));
    iv.fill(()).expect("empty");
    s.run_cycle(t(100));
    assert_eq!(lines(&ev), ["data", "timer"]);
}

#[test]
fn equal_alarms_fire_in_registration_order() {
    let mut s = sched();
    let hd = s.handle();
    let ev = log();
    for name in ["z", "x", "y"] {
        let (ev, ts) = (ev.clone(), hd.time_source());
        hd.spawn(async move {
            ts.at(t(5_000)).await;
            push(&ev, name);
        });
    }
    s.advance_by_alarms(t(10_000));
    assert_eq!(lines(&ev), ["z", "x", "y"]);
}

#[test]
fn virtual_time_is_exact() {
    let mut s = sched();
    let ts = s.time_source();
    let got = s.block_on(async move {
        let mut seen = Vec::new();
        for at in [1_234_567, 1_234_568, 9_999_999_999] {
            ts.at(t(at)).await;
            seen.push(ts.now());
        }
        ts.after(Span::nanoseconds(3)).await;
        seen.push(ts.now());
        seen
    });
    assert_eq!(
        got,
        Ok(vec![
            t(1_234_567),
            t(1_234_568),
            t(9_999_999_999),
            t(10_000_000_002)
        ])
    );
}

#[test]
fn stalled_is_reported() {
    let mut s = sched();
    let iv = Ivar::<u8>::new();
    let r = iv.read();
    assert_eq!(
        s.block_on(r),
        Err(Stalled {
            now: t(0),
            tasks: 1
        })
    );
}

#[test]
fn advance_by_alarms_steps_through_each() {
    let mut s = sched();
    let hd = s.handle();
    let ev = log();
    for at in [30, 10, 20] {
        let (ev, ts) = (ev.clone(), hd.time_source());
        hd.spawn(async move {
            ts.at(ms(at)).await;
            push(&ev, format!("{at} {}", ts.now().unix_ns()));
        });
    }
    s.advance_by_alarms(ms(25));
    assert_eq!(lines(&ev), ["10 10000000", "20 20000000"]);
    assert_eq!(s.now(), ms(25));
    assert_eq!(s.next_alarm(), Some(ms(30)));
}

#[test]
fn timeout_ok_elapsed_and_cancel() {
    let mut s = sched();
    let hd = s.handle();
    let ts = s.time_source();
    let iv = Ivar::new();
    let (filler, ts2) = (iv.clone(), ts.clone());
    hd.spawn(async move {
        ts2.after(Span::seconds(1)).await;
        filler.fill(7).expect("empty");
    });
    let (r, ts3) = (iv.read(), ts.clone());
    let same_cycle = s.block_on(async move { ts3.with_timeout(Span::seconds(1), r).await });
    assert_eq!(same_cycle, Ok(Ok(7)));
    assert_eq!(s.next_alarm(), None);

    let never = Ivar::<u8>::new();
    let (r, ts4) = (never.read(), ts.clone());
    let late = s.block_on(async move { ts4.with_timeout(Span::seconds(2), r).await });
    assert_eq!(
        late,
        Ok(Err(Elapsed {
            at: t(3_000_000_000)
        }))
    );

    let (r, ts5) = (never.read(), ts.clone());
    let early = s.block_on(async move {
        let fut = ts5.with_timeout(Span::seconds(60), r);
        drop(fut);
        ts5.next_alarm()
    });
    assert_eq!(early, Ok(None));
}

#[test]
fn interval_skips_missed_ticks() {
    let mut s = sched();
    let ts = s.time_source();
    let ticks = Rc::new(RefCell::new(Vec::new()));
    let got = ticks.clone();
    s.handle().spawn(async move {
        let mut iv = ts.interval(t(0), Span::milliseconds(10));
        loop {
            let tick = iv.tick().await;
            got.borrow_mut().push(tick);
        }
    });
    s.run_cycle(t(0));
    s.run_cycle(ms(35));
    s.advance_by_alarms(ms(40));
    assert_eq!(
        *ticks.borrow(),
        [
            Tick {
                at: t(0),
                skipped: 0
            },
            Tick {
                at: ms(30),
                skipped: 2
            },
            Tick {
                at: ms(40),
                skipped: 0
            }
        ]
    );
}

#[test]
fn yield_runs_next_cycle() {
    let mut s = sched();
    let hd = s.handle();
    let ev = log();
    let (ev2, h2) = (ev.clone(), hd.clone());
    hd.spawn(async move {
        push(&ev2, "a");
        h2.yield_now().await;
        push(&ev2, "b");
    });
    assert!(s.run_cycle(t(0)).more);
    assert_eq!(lines(&ev), ["a"]);
    s.run_cycle(t(0));
    assert_eq!(lines(&ev), ["a", "b"]);
}

#[test]
fn pipe_pushback_at_budget_zero() {
    let mut s = sched();
    let hd = s.handle();
    let ev = log();
    let (w, mut r) = pipe::<u32>(0);
    let ev2 = ev.clone();
    hd.spawn(async move {
        w.send(1).await.expect("open");
        push(&ev2, "sent 1");
        w.send(2).await.expect("open");
        push(&ev2, "sent 2");
    });
    s.run_cycle(t(0));
    assert_eq!(lines(&ev), Vec::<String>::new());
    assert_eq!(r.read_now(), Ok(1));
    s.run_cycle(t(0));
    assert_eq!(lines(&ev), ["sent 1"]);
    let ev3 = ev.clone();
    let got = s.block_on(async move {
        let v = r.read().await;
        push(&ev3, "read");
        (v, r.read().await)
    });
    assert_eq!(got, Ok((Some(2), None)));
    assert_eq!(lines(&ev), ["sent 1", "read", "sent 2"]);
}

#[test]
fn pipe_close_both_ways() {
    let mut s = sched();
    let (w, mut r) = pipe::<u32>(4);
    assert_eq!(r.read_now(), Err(ReadNow::Empty));
    w.write(1).expect("open");
    w.write(2).expect("open");
    w.write(3).expect("open");
    let w2 = w.clone();
    drop(w);
    assert!(!w2.is_closed());
    drop(w2);
    let got = s.block_on(async move {
        let mut batch = Vec::new();
        let n = r.read_batch(2, &mut batch).await;
        (n, batch, r.read().await, r.read().await, r.read_now())
    });
    assert_eq!(
        got,
        Ok((2, vec![1, 2], Some(3), None, Err(ReadNow::Closed)))
    );

    let (w, r) = pipe::<u32>(0);
    drop(r);
    assert_eq!(w.write(9), Err(Closed(9)));
}

#[test]
fn pipe_writer_sees_the_reader_drop() {
    let mut sch = sched();
    let h = sch.handle();
    let ev = log();
    let (w, r) = pipe::<u32>(4);
    let seen = ev.clone();
    let watcher = h.spawn(async move {
        w.closed().await;
        push(&seen, "reader gone");
        w.write(1)
    });
    let dropper = ev.clone();
    drop(h.spawn(async move {
        push(&dropper, "dropping");
        drop(r);
    }));
    let got = sch.block_on(watcher);
    assert_eq!(got, Ok(Err(Closed(1))));
    assert_eq!(lines(&ev), ["dropping", "reader gone"]);

    let (w, _r) = pipe::<u32>(4);
    w.close();
    assert_eq!(sch.block_on(async move { w.closed().await }), Ok(()));
}

#[test]
fn bus_order_and_membership() {
    let bus = Bus::<u32>::new();
    let ev = log();
    let ids: Vec<_> = ["a", "b", "c"]
        .into_iter()
        .map(|n| {
            let ev = ev.clone();
            bus.subscribe(move |v| push(&ev, format!("{n}{v}")))
        })
        .collect();
    let (b2, ev2, late_id) = (bus.clone(), ev.clone(), ids[2]);
    let added = Rc::new(Cell::new(false));
    let added2 = added.clone();
    bus.subscribe(move |v| {
        if *v == 1 && !added2.get() {
            added2.set(true);
            assert!(b2.unsubscribe(late_id));
            let ev = ev2.clone();
            b2.subscribe(move |v| push(&ev, format!("new{v}")));
        }
    });
    bus.write(&1);
    bus.write(&2);
    assert_eq!(lines(&ev), ["a1", "b1", "c1", "a2", "b2", "new2"]);
    assert!(!bus.unsubscribe(ids[2]));
    assert_eq!(bus.len(), 4);
}

#[test]
#[should_panic(expected = "Bus::write called from a subscriber of the same bus")]
fn bus_reentrant_write_panics() {
    let bus = Bus::<u32>::new();
    let b2 = bus.clone();
    bus.subscribe(move |v| b2.write(&(v + 1)));
    bus.write(&1);
}

#[test]
fn bus_survives_a_panicking_subscriber() {
    let bus = Bus::<u32>::new();
    let seen = Rc::new(Cell::new(0));
    let s2 = seen.clone();
    bus.subscribe(move |v| assert!(*v != 1, "boom"));
    bus.subscribe(move |v| s2.set(*v));
    assert!(catch_unwind(AssertUnwindSafe(|| bus.write(&1))).is_err());
    bus.write(&2);
    assert_eq!(seen.get(), 2);
}

#[test]
fn bus_pipe_subscriber() {
    let mut s = sched();
    let bus = Bus::<u32>::new();
    let mut r = bus.subscribe_pipe(8);
    bus.write(&5);
    bus.write(&6);
    let got = s.block_on(async move { (r.read().await, r.read().await) });
    assert_eq!(got, Ok((Some(5), Some(6))));
    assert_eq!(bus.len(), 1);
    bus.write(&7);
    assert_eq!(bus.len(), 0);
}

struct Counted(Rc<Cell<u32>>);

impl Drop for Counted {
    fn drop(&mut self) {
        self.0.set(self.0.get() + 1);
    }
}

#[test]
fn every_value_dropped_once() {
    let drops = Rc::new(Cell::new(0));
    {
        let s = sched();
        let hd = s.handle();
        let iv = Ivar::new();
        assert!(iv.fill(Counted(drops.clone())).is_ok());
        assert!(iv.fill(Counted(drops.clone())).is_err());
        let (w, r) = pipe(0);
        assert!(w.write(Counted(drops.clone())).is_ok());
        drop(r);
        assert!(w.write(Counted(drops.clone())).is_err());
        for _ in 0..3 {
            let c = Counted(drops.clone());
            let ts = hd.time_source();
            hd.spawn(async move {
                ts.after(Span::seconds(5)).await;
                drop(c);
            });
        }
        drop(iv);
    }
    assert_eq!(drops.get(), 7);
}

#[test]
fn wake_from_another_thread() {
    let mut s = sched();
    let hooks = Arc::new(AtomicUsize::new(0));
    let counter = hooks.clone();
    s.set_wake_hook(move || {
        counter.fetch_add(1, Ordering::SeqCst);
    });
    let (tx, rx) = mpsc::channel::<Waker>();
    let (go_tx, go_rx) = mpsc::channel::<()>();
    let thread = std::thread::spawn(move || {
        let waker = rx.recv().expect("waker");
        go_rx.recv().expect("go");
        waker.wake();
    });
    let mut sent = false;
    let task = s.handle().spawn(poll_fn(move |cx| {
        if sent {
            return Poll::Ready(());
        }
        sent = true;
        tx.send(cx.waker().clone()).expect("send");
        Poll::Pending
    }));
    s.run_cycle(t(0));
    assert!(s.is_idle());
    go_tx.send(()).expect("go");
    thread.join().expect("join");
    assert_eq!(hooks.load(Ordering::SeqCst), 1);
    assert!(!s.is_idle());
    s.run_cycle(t(0));
    assert!(task.is_finished());
}

struct Flag {
    hit: AtomicBool,
    parent: Waker,
}

impl Wake for Flag {
    fn wake(self: Arc<Self>) {
        self.hit.store(true, Ordering::SeqCst);
        self.parent.wake_by_ref();
    }
}

struct Wrapped<F> {
    inner: Pin<Box<F>>,
    flag: Option<Arc<Flag>>,
}

impl<F: Future> Future for Wrapped<F> {
    type Output = (F::Output, bool);

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let flag = self
            .flag
            .get_or_insert_with(|| {
                Arc::new(Flag {
                    hit: AtomicBool::new(false),
                    parent: cx.waker().clone(),
                })
            })
            .clone();
        let waker = Waker::from(flag.clone());
        match self.inner.as_mut().poll(&mut Context::from_waker(&waker)) {
            Poll::Ready(v) => Poll::Ready((v, flag.hit.load(Ordering::SeqCst))),
            Poll::Pending => Poll::Pending,
        }
    }
}

#[test]
fn wrapping_waker_is_woken() {
    let mut s = sched();
    let hd = s.handle();
    let iv = Ivar::new();
    let filler = iv.clone();
    let ts = hd.time_source();
    hd.spawn(async move {
        ts.after(Span::milliseconds(1)).await;
        filler.fill(3).expect("empty");
    });
    let wrapped = Wrapped {
        inner: Box::pin(iv.read()),
        flag: None,
    };
    assert_eq!(s.block_on(wrapped), Ok((3, true)));
}

#[test]
fn task_panic_leaves_scheduler_usable() {
    let mut s = sched();
    let hd = s.handle();
    hd.spawn(async { panic!("task failed") });
    assert!(catch_unwind(AssertUnwindSafe(|| s.run_cycle(t(0)))).is_err());
    assert_eq!(s.num_tasks(), 0);
    assert_eq!(s.block_on(async { 4 }), Ok(4));
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

fn program(seed: u64) -> Vec<String> {
    let mut s = sched();
    let hd = s.handle();
    let ev = log();
    let bus = Bus::<u64>::new();
    let lb = ev.clone();
    bus.subscribe(move |v| push(&lb, format!("bus {v}")));
    let (w, mut r) = pipe::<(u64, u64)>(2);
    let (lr, ts) = (ev.clone(), hd.time_source());
    hd.spawn_with(Priority::Low, async move {
        while let Some((task, v)) = r.read().await {
            push(&lr, format!("{} read {task} {v}", ts.now().unix_ns()));
        }
    });
    let mut rng = Rng(seed);
    let gate = Ivar::new();
    for task in 0..20 {
        let (w, bus, ts, gate) = (w.clone(), bus.clone(), hd.time_source(), gate.clone());
        let steps: Vec<u64> = (0..10).map(|_| rng.next()).collect();
        hd.spawn(async move {
            for x in steps {
                match x % 4 {
                    0 => {
                        ts.after(Span::nanoseconds((x % 5_000_000).cast_signed()))
                            .await;
                    }
                    1 => w.send((task, x % 100)).await.expect("open"),
                    2 => bus.write(&(task * 1000 + x % 1000)),
                    _ => gate.read().await,
                }
            }
        });
    }
    let (gt, ts) = (gate.clone(), hd.time_source());
    hd.spawn(async move {
        ts.after(Span::milliseconds(3)).await;
        gt.fill(()).expect("empty");
    });
    drop(w);
    s.advance_by_alarms(ms(1_000));
    lines(&ev)
}

#[test]
fn deterministic_runs() {
    for seed in [1, 7, 99, 12345] {
        let a = program(seed);
        assert!(a.len() > 50, "program too small: {}", a.len());
        assert_eq!(a, program(seed));
    }
}

#[test]
fn waiters_build_an_outside_primitive() {
    use async_kernel::{WaitSlot, Waiters, Wake};
    use std::cell::RefCell;
    use std::future::poll_fn;
    use std::rc::Rc;
    use std::task::Poll;

    let flag = Rc::new(RefCell::new((false, Waiters::default())));
    let mut s = Scheduler::new(&Config::default(), Time::EPOCH).expect("start");
    let h = s.handle();
    let order = Rc::new(RefCell::new(Vec::new()));
    for i in 0..3 {
        let (flag, order) = (flag.clone(), order.clone());
        drop(h.spawn(async move {
            let mut slot = WaitSlot::default();
            poll_fn(|cx| {
                let mut f = flag.borrow_mut();
                if f.0 && !f.1.is_waiting(&slot) {
                    return Poll::Ready(());
                }
                let old = f.1.register(&mut slot, cx);
                drop(f);
                drop(old);
                Poll::Pending
            })
            .await;
            order.borrow_mut().push(i);
        }));
    }
    s.run_cycle(Time::EPOCH);
    assert!(order.borrow().is_empty());
    let mut woken: Vec<Wake> = Vec::new();
    {
        let mut f = flag.borrow_mut();
        f.0 = true;
        f.1.take_into(&mut woken);
        assert!(f.1.is_empty());
    }
    for w in woken.drain(..) {
        w.wake();
    }
    s.run_cycle(Time::EPOCH);
    assert_eq!(*order.borrow(), [0, 1, 2]);
}
