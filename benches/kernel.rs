use std::future::{Future, poll_fn};
use std::hint::black_box;
use std::pin::Pin;
use std::task::Poll;
use std::time::Instant;

use async_kernel::{Bus, Config, Scheduler, pipe};
use time_ns::{Span, Time};

fn report(name: &str, calls: u64, start: Instant) {
    let tenths = start.elapsed().as_nanos() * 10 / u128::from(calls);
    println!("{name:<34} {:>5}.{} ns/op", tenths / 10, tenths % 10);
}

fn sched() -> Scheduler {
    let config = Config {
        capacity: 1 << 20,
        ..Config::default()
    };
    Scheduler::new(&config, Time::EPOCH).expect("start at epoch")
}

fn tokio_rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("runtime")
}

const TASKS: u64 = 1_000_000;
const MSGS: u64 = 1_000_000;
const OPS: u64 = 10_000_000;

fn spawn_run() {
    let mut s = sched();
    let h = s.handle();
    let start = Instant::now();
    for i in 0..TASKS {
        h.spawn(async move {
            black_box(i);
        });
    }
    s.block_on(async {}).expect("runs");
    report("spawn + run", TASKS, start);

    let rt = tokio_rt();
    let local = tokio::task::LocalSet::new();
    let start = Instant::now();
    local.block_on(&rt, async {
        for i in 0..TASKS {
            tokio::task::spawn_local(async move {
                black_box(i);
            });
        }
        tokio::task::yield_now().await;
    });
    rt.block_on(local);
    report("tokio: spawn_local + run", TASKS, start);
}

fn ping_pong() {
    let mut s = sched();
    let h = s.handle();
    let (to_b, mut b_in) = pipe::<u64>(1);
    let (to_a, mut a_in) = pipe::<u64>(1);
    h.spawn(async move {
        while let Some(v) = b_in.read().await {
            to_a.write(v + 1).expect("open");
        }
    });
    let start = Instant::now();
    let got = s
        .block_on(async move {
            let mut v = 0;
            for _ in 0..MSGS {
                to_b.write(v).expect("open");
                v = a_in.read().await.expect("open");
            }
            v
        })
        .expect("runs");
    report("ping-pong round trip (pipe)", MSGS, start);
    black_box(got);

    let rt = tokio_rt();
    let local = tokio::task::LocalSet::new();
    let start = Instant::now();
    let got = local.block_on(&rt, async {
        let (to_b, mut b_in) = tokio::sync::mpsc::unbounded_channel::<u64>();
        let (to_a, mut a_in) = tokio::sync::mpsc::unbounded_channel::<u64>();
        tokio::task::spawn_local(async move {
            while let Some(v) = b_in.recv().await {
                to_a.send(v + 1).expect("open");
            }
        });
        let mut v = 0;
        for _ in 0..MSGS {
            to_b.send(v).expect("open");
            v = a_in.recv().await.expect("open");
        }
        v
    });
    report("tokio: ping-pong (mpsc)", MSGS, start);
    black_box(got);
}

fn sleep_cancel() {
    let mut s = sched();
    let ts = s.time_source();
    let start = Instant::now();
    s.block_on(async move {
        for i in 0..MSGS {
            let mut sleep = ts.after(Span::milliseconds(1 + (i % 1000).cast_signed()));
            poll_fn(|cx| {
                assert!(Pin::new(&mut sleep).poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
        }
    })
    .expect("runs");
    report("sleep register + cancel", MSGS, start);

    let rt = tokio_rt();
    let start = Instant::now();
    rt.block_on(async {
        for i in 0..MSGS {
            let mut sleep = Box::pin(tokio::time::sleep(std::time::Duration::from_millis(
                1 + i % 1000,
            )));
            poll_fn(|cx| {
                assert!(sleep.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
        }
    });
    report("tokio: sleep register + cancel", MSGS, start);
}

fn pipe_bus() {
    let (w, mut r) = pipe::<u64>(0);
    let start = Instant::now();
    for i in 0..OPS {
        w.write(i).expect("open");
        black_box(r.read_now().expect("value"));
    }
    report("pipe write + read_now", OPS, start);

    let mut s = sched();
    let h = s.handle();
    let (w, mut r) = pipe::<u64>(1024);
    h.spawn(async move {
        for i in 0..OPS {
            w.send(i).await.expect("open");
        }
    });
    let start = Instant::now();
    let sum = s
        .block_on(async move {
            let (mut sum, mut batch) = (0u64, Vec::with_capacity(1024));
            while r.read_batch(1024, &mut batch).await > 0 {
                sum = sum.wrapping_add(batch.drain(..).sum());
            }
            sum
        })
        .expect("runs");
    report("pipe across tasks, batch 1024", OPS, start);
    black_box(sum);

    for n in [1u64, 8] {
        let bus = Bus::<u64>::new();
        let total = std::rc::Rc::new(std::cell::Cell::new(0u64));
        for _ in 0..n {
            let total = total.clone();
            bus.subscribe(move |v| total.set(total.get().wrapping_add(*v)));
        }
        let start = Instant::now();
        for i in 0..OPS {
            bus.write(&i);
        }
        report(
            if n == 1 {
                "Bus write, 1 subscriber"
            } else {
                "Bus write, 8 subscribers"
            },
            OPS,
            start,
        );
        black_box(total.get());
    }
}

fn main() {
    spawn_run();
    ping_pong();
    sleep_cancel();
    pipe_bus();
}
