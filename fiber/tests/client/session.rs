use crate::common::amqp::{
    Error, Peer,
    app::{Endpoint, Policy},
    wire::{Method, short},
};
use crate::common::client::TUNE;
use crate::common::wake::progress::{Phase, Progress};
use dope::core::driver::schedule::ready::wake::fanout;
use dope::manifold::timing;
use dope_amqp091::message::{ack, field::Table};
use dope_amqp091::{adapter, failure};
use dope_amqp091_fiber::channel::basic;
use dope_fiber::task::PollFn;
use dope_test::harness::peer::AcceptScript;
use std::task::Poll;
use std::time::Duration;

#[test]
fn replays_after_retry() {
    AcceptScript::with(
        |acceptor| {
            for cycle in 1..=3 {
                let mut stream = TUNE.accept(acceptor, 5)?;
                if cycle == 2 {
                    Method::receive(&mut stream, 1, 20, 10)?;
                    continue;
                }
                Peer::new(&mut stream).open_channel(1)?;
                Method::read(&mut stream)?.consume_ack::<ack::Auto>(1, "q", "t")?;
                Method::write(&mut stream, 1, 60, 21, b"\x01t")?;
                if cycle == 1 {
                    Method::receive(&mut stream, 1, 50, 30)?;
                } else {
                    Peer::new(&mut stream).close()?;
                }
            }
            Ok::<_, Error>(())
        },
        |broker| {
            Endpoint::guest(broker.addr()).expect("config").check::<timing::Throughput>(
                Policy::CLIENT,
                |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let first = conn.observe().ready().await.expect("first ready");
                        let chan = conn.channels().open_in(first, 1).await.expect("open channel");
                        let empty = Table::new();
                        let consumer = chan.basic().consume(basic::Consume {
                            queue: "q",
                            consumer_tag: "t",
                            no_local: false,
                            ack: ack::Auto,
                            exclusive: false,
                            arguments: &empty,
                        }).await.expect("basic_consume");
                        chan.queue().purge("q").await.err().expect("disconnect after consumer readiness");
                        conn.observe().retired(first.epoch()).await.expect("first transport retirement");
                        let ready = conn.observe().ready().await.expect("third transport recovery");
                        let generation = PollFn::new(|context| {
                            Poll::Ready(conn.observe().read(context.region_token()).ready_cycle())
                        }).await;
                        assert_eq!(generation, Some(3));
                        conn.control().close(ready, 200, "done").await.expect("close");
                        drop(consumer);
                    })).expect("fiber");
                },
            );
            broker.finish().expect("retry broker").expect("retry protocol");
        },
    )
    .expect("bind broker");
}

#[test]
fn rejects_stale_ready() {
    AcceptScript::with(
        |acceptor| {
            let mut first = acceptor.accept()?;
            Peer::new(&mut first).open(TUNE)?;
            Method::receive(&mut first, 1, 20, 10)?;
            drop(first);
            let mut current = TUNE.accept(acceptor, 5)?;
            let close = Method::receive(&mut current, 0, 10, 50)?;
            assert_eq!(short(close.payload(), 6)?.0, "current");
            Method::write(&mut current, 0, 10, 51, &[])
        },
        |broker| {
            Endpoint::guest(broker.addr()).expect("config").check::<timing::Throughput>(
                Policy::CLIENT,
                |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let stale = conn.observe().ready().await.expect("first ready");
                        assert!(conn.channels().open_in(stale, 1).await.is_err());
                        conn.observe().retired(stale.epoch()).await.expect("first retirement");
                        let current = conn.observe().ready().await.expect("recovered ready");
                        assert_ne!(stale.epoch(), current.epoch());
                        let rejected = conn.control().start(stale, 200, "stale").await;
                        assert!(matches!(rejected, Err(ref error) if matches!(error.error(), failure::Error::Closed)));
                        conn.control().close(current, 200, "current").await.expect("close recovered connection");
                    })).expect("fiber");
                },
            );
            broker.finish().expect("stale-ready broker").expect("stale-ready protocol");
        },
    )
    .expect("bind stale-ready broker");
}

#[test]
fn retire_reconnects() {
    AcceptScript::with(
        |acceptor| {
            let mut first = acceptor.accept()?;
            first.read_wait(Some(Duration::from_secs(5)))?;
            Peer::new(&mut first).open(TUNE)?;
            assert_eq!(first.read(&mut [0])?, 0);
            drop(first);
            let mut current = TUNE.accept(acceptor, 5)?;
            Peer::new(&mut current).open_channel(1)?;
            Method::receive(&mut current, 1, 50, 30)?;
            Method::write(&mut current, 1, 50, 31, &[0; 4])?;
            Peer::new(&mut current).close()
        },
        |broker| {
            Endpoint::guest(broker.addr()).expect("config").check::<timing::Throughput>(
                Policy::CLIENT,
                |rt| {
                    let conn = rt.connection();
                    let amqp = adapter::Adapter::new(rt.port());
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let first = conn.observe().ready().await.expect("first ready");
                        Progress {
                            channels: amqp.channels(),
                            connection: amqp.connection(),
                            target: first.epoch(),
                            wait: fanout::Registration::new(),
                            phase: Phase::Retire,
                        }.await.expect("requested retirement");
                        let failed = PollFn::new(|context| {
                            Poll::Ready(conn.observe().read(context.region_token()).is_failed())
                        }).await;
                        assert!(!failed, "requested retirement must not end the session");
                        conn.observe().retired(first.epoch()).await.expect("requested retirement observed");
                        let current = conn.observe().ready().await.expect("ready after requested retirement");
                        assert_ne!(first.epoch(), current.epoch());
                        let chan = conn.channels().open_in(current, 1).await.expect("channel after requested retirement");
                        chan.queue().purge("q").await.expect("session usable after requested retirement");
                        conn.control().close(current, 200, "done").await.expect("close recovered connection");
                    })).expect("fiber");
                },
            );
            broker.finish().expect("retirement broker").expect("retirement protocol");
        },
    )
    .expect("bind requested retirement broker");
}
