use std::{pin::Pin, time::Duration};

use dope::manifold::timing;
use dope_amqp091::message::property::Properties;
use dope_amqp091::{adapter, config, failure, protocol};
use dope_fiber::task::{Join, Task};
use dope_test::alloc::Tracker;
use dope_test::harness::peer::{AcceptScript, TcpScript};
use dope_test::turn::TEST;

use common::Probe as _;
use common::amqp::app::{Endpoint, Policy};
use common::amqp::wire::{Frame, Method};
use common::amqp::{Error, Peer};
use common::basic::delivery;
use common::publish::TUNE;

use crate::common;

#[test]
fn transactions() {
    use dope_amqp091::failure::wire::Fault;
    use dope_amqp091::protocol::Mode;

    use common::client;

    AcceptScript::with(
        |acceptor| -> Result<(), Error> {
            for replay in [false, true] {
                let mut stream = acceptor.accept()?;
                stream.read_wait(Some(Duration::from_secs(10)))?;
                Peer::new(&mut stream).open(client::TUNE)?;
                Peer::new(&mut stream).open_channel(1)?;
                Method::receive(&mut stream, 1, 90, 10)?;
                Method::write(&mut stream, 1, 90, 11, &[])?;
                if replay {
                    Peer::new(&mut stream).close()?;
                    continue;
                }
                Peer::new(&mut stream).publish(1, "first", b"a")?;
                Method::receive(&mut stream, 1, 90, 20)?;
                Method::write(&mut stream, 1, 20, 20, &[1])?;
                Peer::new(&mut stream).open_channel(2)?;
                Peer::new(&mut stream).confirm(2)?;
                Method::write(&mut stream, 1, 90, 21, &[])?;
                Method::receive(&mut stream, 1, 20, 21)?;
                Peer::new(&mut stream).publish(1, "second", b"b")?;
                Method::receive(&mut stream, 2, 20, 40)?;
                Method::write(&mut stream, 2, 20, 41, &[])?;
                Method::receive(&mut stream, 1, 90, 30)?;
                Method::write(&mut stream, 1, 90, 31, &[])?;
                Peer::new(&mut stream).publish(1, "lost", b"c")?;
            }
            Ok(())
        },
        |broker| {
            Endpoint::guest(broker.addr())
                .expect("config")
                .check::<timing::Throughput>(Policy::CLIENT, |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let first = conn.observe().ready().await.expect("ready");
                        let channel = conn.channels().open(1).await.expect("channel");
                        let (tx, confirm) =
                            Join::new(channel.transaction(), channel.confirm().select()).await;
                        let tx = tx.expect("tx.select");
                        assert!(matches!(confirm, Err(failure::Runtime::Local(
                            failure::Error::Protocol(Fault::Mode {
                                active: Mode::Transaction,
                                requested: Mode::Confirm,
                            })
                        ))));
                        let props = Properties::default();
                        tx.publish(Endpoint::request("", "first", &props, b"a"))
                            .await.expect("first publish");
                        let mut task = Task::new(Join::new(
                            tx.commit(),
                            tx.publish(Endpoint::request("", "second", &props, b"b")),
                        ));
                        let mut pending = Pin::new(&mut task);
                        assert!(TEST.poll_once(pending.as_mut()).await.is_none());
                        let other = conn.channels().open(2).await.expect("second channel");
                        other.confirm().select().await.expect("confirm.select");
                        assert!(matches!(other.transaction().await, Err(failure::Runtime::Local(
                            failure::Error::Protocol(Fault::Mode {
                                active: Mode::Confirm,
                                requested: Mode::Transaction,
                            })
                        ))));
                        let (commit, sent) = pending.await;
                        commit.expect("tx.commit");
                        sent.expect("publish after commit");
                        other.close(200, "done").await.expect("channel.close");
                        tx.rollback().await.expect("tx.rollback");
                        tx.publish(Endpoint::request("", "lost", &props, b"c"))
                            .await.expect("uncommitted publish");
                        conn.observe().retired(first.epoch()).await.expect("retired");
                        let ready = conn.observe().ready().await.expect("tx.select replay");
                        assert!(matches!(tx.commit().await,
                            Err(failure::Runtime::Local(failure::Error::Closed))));
                        conn.control().close(ready, 200, "done").await.expect("close");
                    }))
                    .expect("transaction fiber");
                });
            broker
                .finish()
                .expect("broker")
                .expect("transaction script");
        },
    )
    .expect("script");
}

#[test]
fn rejects_plain_publish() {
    TcpScript::with(
        |stream| -> Result<(), Error> {
            Peer::new(stream).open(TUNE)?;
            Peer::new(stream).open_channel(1)?;
            Peer::new(stream).confirm(1)?;
            Peer::new(stream).publish(1, "confirmed", b"b")?;
            Method::write_parts(stream, 1, 60, 80, &[&1u64.to_be_bytes(), &[0]])?;
            Peer::new(stream).close()
        },
        |broker| {
            Endpoint::publishing(broker.addr()).expect("endpoint configuration").check::<timing::Throughput>(
                Policy::PUBLISH,
                |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let ready = conn.observe().ready().await.expect("ready");
                        let channel = conn.channels().open(1).await.expect("channel");
                        let props = Properties::default();
                        let mut plain = Task::new(channel.basic().publish(
                            Endpoint::request("", "plain", &props, b"a"),
                        ));
                        let mut select = Box::pin(Task::new(channel.confirm().select()));
                        assert!(TEST.poll_once(select.as_mut()).await.is_none());
                        assert!(TEST.poll_once(Pin::new(&mut plain)).await.is_none());
                        let confirms = select.as_mut().await.expect("confirm.select");
                        drop(select);
                        let error = Pin::new(&mut plain).await.err().expect("plain publish after confirm selection");
                        assert!(matches!(error, failure::Runtime::Local(failure::Error::Protocol(
                            failure::wire::Fault::ConfirmPublishRequired
                        ))));
                        let outcome = confirms.publish(
                            Endpoint::request("", "confirmed", &props, b"b"),
                        ).await.expect("confirmed publish");
                        assert_eq!(outcome, protocol::Confirmation::Ack);
                        conn.control().close(ready, 200, "done").await.expect("close");
                    }))
                    .expect("fiber");
                },
            );
            broker.finish().expect("broker completion").expect("plain publish");
        },
    )
    .expect("broker");
}

#[test]
fn keeps_ack_prefix() {
    use dope_amqp091::message::{ack, field::Table};

    for short in [true, false] {
        TcpScript::with(
            move |stream| -> Result<(), Error> {
                Peer::new(stream).open(TUNE)?;
                Peer::new(stream).open_channel(1)?;
                delivery::accept::<ack::Manual>(stream, 1, "q", "receipt")?;
                stream.write_all(&Frame::delivery(1, "receipt", 1, b'x')?)?;
                Peer::new(stream).confirm(1)?;
                Peer::new(stream).publish(1, "first", b"first")?;
                Method::receive(stream, 1, 50, 30)?;
                let mut args = [0; 9];
                args[8] = 1;
                let ack = Method::try_encode(1, 60, 80, &args)?;
                let split = if short { 2 } else { ack.len() - 1 };
                let mut prefix = Method::try_encode(1, 50, 31, &[0; 4])?;
                prefix.extend_from_slice(&ack[..split]);
                stream.write_all(&prefix)?;
                if !short {
                    Peer::new(stream).publish(1, "second", b"second")?;
                }
                let receipt = Method::receive(stream, 1, 60, 80)?;
                assert_eq!(&receipt.payload()[4..], &[0, 0, 0, 0, 0, 0, 0, 1, 0]);
                stream.write_all(&ack[split..])?;
                if short {
                    Peer::new(stream).publish(1, "second", b"second")?;
                }
                Method::write_parts(stream, 1, 60, 120, &[&2u64.to_be_bytes(), &[0]])?;
                Peer::new(stream).close()
            },
            |broker| {
                Endpoint::confirms(broker.addr(), 2).expect("config").check::<timing::Throughput>(
                    Policy::PUBLISH,
                    |rt| {
                        let conn = rt.connection();
                        rt.block_on(dope_fiber::fiber!('_ => async move {
                            let ready = conn.observe().ready().await.expect("ready");
                            let channel = conn.channels().open(1).await.expect("channel");
                            let arguments = Table::new();
                            let mut consumer = channel.basic().consume(
                                delivery::consume("q", "receipt", ack::Manual, &arguments),
                            ).await.expect("receipt consumer");
                            let receipt = consumer.recv().await.expect("consumer active")
                                .expect("receipt delivery");
                            let confirms = channel.confirm().select().await.expect("confirm.select");
                            let props = Properties::default();
                            let mut first = Task::new(confirms.publish(
                                Endpoint::request("", "first", &props, b"first"),
                            ));
                            assert!(TEST.poll_once(Pin::new(&mut first)).await.is_none());
                            channel.queue().purge("barrier").await.expect("barrier reply");
                            let mut second = Task::new(confirms.publish(
                                Endpoint::request("", "second", &props, b"second"),
                            ));
                            assert!(TEST.poll_once(Pin::new(&mut second)).await.is_none());
                            receipt.settle(ack::Disposition::Ack).await.expect("receipt ACK");
                            let first = Pin::new(&mut first).await.expect("first confirmation");
                            let second = Pin::new(&mut second).await.expect("second confirmation");
                            conn.control().close(ready, 200, "done").await.expect("close");
                            assert_eq!(first, protocol::Confirmation::Ack);
                            assert_eq!(second, protocol::Confirmation::Nack { requeue: false });
                        }))
                        .expect("fiber");
                    },
                );
                broker.finish().expect("broker completion").expect("ACK prefix");
            },
        )
        .expect("broker");
    }
}

#[test]
fn awaits_complete_publish() {
    TcpScript::with(
        |stream| -> Result<(), Error> {
            Peer::new(stream).open(TUNE)?;
            Peer::new(stream).open_channel(1)?;
            Peer::new(stream).confirm(1)?;
            Method::receive(stream, 1, 60, 40)?;
            Method::write_parts(stream, 1, 60, 80, &[&0u64.to_be_bytes(), &[1]])?;
            Method::write(stream, 0, 10, 60, b"\x05ready")?;
            Frame::read(stream)?.check(2, 1)?;
            let body = Frame::read(stream)?;
            body.check(3, 1)?;
            assert_eq!(body.payload(), b"x");
            Method::write_parts(stream, 1, 60, 120, &[&1u64.to_be_bytes(), &[0]])?;
            Peer::new(stream).close()
        },
        |broker| {
            let cap = config::Capacity::default().egress(config::Egress::new(1, 4096));
            Endpoint::capacity(broker.addr(), cap).expect("config").check::<timing::Throughput>(
                Policy::PUBLISH,
                |rt| {
                    let conn = rt.connection();
                    let observe = adapter::Adapter::new(rt.port()).connection().observe();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let ready = conn.observe().ready().await.expect("ready");
                        let channel = conn.channels().open(1).await.expect("channel");
                        let confirms = channel.confirm().select().await.expect("confirm.select");
                        let props = Properties::default();
                        let mut publish = Task::new(confirms.publish(
                            Endpoint::request("", "incomplete", &props, b"x"),
                        ));
                        assert!(TEST.poll_once(Pin::new(&mut publish)).await.is_none());
                        common::wake::Blocked(observe).await;
                        let outcome = Pin::new(&mut publish).await.expect("publication confirmation");
                        conn.control().close(ready, 200, "done").await.expect("close");
                        assert_eq!(outcome, protocol::Confirmation::Nack { requeue: false });
                    }))
                    .expect("fiber");
                },
            );
            broker.finish().expect("broker").expect("incomplete publish");
        },
    )
    .expect("scripted broker");
}

#[test]
fn keeps_first_settlement() {
    TcpScript::with(
        |stream| -> Result<(), Error> {
            Peer::new(stream).open(TUNE)?;
            Peer::new(stream).open_channel(1)?;
            Peer::new(stream).confirm(1)?;
            Peer::new(stream).publish(1, "first", b"first")?;
            for method in [80, 120] {
                Method::write_parts(stream, 1, 60, method, &[&1u64.to_be_bytes(), &[0]])?;
            }
            Method::receive(stream, 1, 50, 30)?;
            Method::write(stream, 1, 50, 31, &[0; 4])?;
            Peer::new(stream).publish(1, "second", b"second")?;
            Method::write_parts(stream, 1, 60, 80, &[&2u64.to_be_bytes(), &[0]])?;
            Peer::new(stream).close()
        },
        |broker| {
            Endpoint::publishing(broker.addr())
                .expect("endpoint configuration")
                .check::<timing::Throughput>(Policy::PUBLISH, |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let ready = conn.observe().ready().await.expect("ready");
                        let channel = conn.channels().open(1).await.expect("channel open");
                        let confirms = channel.confirm().select().await.expect("confirm.select");
                        let props = Properties::default();
                        let mut first = Task::new(confirms.publish(
                            Endpoint::request("", "first", &props, b"first"),
                        ));
                        assert!(TEST.poll_once(Pin::new(&mut first)).await.is_none());
                        channel.queue().purge("barrier").await.expect("settlement barrier");
                        let outcome = Pin::new(&mut first).await.expect("first confirmation");
                        assert_eq!(outcome, protocol::Confirmation::Ack);
                        let second = confirms.publish(
                            Endpoint::request("", "second", &props, b"second"),
                        ).await.expect("reused confirm slot");
                        assert_eq!(second, protocol::Confirmation::Ack);
                        conn.control().close(ready, 200, "done").await.expect("close");
                    }))
                    .expect("AMQP fiber must complete");
                });
            broker.finish().expect("broker").expect("duplicate confirm");
        },
    )
    .expect("duplicate-confirm broker");
}

#[test]
fn stale_drop_keeps_current() {
    for poll_old in [false, true] {
        AcceptScript::with(
            |acceptor| -> Result<(), Error> {
                let mut first = TUNE.accept(acceptor, 10)?;
                Peer::new(&mut first).open_channel(1)?;
                Peer::new(&mut first).confirm(1)?;
                Peer::new(&mut first).publish(1, "stale", b"old")?;
                drop(first);
                let mut second = TUNE.accept(acceptor, 10)?;
                Peer::new(&mut second).open_channel(1)?;
                Peer::new(&mut second).confirm(1)?;
                Peer::new(&mut second).publish(1, "current", b"new")?;
                Method::receive(&mut second, 1, 50, 30)?;
                Method::write(&mut second, 1, 50, 31, &[0; 4])?;
                Method::receive(&mut second, 1, 50, 30)?;
                Method::write_parts(&mut second, 1, 60, 80, &[&1u64.to_be_bytes(), &[0]])?;
                Method::write(&mut second, 1, 50, 31, &[0; 4])?;
                assert_eq!(second.read(&mut [0])?, 0);
                Ok(())
            },
            |broker| {
                Endpoint::confirms(broker.addr(), 1).expect("config").check::<timing::Throughput>(
                    Policy::PUBLISH,
                    |rt| {
                        let conn = rt.connection();
                        rt.block_on(dope_fiber::fiber!('_ => async move {
                            let target = conn.observe().ready().await.expect("first ready");
                            let channel = conn.channels().open_in(target, 1).await.expect("channel open").into_auto();
                            let confirms = channel.confirm().select().await.expect("confirm.select");
                            let props = Properties::default();
                            let mut stale = Task::new(confirms.publish(
                                Endpoint::request("", "stale", &props, b"old"),
                            ));
                            assert!(TEST.poll_once(Pin::new(&mut stale)).await.is_none());
                            conn.observe().retired(target.epoch()).await.expect("retired");
                            let ready = conn.observe().ready().await.expect("replayed topology");
                            assert_ne!(ready.epoch(), target.epoch());
                            let mut current = Task::new(confirms.publish(
                                Endpoint::request("", "current", &props, b"new"),
                            ));
                            assert!(TEST.poll_once(Pin::new(&mut current)).await.is_none());
                            channel.queue().purge("current").await.expect("current publication sent");
                            if poll_old {
                                assert!(matches!(
                                    TEST.poll_once(Pin::new(&mut stale)).await,
                                    Some(Err(failure::Runtime::Local(failure::Error::Closed)))
                                ));
                            }
                            let measure = Tracker::begin();
                            drop(stale);
                            let alloc = measure.finish();
                            assert_eq!((alloc.allocations, alloc.allocated_bytes), (0, 0));
                            channel.queue().purge("dropped").await.expect("stale confirm dropped");
                            let outcome = Pin::new(&mut current).await.expect("current confirm");
                            assert_eq!(outcome, protocol::Confirmation::Ack);
                        })).expect("AMQP fiber must complete");
                    },
                );
                broker.finish().expect("broker").expect("confirm reconnect");
            },
        ).expect("confirm reconnect broker");
    }
}

#[test]
fn rejects_single_tag() {
    for tag in [0u64, 2] {
        TcpScript::with(
            move |stream| -> Result<(), Error> {
                Peer::new(stream).open(TUNE)?;
                Peer::new(stream).open_channel(1)?;
                Peer::new(stream).confirm(1)?;
                Peer::new(stream).publish(1, "first", b"first")?;
                Method::write_parts(stream, 1, 60, 80, &[&tag.to_be_bytes(), &[0]])?;
                while stream.read(&mut [0; 256])? != 0 {}
                Ok(())
            },
            |broker| {
                Endpoint::publishing(broker.addr()).expect("endpoint configuration").check::<timing::Throughput>(
                    Policy::PUBLISH,
                    |rt| {
                        let conn = rt.connection();
                        rt.block_on(dope_fiber::fiber!('_ => async move {
                            conn.observe().ready().await.expect("ready");
                            let channel = conn.channels().open(1).await.expect("channel open");
                            let confirms = channel.confirm().select().await.expect("confirm.select");
                            let props = Properties::default();
                            let error = confirms.publish(
                                Endpoint::request("", "first", &props, b"first"),
                            ).await.err().expect("invalid single confirmation must not settle");
                            assert!(matches!(
                                error.error(),
                                failure::Error::Protocol(failure::wire::Fault::ConfirmTag {
                                    tag: actual,
                                    published: 1,
                                    multiple: false,
                                }) if *actual == tag
                            ));
                        }))
                        .expect("AMQP fiber must complete");
                    },
                );
                broker.finish().expect("broker").expect("invalid single confirm");
            },
        )
        .expect("invalid single confirm broker");
    }
}
