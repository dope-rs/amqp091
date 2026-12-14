use crate::common;

use std::cell::Cell;

use dope::manifold::timing;
use dope_amqp091::message::{ack, field::Table};
use dope_amqp091::{config, failure};
use dope_fiber::task::batch::{Join, Pool};
use dope_test::alloc::Tracker;
use dope_test::harness::peer::{AcceptScript, TcpScript};

use crate::common::Yield;
use crate::common::amqp::Peer;
use crate::common::amqp::app::{Endpoint, Policy};
use crate::common::amqp::wire::{Frame, Method};
use crate::common::basic::{self, delivery};
use crate::common::cancel::{Binding, TUNE};

#[test]
fn retains_collision() {
    TcpScript::with(
        |stream| {
            Peer::new(stream).open(TUNE).expect("handshake");
            Peer::new(stream).open_channel(1).expect("channel");
            for _ in 0..2 {
                Method::receive(stream, 1, 60, 20).expect("consume");
                Method::write(stream, 1, 60, 21, b"\x06shared").expect("consume reply");
            }
            Peer::new(stream).close().expect("connection close");
        },
        |broker| {
            Endpoint::guest(broker.addr()).expect("config")
                .check::<timing::Throughput>(basic::POLICY, |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        conn.observe().ready().await.expect("ready");
                        let (error, again) = {
                            let channel = conn.channels().open(1).await.expect("channel");
                            let args = Table::new();
                            let first = channel.basic()
                                .consume(delivery::consume("q", "", ack::Auto, &args))
                                .await.expect("fresh consumer");
                            assert_eq!(first.tag(), "shared");
                            let error = channel.basic()
                                .consume(delivery::consume("q", "", ack::Auto, &args))
                                .await.err().expect("duplicate tag");
                            let again = conn.observe().ready().await.err().expect("terminal connection");
                            (error, again)
                        };
                        let (failure::Runtime::Terminal(cause), failure::Runtime::Terminal(next))
                            = (&error, &again) else { panic!("shared terminal cause") };
                        assert!(cause.is_same(next));
                        assert_eq!(cause.generation(), 1);
                        let failure::Error::ConsumerCollision { tag, .. } = cause.error()
                            else { panic!("collision payload") };
                        assert_eq!(tag.as_ref(), "shared");
                        drop(again);
                        assert!(matches!(error.error(), failure::Error::ConsumerCollision { tag, .. }
                            if tag.as_ref() == "shared"));
                    })).expect("fiber");
                });
            broker.finish().expect("broker completion");
        },
    ).expect("broker");
}

#[test]
fn retains_names() {
    let name = "e".repeat(255);
    let expected = name.as_str();
    AcceptScript::with(
        move |acceptor| {
            for tag in [expected, "observed"] {
                let mut stream = TUNE.accept(acceptor, 10).expect("connection");
                Peer::new(&mut stream).open_channel(1).expect("channel");
                Method::receive(&mut stream, 1, 60, 20).expect("consume");
                delivery::reply(&mut stream, 1, 21, tag, &[]).expect("consume reply");
                if tag == expected {
                    Peer::new(&mut stream).purge(1, "replay").expect("replay trigger");
                } else {
                    Peer::new(&mut stream).close().expect("connection close");
                }
            }
        },
        |broker| {
            Endpoint::guest(broker.addr()).expect("config")
                .check::<timing::Throughput>(basic::POLICY, |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        conn.observe().ready().await.expect("ready");
                        let error = {
                            let channel = conn.channels().open(1).await.expect("channel");
                            let args = Table::new();
                            let mut consumer = channel.basic()
                                .consume(delivery::consume("q", "", ack::Auto, &args))
                                .await.expect("server-named consumer");
                            assert_eq!(consumer.tag(), expected);
                            channel.queue().purge("replay").await
                                .err().expect("disconnect after retaining the broker identity");
                            consumer.recv().await.err().expect("mismatched replay tag")
                        };
                        let failure::Runtime::Terminal(cause) = &error
                            else { panic!("retained terminal cause") };
                        assert_eq!(cause.generation(), 2);
                        let failure::Error::ConsumerTag { expected: retained, actual } = cause.error()
                            else { panic!("both original text owners") };
                        assert_eq!(retained.as_ref(), expected);
                        assert_eq!(actual.as_ref(), "observed");
                        assert!(retained.identity().is_some());
                        assert!(actual.identity().is_none());
                        let again = conn.observe().ready().await.err().expect("terminal connection");
                        let failure::Runtime::Terminal(next) = &again
                            else { panic!("same terminal cause") };
                        assert!(cause.is_same(next));
                        let ((), counts) = Tracker::measure(|| {
                            drop(error);
                            assert!(matches!(again.error(), failure::Error::ConsumerTag { expected: retained, actual }
                                if retained.as_ref() == expected && actual.as_ref() == "observed"));
                            drop(again);
                        });
                        assert_eq!(counts, [0; 4]);
                    })).expect("fiber");
                });
            broker.finish().expect("broker completion");
        },
    ).expect("broker");
}

#[test]
fn close_wakes_consumer() {
    const OLD: Binding<'static> = Binding(1, "old");
    TcpScript::with(
        |stream| {
            Peer::new(stream).open(TUNE).expect("handshake");
            for initial in [true, false] {
                Peer::new(stream).open_channel(1).expect("channel");
                if initial {
                    OLD.accept(stream).expect("consumer");
                }
                Method::receive(stream, 1, 20, 40).expect("channel close");
                Method::write(stream, 1, 20, 41, &[]).expect("channel close-ok");
            }
            Peer::new(stream).close().expect("connection close");
        },
        |broker| {
            let cap = config::Capacity::default().channels(1);
            Endpoint::capacity(broker.addr(), cap).expect("config")
                .check::<timing::Throughput>(Policy::CLIENT, |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let ready = conn.observe().ready().await.expect("ready");
                        let channel = conn.channels().open_auto().await.expect("channel");
                        let args = Table::new();
                        let mut consumer = channel.basic()
                            .consume(OLD.request(&args)).await.expect("consumer");
                        let registered = Cell::new(0_u8);
                        {
                            let channel = &channel;
                            let registered = &registered;
                            let waiters = [Some(&mut consumer), None].map(|consumer| dope_fiber::fiber!('_ => async move {
                                if let Some(consumer) = consumer {
                                    let result = common::wake::Wait::<_, 1>::new(consumer.recv(), registered).await;
                                    let error = result.err().expect("closed consumer");
                                    assert!(matches!(error.error(), failure::Error::Closed));
                                } else {
                                    while registered.get() == 0 {
                                        Yield::new().await;
                                    }
                                    channel.close(200, "done").await.expect("channel close");
                                }
                            }));
                            let mut pool = Pool::<2>::acquire().await.expect("waiter tasks");
                            Join::from_array(&mut pool, waiters).await.expect("close wake");
                        }
                        let next = conn.channels().open_auto().await.expect("released channel slot");
                        assert_eq!(next.id(), 1);
                        assert_eq!(consumer.tag(), "old");
                        next.close(200, "done").await.expect("reused channel close");
                        conn.control().close(ready, 200, "done").await.expect("connection close");
                    })).expect("fiber");
                });
            broker.finish().expect("broker completion");
        },
    ).expect("broker");
}

#[test]
fn keeps_other_consumer() {
    const FIRST: Binding<'static> = Binding(1, "first");
    const SECOND: Binding<'static> = Binding(2, "second");

    TcpScript::with(
        |stream| {
            Peer::new(stream).open(basic::TUNE).expect("handshake");
            for channel in [1, 2] {
                Peer::new(stream).open_channel(channel).expect("channel");
            }
            for binding in [FIRST, SECOND] {
                binding.accept(stream).expect("consumer route");
            }
            stream
                .write_all(&Frame::delivery(2, "second", 7, b'x').expect("delivery"))
                .expect("queued delivery");
            let first = Method::read(stream).expect("cancellation or barrier");
            let second = Method::read(stream).expect("cancellation or barrier");
            let (cancel, barrier) = if first.channel() == 1 {
                (first, second)
            } else {
                (second, first)
            };
            cancel
                .check_cancel(1, "first")
                .expect("original cancellation owner");
            FIRST.send(stream, 31, &[]).expect("cancel reply");
            barrier.check(2, 50, 30).expect("barrier route");
            Method::write(stream, 2, 50, 31, &[0; 4]).expect("barrier reply");
            let ack =
                Method::receive(stream, 2, 60, 80).expect("untouched delivery acknowledgement");
            assert_eq!(&ack.payload()[4..], &[0, 0, 0, 0, 0, 0, 0, 7, 0]);
            Peer::new(stream).close().expect("connection close");
        },
        |broker| {
            let cap = config::Capacity::default().channels(2);
            Endpoint::capacity(broker.addr(), cap)
                .expect("config")
                .check::<timing::Throughput>(Policy::CLIENT, |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let ready = conn.observe().ready().await.expect("ready");
                        let first_channel = conn.channels().open_in(ready, 1)
                            .await.expect("first channel");
                        let second_channel = conn.channels().open_in(ready, 2)
                            .await.expect("second channel");
                        let args = Table::new();
                        let first = first_channel.basic().consume(FIRST.request(&args))
                            .await.expect("first consumer");
                        let mut second = second_channel.basic().consume(SECOND.request(&args))
                            .await.expect("second consumer");
                        drop(first);
                        second_channel.queue().purge("q").await.expect("cancellation barrier");
                        let delivery = second.recv().await.expect("consumer receive")
                            .expect("untouched delivery");
                        assert_eq!(delivery.delivery_tag().get(), 7);
                        assert_eq!(delivery.body().as_slice(), Some(&b"x"[..]));
                        delivery.settle(ack::Disposition::Ack).await
                            .expect("matching delivery acknowledgement");
                        conn.control().close(ready, 200, "done").await.expect("connection close");
                    }))
                    .expect("fiber");
                });
            broker.finish().expect("broker completion");
        },
    )
    .expect("broker");
}
