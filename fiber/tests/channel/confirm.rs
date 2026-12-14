use crate::common::Probe as _;
use crate::common::amqp::Peer;
use crate::common::amqp::app::{Endpoint, Policy};
use crate::common::amqp::wire::{Frame, Method, short};
use crate::common::client::TUNE;
use dope::manifold::timing;
use dope_amqp091::config;
use dope_amqp091::failure::{Error, Runtime, wire};
use dope_amqp091::message::property::Properties;
use dope_amqp091::protocol::Confirmation::{Ack, Nack};
use dope_fiber::task::Task;
use dope_test::alloc::Tracker;
use dope_test::harness::peer::TcpScript;
use dope_test::turn::TEST;
use std::pin::Pin;

#[test]
fn closes_pending_confirms() {
    TcpScript::with(
        |stream| {
            Peer::new(stream).open(TUNE).expect("handshake");
            Peer::new(stream).open_channel(1).expect("channel");
            Peer::new(stream).confirm(1).expect("confirm");
            for key in ["stale", "parked"] {
                Peer::new(stream).publish(1, key, key.as_bytes()).expect("publish");
            }
            Method::write_parts(stream, 1, 60, 120, &[&2_u64.to_be_bytes(), &[2]]).expect("parked NACK");
            Method::receive(stream, 1, 50, 30).expect("settlement barrier");
            Method::write(stream, 1, 50, 31, &[0; 4]).expect("purge ok");
            for key in ["waiting", "cancelled"] {
                Peer::new(stream).publish(1, key, key.as_bytes()).expect("publish");
            }
            Method::receive(stream, 1, 20, 40).expect("channel close");
            Method::write_parts(stream, 1, 60, 80, &[&3_u64.to_be_bytes(), &[0]]).expect("late ACK");
            for (class, method) in [(65535, 1), (20, 65535), (10, 30), (60, 120), (60, 50)] {
                Method::write(stream, 1, class, method, &[]).expect("discarded method");
            }
            for (kind, payload) in [(2, &[][..]), (3, &b"late"[..])] {
                stream.write_all(&Frame::try_encode(kind, 1, payload).expect("frame")).expect("discarded content");
            }
            Method::write(stream, 1, 20, 41, &[]).expect("close ok");
            Peer::new(stream).open_channel(1).expect("reopen");
            Peer::new(stream).confirm(1).expect("confirm");
            Peer::new(stream).publish(1, "current", b"current").expect("publish");
            Method::write_parts(stream, 1, 60, 80, &[&1_u64.to_be_bytes(), &[0]]).expect("current ACK");
            Peer::new(stream).close().expect("connection close");
        },
        |broker| {
            let capacity = config::Capacity::default()
                .channels(1)
                .channel(config::Channel::default().confirms(4));
            Endpoint::capacity(broker.addr(), capacity)
                .expect("config")
                .check::<timing::Throughput>(Policy::CLIENT, |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let ready = conn.observe().ready().await.expect("ready");
                        let channel = conn.channels().open(1).await.expect("open");
                        let confirms = channel.confirm().select().await.expect("confirm");
                        let properties = Properties::default();
                        let mut stale = Task::new(confirms.publish(Endpoint::request("", "stale", &properties, b"stale")));
                        assert!(TEST.poll_once(Pin::new(&mut stale)).await.is_none());
                        let mut parked = Task::new(confirms.publish(Endpoint::request("", "parked", &properties, b"parked")));
                        assert!(TEST.poll_once(Pin::new(&mut parked)).await.is_none());
                        channel.queue().purge("barrier").await.expect("settlement barrier");
                        let mut waiting = Task::new(confirms.publish(Endpoint::request("", "waiting", &properties, b"waiting")));
                        assert!(TEST.poll_once(Pin::new(&mut waiting)).await.is_none());
                        let mut cancelled = Task::new(confirms.publish(Endpoint::request("", "cancelled", &properties, b"cancelled")));
                        assert!(TEST.poll_once(Pin::new(&mut cancelled)).await.is_none());
                        drop(cancelled);
                        channel.close(200, "done").await.expect("channel close");
                        assert!(matches!(Pin::new(&mut waiting).await, Err(Runtime::Local(Error::Closed))));
                        assert_eq!(Pin::new(&mut parked).await.expect("parked outcome"), Nack { requeue: true });

                        let channel = conn.channels().open(1).await.expect("reused slot");
                        let confirms = channel.confirm().select().await.expect("reused confirm");
                        let mut current = Task::new(confirms.publish(Endpoint::request("", "current", &properties, b"current")));
                        assert!(TEST.poll_once(Pin::new(&mut current)).await.is_none());
                        drop(stale);
                        assert_eq!(Pin::new(&mut current).await.expect("current outcome"), Ack);
                        conn.control().close(ready, 200, "done").await.expect("connection close");
                    })).expect("fiber");
                });
            broker.finish().expect("broker");
        },
    ).expect("channel-close confirm broker");
}

#[test]
fn preserves_tag_sequence() {
    for capacity in [0, 1] {
        TcpScript::with(
            move |stream| {
                Peer::new(stream).open(TUNE).expect("handshake");
                Peer::new(stream).open_channel(1).expect("channel");
                Peer::new(stream).confirm(1).expect("confirm");
                if capacity != 0 {
                    Peer::new(stream).publish(1, "first", b"one").expect("first");
                    Method::write_parts(stream, 1, 60, 80, &[&1_u64.to_be_bytes(), &[0]]).expect("first ACK");
                    let barrier = Method::receive(stream, 1, 50, 30).expect("purge");
                    assert_eq!(short(barrier.payload(), 6).expect("queue name").0, "barrier");
                    Method::write(stream, 1, 50, 31, &[0; 4]).expect("barrier purge ok");
                    Peer::new(stream).publish(1, "second", b"two").expect("second");
                    Method::write_parts(stream, 1, 60, 80, &[&2_u64.to_be_bytes(), &[0]]).expect("second ACK");
                }
                Peer::new(stream).close().expect("connection close");
            },
            move |broker| {
                Endpoint::confirms(broker.addr(), capacity)
                    .expect("config")
                    .check::<timing::Throughput>(Policy::CLIENT, |rt| {
                        let conn = rt.connection();
                        rt.block_on(dope_fiber::fiber!('_ => async move {
                            let ready = conn.observe().ready().await.expect("ready");
                            let channel = conn.channels().open(1).await.expect("open");
                            let confirms = channel.confirm().select().await.expect("confirm");
                            let properties = Properties::default();
                            let exchange = "x".repeat(256);
                            let (invalid, allocation) = Tracker::usage(|| {
                                confirms.publish(Endpoint::request(&exchange, "never-sent", &properties, b"invalid"))
                            });
                            assert_eq!(allocation, (0, 0));
                            assert!(matches!(invalid.await, Err(error) if matches!(error.error(),
                                Error::Encoding(wire::Encode::Length {
                                    kind: wire::Encoding::Exchange, actual: 256, max: 127,
                                }))));

                            let mut first = None;
                            let body = if capacity == 0 {
                                b"zero"
                            } else {
                                let (publish, allocation) = Tracker::usage(|| {
                                    confirms.publish(Endpoint::request("", "first", &properties, b"one"))
                                });
                                assert_eq!(allocation, (0, 0));
                                let task = first.insert(Task::new(publish));
                                assert!(TEST.poll_once(Pin::new(task)).await.is_none());
                                b"full"
                            };
                            let rejected = confirms.publish(Endpoint::request("", "never-sent", &properties, body)).await;
                            assert!(matches!(rejected, Err(error) if matches!(error.error(),
                                Error::Capacity(wire::Capacity::PublishConfirm { used, max })
                                    if *used == capacity && max.get() == capacity)));
                            if let Some(first) = first {
                                assert_eq!(Tracker::usage(|| drop(first)).1, (0, 0));
                                channel.queue().purge("barrier").await.expect("ACK dispatch barrier");
                                let second = confirms.publish(Endpoint::request("", "second", &properties, b"two"));
                                assert_eq!(second.await.expect("second confirm"), Ack);
                            }
                            conn.control().close(ready, 200, "done").await.expect("connection close");
                        })).expect("fiber");
                    });
                broker.finish().expect("broker");
            },
        )
        .expect("confirm sequence broker");
    }
}

#[test]
fn reclaims_bulk_capacity() {
    const BATCHES: [[(&str, &[u8]); 3]; 3] = [
        [
            ("ack-dropped", b"dropped"),
            ("ack-first", b"first"),
            ("ack-second", b"second"),
        ],
        [
            ("nack-first", b"first"),
            ("nack-second", b"second"),
            ("nack-third", b"third"),
        ],
        [
            ("reused-first", b"first"),
            ("reused-second", b"second"),
            ("reused-third", b"third"),
        ],
    ];
    TcpScript::with(
        |stream| {
            Peer::new(stream).open(TUNE).expect("handshake");
            Peer::new(stream).open_channel(1).expect("channel");
            Peer::new(stream).confirm(1).expect("confirm");
            for (batch, (method, flags)) in BATCHES.iter().zip([(80, 1), (120, 3), (80, 1)]) {
                for &(key, body) in batch {
                    Peer::new(stream).publish(1, key, body).expect("bulk publish");
                }
                Method::write_parts(stream, 1, 60, method, &[&0_u64.to_be_bytes(), &[flags]])
                    .expect("bulk settlement");
            }
            Peer::new(stream).close().expect("connection close");
        },
        |broker| {
            Endpoint::confirms(broker.addr(), 3)
                .expect("config")
                .check::<timing::Throughput>(Policy::CLIENT, |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let ready = conn.observe().ready().await.expect("ready");
                        let channel = conn.channels().open(1).await.expect("open");
                        let confirms = channel.confirm().select().await.expect("confirm");
                        let properties = Properties::default();
                        let outcomes = [Ack, Nack { requeue: true }, Ack];
                        let mut cancel_first = true;
                        for (batch, expected) in BATCHES.iter().zip(outcomes) {
                            let mut slots = [None, None, None];
                            for (slot, &(key, body)) in slots.iter_mut().zip(batch) {
                                let publish = confirms.publish(Endpoint::request("", key, &properties, body));
                                let task = slot.insert(Task::new(publish));
                                assert!(TEST.poll_once(Pin::new(task)).await.is_none());
                                if cancel_first {
                                    *slot = None;
                                    cancel_first = false;
                                }
                            }
                            for task in slots.iter_mut().flatten() {
                                assert_eq!(Pin::new(task).await.expect("bulk outcome"), expected);
                            }
                        }
                        conn.control().close(ready, 200, "done").await.expect("connection close");
                    })).expect("fiber");
                });
            broker.finish().expect("broker");
        },
    )
    .expect("bulk confirm broker");
}
