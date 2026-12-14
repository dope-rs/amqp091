use dope::manifold::timing;
use dope_amqp091::message::field::view;
use dope_amqp091::{config, failure};
use dope_fiber::task::Task;
use dope_test::harness::peer::{self, TcpScript};
use dope_test::turn::TEST;
use o3::buffer::{hold, resident};

use crate::common::Probe as _;
use crate::common::amqp::app::{Endpoint, Policy};
use crate::common::amqp::wire::{Frame, Method};
use crate::common::amqp::{Error, Peer};
use crate::common::basic::{self, returned};
use crate::common::client::TUNE;

#[test]
fn rejects_content_limits() {
    let limits = config::Body::default();
    for (props, body) in [
        (false, limits.max_size(8)),
        (false, limits.buffer(8)),
        (true, limits.buffer(Frame::PROPERTY_BYTES - 1)),
    ] {
        TcpScript::with(
            move |stream| {
                Peer::new(stream).open(TUNE)?;
                Peer::new(stream).open_channel(1)?;
                Peer::new(stream).purge(1, "ready")?;
                Method::write(stream, 1, 50, 31, &[0; 4])?;
                Peer::new(stream).purge(1, "trigger")?;
                let frames = if props {
                    Frame::properties(1, b"abc", &[])?
                } else {
                    let mut frames = returned::method(1, "", "")?;
                    frames.extend(basic::content_header(1, 9)?);
                    frames
                };
                stream.write_all(&frames).map_err(Error::Io)
            },
            |broker| {
                let cap = config::Capacity::default().body(body);
                Endpoint::capacity(broker.addr(), cap).expect("config").check::<timing::Throughput>(
                    Policy::CLIENT,
                    |rt| {
                        let conn = rt.connection();
                        rt.block_on(dope_fiber::fiber!('_ => async move {
                            conn.observe().ready().await.expect("ready");
                            let channel = conn.channels().open(1).await.expect("open channel");
                            let mut returned = Box::pin(Task::new(channel.next_return()));
                            assert!(TEST.poll_once(returned.as_mut()).await.is_none());
                            channel.queue().purge("ready").await.expect("ready purge");
                            let mut trigger = Box::pin(Task::new(channel.queue().purge("trigger")));
                            assert!(TEST.poll_once(trigger.as_mut()).await.is_none());
                            let Err(failure::Runtime::Terminal(cause)) = returned.as_mut().await else {
                                panic!("missing terminal return failure");
                            };
                            drop(returned);
                            let Err(failure::Runtime::Terminal(other)) = trigger.as_mut().await else {
                                panic!("missing terminal purge failure");
                            };
                            assert!(cause.is_same(&other));
                            assert!(matches!(
                                (props, cause.error()),
                                (false, failure::Error::MessageTooLarge { size: 9, max: 8 })
                                    | (true, failure::Error::Capacity(
                                        failure::wire::Capacity::ContentProperty { attempted: 20, capacity: 19 }
                                    ))
                            ));
                        })).expect("fiber");
                    },
                );
                broker.finish().expect("broker").expect("oversized return");
            },
        )
        .expect("spawn body-capacity broker");
    }
}

#[test]
fn wakes_fitting_channels() {
    TcpScript::with(
        |stream| {
            Peer::new(stream).open(TUNE)?;
            for channel in 1..=3 {
                Peer::new(stream).open_channel(channel)?;
            }
            Peer::new(stream).purge(1, "ready")?;
            Method::write(stream, 1, 50, 31, &[0; 4])?;
            Peer::new(stream).purge(1, "trigger")?;
            for (channel, bytes) in [(1, 6), (2, 2), (3, 4)] {
                let body = &[0; 6][..bytes];
                stream.write_all(&returned::frames(channel, "", "", &[body], 0, &[])?)?;
            }
            Method::write(stream, 1, 50, 31, &[0; 4])?;
            Peer::new(stream).close()
        },
        |broker| {
            let cap = config::Capacity::default().body(config::Body::default().max_size(8).buffer(6));
            Endpoint::capacity(broker.addr(), cap).expect("config").check::<timing::Throughput>(
                Policy::CLIENT,
                |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let ready = conn.observe().ready().await.expect("ready");
                        let first = conn.channels().open(1).await.expect("first channel");
                        let second = conn.channels().open(2).await.expect("second channel");
                        let third = conn.channels().open(3).await.expect("third channel");
                        let mut left = Box::pin(Task::new(first.next_return()));
                        assert!(TEST.poll_once(left.as_mut()).await.is_none());
                        let mut middle = Box::pin(Task::new(second.next_return()));
                        assert!(TEST.poll_once(middle.as_mut()).await.is_none());
                        let mut right = Box::pin(Task::new(third.next_return()));
                        assert!(TEST.poll_once(right.as_mut()).await.is_none());
                        first.queue().purge("ready").await.expect("ready purge");
                        let mut trigger = Box::pin(Task::new(first.queue().purge("trigger")));
                        assert!(TEST.poll_once(trigger.as_mut()).await.is_none());
                        let full = left.as_mut().await.expect("first operation").expect("first return");
                        drop(left);
                        assert!(full.body() == [0; 6][..]);
                        full.release();
                        let two = middle.as_mut().await.expect("second operation").expect("second return");
                        drop(middle);
                        assert!(two.body() == [0; 2][..]);
                        let four = right.as_mut().await.expect("third operation").expect("third return");
                        drop(right);
                        assert!(four.body() == [0; 4][..]);
                        two.release();
                        four.release();
                        trigger.as_mut().await.expect("trigger purge");
                        drop(trigger);
                        conn.control().close(ready, 200, "OK").await.expect("close");
                    })).expect("fiber");
                },
            );
            broker.finish().expect("broker").expect("aggregate returns");
        },
    )
    .expect("spawn aggregate-body broker");
}

#[test]
fn wakes_property_waiter() {
    let parts = [&b"x"[..], &b"y"[..]];
    for (buffer, chunks) in [
        (Frame::PROPERTY_BYTES, &parts[..1]),
        (Frame::PROPERTY_BYTES * 2 + 1, &parts[..]),
    ] {
        TcpScript::with(
            move |stream| {
                Peer::new(stream).open(TUNE)?;
                for channel in [1, 2] {
                    Peer::new(stream).open_channel(channel)?;
                }
                Peer::new(stream).purge(1, "ready-properties")?;
                Method::write(stream, 1, 50, 31, &[0; 4])?;
                Peer::new(stream).purge(1, "trigger-properties")?;
                let mut frames = Frame::properties(1, b"abc", &[])?;
                frames.extend(Frame::properties(2, b"def", chunks)?);
                frames.extend(Method::try_encode(1, 50, 31, &[0; 4])?);
                stream.write_all(&frames)?;
                Peer::new(stream).close()
            },
            |broker| {
                let cap = config::Capacity::default().body(config::Body::new(2, buffer, 1));
                Endpoint::capacity(broker.addr(), cap).expect("config").check::<timing::Throughput>(
                    Policy::CLIENT,
                    |rt| {
                        let conn = rt.connection();
                        rt.block_on(dope_fiber::fiber!('_ => async move {
                            let ready = conn.observe().ready().await.expect("ready");
                            let first = conn.channels().open(1).await.expect("first channel");
                            let second = conn.channels().open(2).await.expect("second channel");
                            let mut left = Box::pin(Task::new(first.next_return()));
                            assert!(TEST.poll_once(left.as_mut()).await.is_none());
                            let mut right = Box::pin(Task::new(second.next_return()));
                            assert!(TEST.poll_once(right.as_mut()).await.is_none());
                            first.queue().purge("ready-properties").await.expect("ready purge");
                            let mut trigger = Box::pin(Task::new(first.queue().purge("trigger-properties")));
                            assert!(TEST.poll_once(trigger.as_mut()).await.is_none());
                            let held = left.as_mut().await.expect("first operation").expect("first return");
                            drop(left);
                            let properties = held.properties();
                            assert_eq!(properties.content_type(), Some("abc"));
                            let mut headers = properties.headers().expect("first headers").iter();
                            assert!(matches!(headers.next(), Some(("x", view::Value::String(b"abc")))));
                            assert!(headers.next().is_none());
                            assert!(TEST.poll_once(right.as_mut()).await.is_none());
                            assert!(TEST.poll_once(trigger.as_mut()).await.is_none());
                            held.release();
                            let next = right.as_mut().await.expect("second operation").expect("second return");
                            drop(right);
                            assert!(next.body().chunks().eq(chunks.iter().copied()));
                            let properties = next.properties();
                            assert_eq!(properties.content_type(), Some("def"));
                            let mut headers = properties.headers().expect("second headers").iter();
                            assert!(matches!(headers.next(), Some(("x", view::Value::String(b"def")))));
                            assert!(headers.next().is_none());
                            next.release();
                            trigger.as_mut().await.expect("trigger purge");
                            drop(trigger);
                            conn.control().close(ready, 200, "OK").await.expect("close");
                        })).expect("fiber");
                    },
                );
                broker.finish().expect("broker").expect("property returns");
            },
        )
        .expect("spawn property-capacity broker");
    }
}

#[test]
fn reuses_fragment_pool() {
    TcpScript::with(
        |stream| {
            Peer::new(stream).open(TUNE)?;
            Peer::new(stream).open_channel(1)?;
            Peer::new(stream).purge(1, "first-ready")?;
            Method::write(stream, 1, 50, 31, &[0; 4])?;
            stream.write_all(&returned::frames(1, "", "", &[b"a", b"b"], 0, &[])?)?;
            Peer::new(stream).purge(1, "barrier")?;
            let mut frames = returned::frames(1, "", "", &[b"c", b"d"], 0, &[])?;
            frames.extend(Method::try_encode(1, 50, 31, &[0; 4])?);
            stream.write_all(&frames)?;
            Peer::new(stream).purge(1, "done")?;
            Method::write(stream, 1, 50, 31, &[0; 4])
        },
        |broker| {
            let body = config::Body::default().buffer(4).fragments(1);
            Endpoint::capacity(broker.addr(), config::Capacity::default().body(body))
                .expect("config")
                .check::<timing::Throughput>(Policy::CLIENT, |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        conn.observe().ready().await.expect("ready");
                        let channel = conn.channels().open(1).await.expect("open channel");
                        let mut first = Box::pin(Task::new(channel.next_return()));
                        assert!(TEST.poll_once(first.as_mut()).await.is_none());
                        channel.queue().purge("first-ready").await.expect("first readiness barrier");
                        let held = first.as_mut().await.expect("first operation").expect("first return");
                        drop(first);
                        assert!(held.body() == b"ab"[..]);
                        assert!(held.body().chunks().eq([b"a", b"b"]));
                        assert_eq!(held.reply_text(), "NO_ROUTE");
                        assert_eq!(held.exchange(), "");
                        assert_eq!(held.routing_key(), "");
                        let mut second = Box::pin(Task::new(channel.next_return()));
                        assert!(TEST.poll_once(second.as_mut()).await.is_none());
                        let mut barrier = Box::pin(Task::new(channel.queue().purge("barrier")));
                        assert!(TEST.poll_once(barrier.as_mut()).await.is_none());
                        assert!(TEST.poll_once(second.as_mut()).await.is_none());
                        held.release();
                        let next = second.as_mut().await.expect("second operation").expect("second return");
                        drop(second);
                        barrier.as_mut().await.expect("fragment release barrier");
                        drop(barrier);
                        assert!(next.body() == b"cd"[..]);
                        assert!(next.body().chunks().eq([b"c", b"d"]));
                        assert_eq!(next.reply_text(), "NO_ROUTE");
                        channel.queue().purge("done").await.expect("completion barrier");
                    })).expect("fiber");
                });
            broker.finish().expect("broker").expect("fragment reuse");
        },
    )
    .expect("spawn body-fragment broker");
}

#[test]
fn rejects_stalled_content() {
    #[derive(Clone, Copy)]
    enum Demand {
        Fragments { size: usize, capacity: usize },
        Interleaved { capacity: usize },
        Resident { bytes: u32, spare: usize },
    }
    for (count, body, demand) in [
        (
            1,
            config::Body::new(2, 2, 0),
            Demand::Fragments {
                size: 2,
                capacity: 0,
            },
        ),
        (
            1,
            config::Body::default(),
            Demand::Fragments {
                size: 4098,
                capacity: 4096,
            },
        ),
        (
            2,
            config::Body::new(3, 6, 1),
            Demand::Interleaved { capacity: 1 },
        ),
        (
            1,
            config::Body::new(1500, 4096, 1),
            Demand::Resident {
                bytes: 4096,
                spare: 0,
            },
        ),
        (
            2,
            config::Body::new(1500, 4096, 1),
            Demand::Resident {
                bytes: 2000,
                spare: 96,
            },
        ),
    ] {
        TcpScript::with(
            move |stream| {
                Peer::new(stream).open(TUNE)?;
                let channels = [1, 2].into_iter().take(count);
                for channel in channels.clone() {
                    Peer::new(stream).open_channel(channel)?;
                }
                Method::receive(stream, 1, 50, 30)?;
                let mut frames = Vec::new();
                match demand {
                    Demand::Fragments { size, .. } => {
                        frames = returned::method(1, "", "")?;
                        let header = basic::content_header(1, size as u64)?;
                        let fragment = Frame::try_encode(3, 1, b"x")?;
                        frames.reserve(header.len() + size * fragment.len());
                        frames.extend(header);
                        for _ in 0..size {
                            frames.extend_from_slice(&fragment);
                        }
                    }
                    Demand::Interleaved { .. } => {
                        for channel in channels {
                            frames.extend(returned::method(channel, "", "")?);
                            frames.extend(basic::content_header(channel, 3)?);
                        }
                        for (channel, chunk) in [
                            (1, b"a"), (1, b"b"), (2, b"c"),
                            (2, b"d"), (1, b"e"), (2, b"f"),
                        ] {
                            frames.extend(Frame::try_encode(3, channel, chunk)?);
                        }
                    }
                    Demand::Resident { bytes, .. } => {
                        for channel in channels.clone() {
                            frames.extend(returned::method(channel, "", "")?);
                            frames.extend(Frame::table(channel, 1500, bytes)?);
                        }
                        for channel in channels {
                            frames.extend(Frame::try_encode(3, channel, &[b'b'; 1500])?);
                        }
                    }
                }
                stream.write_all(&frames)?;
                stream.read_wait(None)?;
                match stream.read(&mut [0]) {
                    Ok(0) => Ok(()),
                    Err(peer::Error::Syscall(error)) if error.is_reset() => Ok(()),
                    Err(error) => Err(Error::Io(error)),
                    Ok(n) => panic!("unexpected client bytes: {n}"),
                }
            },
            |broker| {
                let mut cap = config::Capacity::default().body(body);
                if matches!(demand, Demand::Resident { .. }) {
                    cap = cap.channels(count).channel(config::Channel::new(1, 0, 0, 0, 2));
                }
                Endpoint::capacity(broker.addr(), cap)
                    .expect("config")
                    .shutdown(broker.completion())
                    .check::<timing::Throughput>(Policy::CLIENT, |rt| {
                        let conn = rt.connection();
                        rt.shutdown(dope_fiber::fiber!('_ => async move {
                            conn.observe().ready().await.expect("ready");
                            let first = conn.channels().open(1).await.expect("first channel");
                            let second = if count == 2 {
                                Some(conn.channels().open(2).await.expect("second channel"))
                            } else {
                                None
                            };
                            let mut left = Box::pin(Task::new(first.next_return()));
                            assert!(TEST.poll_once(left.as_mut()).await.is_none());
                            let mut right = second.as_ref().map(|channel| Box::pin(Task::new(channel.next_return())));
                            if let Some(right) = right.as_mut() {
                                assert!(TEST.poll_once(right.as_mut()).await.is_none());
                            }
                            let mut trigger = Box::pin(Task::new(first.queue().purge("trigger")));
                            assert!(TEST.poll_once(trigger.as_mut()).await.is_none());
                            let Err(failure::Runtime::Terminal(cause)) = left.as_mut().await else {
                                panic!("missing terminal return failure");
                            };
                            drop(left);
                            match demand {
                                Demand::Resident { spare, .. } => {
                                    let failure::Error::Hold {
                                        target: failure::wire::Allocation::Content,
                                        error: hold::Error::Resident(resident::AllocError::Budget(error)),
                                    } = cause.error() else {
                                        panic!("unexpected resident cause: {:?}", cause.error());
                                    };
                                    let (need, free) = error.into_parts();
                                    assert_eq!((need.get(), free), (1500, spare));
                                }
                                Demand::Fragments { capacity: expected, .. }
                                | Demand::Interleaved { capacity: expected } => {
                                    assert!(matches!(
                                        cause.error(),
                                        failure::Error::Capacity(
                                            failure::wire::Capacity::BodyFragments { capacity }
                                        ) if capacity.get() == expected
                                    ));
                                }
                            }
                            if let Some(mut right) = right {
                                let Err(failure::Runtime::Terminal(other)) = right.as_mut().await else {
                                    panic!("missing second failure");
                                };
                                assert!(cause.is_same(&other));
                            }
                            let Err(failure::Runtime::Terminal(other)) = trigger.as_mut().await else {
                                panic!("missing terminal purge failure");
                            };
                            assert!(cause.is_same(&other));
                        }))
                        .expect("peer shutdown")
                        .expect("content failure must wake every waiter");
                    });
                broker.finish().expect("broker").expect("body rejection");
            },
        )
        .expect("spawn content broker");
    }
}
