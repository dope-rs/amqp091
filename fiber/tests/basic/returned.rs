use crate::common;

use std::cell::Cell;

use dope::manifold::timing;
use dope_amqp091::message::property::Properties;
use dope_amqp091::{adapter, config};
use dope_fiber::task::{Task, batch::Join, batch::Pool};
use dope_test::harness::peer::TcpScript;
use dope_test::turn::TEST;

use crate::common::amqp::Peer;
use crate::common::amqp::app::{Endpoint, Policy};
use crate::common::amqp::wire::{Frame, Method};
use crate::common::basic::{self, returned};
use crate::common::client::TUNE;
use crate::common::{Probe as _, Yield};

#[test]
fn interleaves_by_channel() {
    const FIRST_BODY: &[u8] = b"left";

    TcpScript::with(
        |stream| {
            Peer::new(stream)
                .open(basic::TUNE)
                .expect("AMQP broker handshake");
            let first = Peer::new(stream).channel().expect("AMQP fixture");
            let second = Peer::new(stream).channel().expect("AMQP fixture");
            assert_ne!(first, second);

            Peer::new(stream)
                .mandatory(first, basic::EXCHANGE, "official.first", FIRST_BODY, None)
                .expect("AMQP fixture");
            Peer::new(stream)
                .mandatory(second, basic::EXCHANGE, "official.empty", &[], None)
                .expect("AMQP fixture");

            stream
                .write_all(
                    &returned::method(first, basic::EXCHANGE, "official.first")
                        .expect("AMQP fixture"),
                )
                .expect("first basic.return");
            stream
                .write_all(
                    &basic::content_header(first, FIRST_BODY.len() as u64).expect("AMQP fixture"),
                )
                .expect("first content header");
            stream
                .write_all(&Frame::try_encode(3, first, b"le").expect("AMQP frame fixture"))
                .expect("first partial body");
            stream
                .write_all(
                    &Frame::returned(second, basic::EXCHANGE, "official.empty", &[], None)
                        .expect("AMQP fixture"),
                )
                .expect("second zero-body return");
            stream
                .write_all(&Frame::try_encode(3, first, b"ft").expect("AMQP frame fixture"))
                .expect("first final body");
            Peer::new(stream).close().expect("AMQP fixture");
        },
        |broker| {
            let chan = config::Channel::default().methods(1).returns(1);
            let cap = config::Capacity::default()
                .channels(2)
                .channel(chan)
                .egress(config::Egress::new(4, 4096));
            Endpoint::capacity(broker.addr(), cap)
                .expect("AMQP config")
                .check::<timing::Throughput>(basic::POLICY, |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let ready = conn.observe().ready().await.expect("ready");
                        let first = conn.channels().open(1).await.expect("first channel");
                        let second = conn.channels().open(2).await.expect("second channel");
                        let props = Properties::default();
                        for (channel, key, body) in [
                            (&first, "official.first", FIRST_BODY),
                            (&second, "official.empty", &[]),
                        ] {
                            channel.basic().publish(adapter::publish::Request {
                                exchange: basic::EXCHANGE,
                                routing_key: key,
                                mandatory: true,
                                properties: &props,
                                body,
                            }).await.expect("mandatory publish");
                        }

                        let empty = second
                            .next_return()
                            .await
                            .expect("second return state")
                            .expect("second basic.return");
                        assert_eq!(empty.routing_key(), "official.empty");
                        assert!(empty.body().is_empty());
                        assert_eq!(empty.body().as_slice(), Some(&[][..]));

                        let fragmented = first
                            .next_return()
                            .await
                            .expect("first return state")
                            .expect("first basic.return");
                        assert_eq!(fragmented.routing_key(), "official.first");
                        assert!(fragmented.body() == FIRST_BODY[..]);
                        empty.release();
                        fragmented.release();
                        conn.control().close(ready, 200, "official interleave complete")
                            .await.expect("connection close");
                    }))
                    .expect("AMQP fiber must complete");
                });
            broker.finish().expect("scripted AMQP broker completion");
        },
    )
    .expect("scripted AMQP broker");
}

#[test]
fn held_returns_block() {
    use dope_fiber::task::Race;
    use o3::base::Either;

    const ROUTES: [(&str, &[u8]); 3] = [
        ("official.return.a", b"a"),
        ("official.return.b", b"b"),
        ("official.return.c", b"c"),
    ];

    TcpScript::with(
        move |stream| {
            Peer::new(stream)
                .open(basic::TUNE)
                .expect("AMQP broker handshake");
            let channel = Peer::new(stream).channel().expect("AMQP fixture");
            for (route, body) in ROUTES {
                Peer::new(stream)
                    .mandatory(channel, basic::EXCHANGE, route, body, None)
                    .expect("AMQP fixture");
            }
            for (route, body) in ROUTES {
                stream
                    .write_all(
                        &Frame::returned(channel, basic::EXCHANGE, route, &[body], None)
                            .expect("AMQP fixture"),
                    )
                    .expect("basic.return content");
            }
            Peer::new(stream).close().expect("AMQP fixture");
        },
        |broker| {
            let chan = config::Channel::default().methods(1).returns(2);
            let cap = config::Capacity::default()
                .channels(1)
                .channel(chan)
                .body(config::Body::default().buffer(2))
                .egress(config::Egress::new(4, 4096));
            Endpoint::capacity(broker.addr(), cap)
                .expect("config")
                .check::<timing::Throughput>(basic::POLICY, |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let ready = conn.observe().ready().await.expect("ready");
                        let channel = conn.channels().open(1).await.expect("channel open");
                        let props = Properties::default();
                        for (route, body) in ROUTES {
                            channel.basic().publish(adapter::publish::Request {
                                    exchange: basic::EXCHANGE,
                                    routing_key: route,
                                    mandatory: true,
                                    properties: &props,
                                    body,
                            }).await.expect("mandatory publish");
                        }
                        let first = channel
                            .next_return()
                            .await
                            .expect("first return state")
                            .expect("first basic.return");
                        let second = channel
                            .next_return()
                            .await
                            .expect("second return state")
                            .expect("second basic.return");
                        assert_eq!(first.routing_key(), "official.return.a");
                        assert!(first.body() == b"a"[..]);
                        assert_eq!(second.routing_key(), "official.return.b");
                        assert!(second.body() == b"b"[..]);

                        let result = Race::new(channel.next_return(), Yield::new()).await;
                        assert!(matches!(result, Either::Right(())));

                        first.release();
                        let third = channel
                            .next_return()
                            .await
                            .expect("third return state")
                            .expect("third basic.return");
                        assert_eq!(third.routing_key(), "official.return.c");
                        assert!(third.body() == b"c"[..]);
                        assert!(second.body() == b"b"[..]);
                        second.release();
                        third.release();
                        conn.control().close(ready, 200, "official return backpressure complete")
                            .await.expect("connection close");
                    }))
                    .expect("AMQP fiber must complete");
                });
            broker.finish().expect("scripted AMQP broker completion");
        },
    )
    .expect("scripted AMQP broker");
}

#[test]
fn excludes_second_waiter() {
    use dope::core::driver::schedule::ready::wake::table;
    use dope_amqp091::failure;

    TcpScript::with(
        |stream| {
            Peer::new(stream).open(basic::TUNE).expect("handshake");
            let channel = Peer::new(stream).channel().expect("channel");
            for (name, body) in [("first", b"a"), ("next", b"b")] {
                Peer::new(stream).purge(channel, name).expect("return barrier");
                Method::write(stream, channel, 50, 31, &[0; 4]).expect("barrier reply");
                stream.write_all(&Frame::returned(channel, "", "", &[body], None)
                    .expect("return frame")).expect("return body");
            }
            Peer::new(stream).close().expect("connection close");
        },
        |broker| {
            let cap = config::Capacity::default().channels(1);
            Endpoint::capacity(broker.addr(), cap).expect("config").check::<timing::Throughput>(
                Policy::CLIENT,
                |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let ready = conn.observe().ready().await.expect("ready");
                        let channel = conn.channels().open(1).await.expect("channel");
                        let registered = Cell::new(0_u8);
                        let channel = &channel;
                        let registered = &registered;
                        let waiters = [false, true].map(|contender| dope_fiber::fiber!('_ => async move {
                            if contender {
                                while registered.get() == 0 {
                                    Yield::new().await;
                                }
                                {
                                    let mut rejected = Box::pin(Task::new(channel.next_return()));
                                    assert!(matches!(TEST.poll_once(rejected.as_mut()).await,
                                        Some(Err(failure::Runtime::Local(failure::Error::Table(
                                            table::Error::Occupied { .. }
                                        ))))));
                                }
                                channel.queue().purge("first").await.expect("return barrier");
                            } else {
                                let first = common::wake::Wait::<_, 1>::new(channel.next_return(), registered)
                                    .await.expect("original waiter").expect("first return");
                                assert_eq!(first.body().as_slice(), Some(b"a".as_slice()));
                                first.release();
                            }
                        }));
                        let mut pool = Pool::<2>::acquire().await.expect("waiter tasks");
                        Join::from_array(&mut pool, waiters).await.expect("original waiter wake");
                        {
                            let mut canceled = Box::pin(Task::new(channel.next_return()));
                            assert!(TEST.poll_once(canceled.as_mut()).await.is_none());
                        }
                        let mut next = Box::pin(Task::new(channel.next_return()));
                        assert!(TEST.poll_once(next.as_mut()).await.is_none());
                        channel.queue().purge("next").await.expect("next return barrier");
                        let next = { let output = next.as_mut().await; drop(next); output }.expect("new waiter").expect("next return");
                        assert_eq!(next.body().as_slice(), Some(b"b".as_slice()));
                        next.release();
                        conn.control().close(ready, 200, "done").await.expect("connection close");
                    })).expect("fiber");
                },
            );
            broker.finish().expect("broker completion");
        },
    ).expect("broker");
}

#[test]
fn close_wakes_both() {
    use std::time::Duration;

    TcpScript::with(
        |stream| {
            stream.read_wait(Some(Duration::from_secs(10))).expect("read deadline");
            Peer::new(stream).open(TUNE).expect("handshake");
            let channel = Peer::new(stream).channel().expect("channel");
            let flow = Peer::new(stream).channel().expect("flow barrier channel");
            let returned = Peer::new(stream).channel().expect("return barrier channel");
            Peer::new(stream).purge(flow, "flow").expect("flow barrier");
            Method::write(stream, channel, 20, 20, &[0]).expect("channel flow inactive");
            Method::receive(stream, channel, 20, 21).expect("channel flow-ok");
            Method::write(stream, flow, 50, 31, &[0; 4]).expect("flow barrier reply");
            Method::receive(stream, channel, 20, 40).expect("channel close");
            let first = Method::read(stream).expect("first waiter wake");
            let second = Method::read(stream).expect("second waiter wake");
            first.check(first.channel(), 50, 30).expect("first wake barrier");
            second.check(second.channel(), 50, 30).expect("second wake barrier");
            assert!(
                (first.channel(), second.channel()) == (flow, returned)
                    || (first.channel(), second.channel()) == (returned, flow)
            );
            Method::write(stream, flow, 50, 31, &[0; 4]).expect("flow wake reply");
            Method::write(stream, returned, 50, 31, &[0; 4]).expect("return wake reply");
            Method::write(stream, channel, 20, 41, &[]).expect("channel close-ok");
            let channel = Peer::new(stream).channel().expect("reopened channel");
            Peer::new(stream).purge(channel, "next").expect("return barrier");
            Method::write(stream, channel, 50, 31, &[0; 4]).expect("barrier reply");
            stream.write_all(&Frame::returned(channel, "", "", &[b"next"], None)
                .expect("return frame")).expect("reopened return");
            Peer::new(stream).close().expect("connection close");
        },
        |broker| {
            let cap = config::Capacity::default().channels(3);
            Endpoint::capacity(broker.addr(), cap).expect("config").check::<timing::Throughput>(
                Policy::CLIENT,
                |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let ready = conn.observe().ready().await.expect("ready");
                        let channel = conn.channels().open(1).await.expect("channel");
                        let flow = conn.channels().open(2).await.expect("flow barrier channel");
                        let returned = conn.channels().open(3).await.expect("return barrier channel");
                        flow.queue().purge("flow").await.expect("flow inactive barrier");
                        let barriers = [&flow, &returned];
                        let registered = Cell::new(0_u8);
                        let channel = &channel;
                        let barriers = &barriers;
                        let registered = &registered;
                        let waiters = [0_u8, 1, 2].map(|role| dope_fiber::fiber!('_ => async move {
                            if role == 2 {
                                while registered.get() != 3 {
                                    Yield::new().await;
                                }
                                channel.close(200, "done").await.expect("channel close");
                            } else {
                                let result = if role == 0 {
                                    common::wake::Wait::<_, 1>::new(channel.flow(), registered).await
                                } else {
                                    let result = common::wake::Wait::<_, 2>::new(channel.next_return(), registered).await;
                                    result.map(|_| ())
                                };
                                let error = result.err().expect("closed waiter");
                                assert!(matches!(error.error(), dope_amqp091::failure::Error::Closed));
                                barriers[usize::from(role)].queue().purge("closed").await
                                    .expect("waiter wake barrier");
                            }
                        }));
                        let mut pool = Pool::<3>::acquire().await.expect("waiter tasks");
                        Join::from_array(&mut pool, waiters).await.expect("close wake");
                        let channel = conn.channels().open_auto().await.expect("reuse closed channel");
                        let mut next = Box::pin(Task::new(channel.next_return()));
                        assert!(TEST.poll_once(next.as_mut()).await.is_none());
                        channel.queue().purge("next").await.expect("return barrier");
                        let next = { let output = next.as_mut().await; drop(next); output }.expect("new registration").expect("new return");
                        assert_eq!(next.body().as_slice(), Some(b"next".as_slice()));
                        next.release();
                        conn.control().close(ready, 200, "done").await.expect("connection close");
                    })).expect("fiber");
                },
            );
            broker.finish().expect("broker completion");
        },
    ).expect("broker");
}
