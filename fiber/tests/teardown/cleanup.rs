use std::time::Duration;

use dope::manifold::timing;
use dope_amqp091::message::field::Table;
use dope_fiber::task::Task;
use dope_test::alloc::Tracker;
use dope_test::harness::peer::TcpScript;
use dope_test::turn::TEST;

use crate::common::Probe as _;
use crate::common::amqp::Peer;
use crate::common::amqp::app::Endpoint;
use crate::common::amqp::wire::Method;
use crate::common::basic::{POLICY, TUNE, delivery};
use crate::common::cancel::Binding;

#[test]
fn compensates_dropped_ops() {
    const BEFORE: Binding = Binding(1, "drop-before-ok");
    const AFTER: Binding = Binding(1, "drop-after-ok");

    TcpScript::with(
        |stream| {
            Peer::new(stream).open(TUNE).expect("handshake");
            Peer::new(stream).open_channel(1).expect("first channel");
            Method::read(stream)
                .expect("before consume")
                .consumer(1, BEFORE.1)
                .expect("tag");
            Peer::new(stream)
                .open_channel(2)
                .expect("observation channel");
            Method::receive(stream, 2, 50, 30).expect("post-drop purge");
            BEFORE.send(stream, 21, &[]).expect("consume-ok after drop");
            BEFORE.cancel(stream).expect("cancel before purge-ok");
            Method::write(stream, 2, 50, 31, &[0; 4]).expect("before cancellation processed");

            Method::read(stream)
                .expect("after consume")
                .consumer(1, AFTER.1)
                .expect("tag");
            Method::receive(stream, 2, 50, 30).expect("response observation purge");
            AFTER.send(stream, 21, &[]).expect("consume-ok before drop");
            Method::write(stream, 2, 50, 31, &[0; 4]).expect("consume-ok response barrier");
            AFTER.cancel(stream).expect("cancel after purge-ok");
            Method::receive(stream, 1, 20, 40).expect("channel.close after cancel");
            Method::write(stream, 1, 20, 41, &[]).expect("channel.close-ok");
        },
        |broker| {
            Endpoint::capacity(broker.addr(), delivery::capacity(2, 2, 1, 1, 2))
                .expect("config")
                .check::<timing::Throughput>(POLICY, |rt| {
                    let conn = rt.connection();
                    rt.block_on(conn.observe().ready())
                        .expect("drive")
                        .expect("ready");
                    let channel = rt
                        .block_on(conn.channels().open(1))
                        .expect("drive")
                        .expect("channel");
                    let args = Table::new();
                    let mut before =
                        Box::pin(Task::new(channel.basic().consume(BEFORE.request(&args))));
                    assert!(
                        rt.block_on(TEST.poll_once(before.as_mut()))
                            .expect("before")
                            .is_none()
                    );
                    let barrier = rt
                        .block_on(conn.channels().open(2))
                        .expect("drive")
                        .expect("consume request observed");
                    let mut closing = Box::pin(Task::new(channel.close(200, "done")));
                    assert!(
                        rt.block_on(TEST.poll_once(closing.as_mut()))
                            .expect("closing reservation")
                            .is_none()
                    );
                    assert_eq!(Tracker::usage(|| drop(before)).1, (0, 0));
                    rt.block_on(barrier.queue().purge("dropped"))
                        .expect("drive")
                        .expect("before cancellation processed");
                    drop(closing);

                    let mut after =
                        Box::pin(Task::new(channel.basic().consume(AFTER.request(&args))));
                    assert!(
                        rt.block_on(TEST.poll_once(after.as_mut()))
                            .expect("after")
                            .is_none()
                    );
                    rt.block_on(barrier.queue().purge("replied"))
                        .expect("drive")
                        .expect("consume-ok response barrier");
                    assert_eq!(Tracker::usage(|| drop(after)).1, (0, 0));
                    rt.block_on(channel.close(200, ""))
                        .expect("drive")
                        .expect("close after cancel");
                });
            broker.finish().expect("broker completion");
        },
    )
    .expect("broker");
}

#[test]
fn drop_precedes_close() {
    const ROOT: Binding = Binding(1, "drop-during-close");

    for (held, abort) in [(true, false), (true, true), (false, false)] {
        TcpScript::with(
            move |stream| {
                stream.read_wait(Some(Duration::from_secs(10))).expect("read deadline");
                Peer::new(stream).open(TUNE).expect("handshake");
                Peer::new(stream).open_channel(1).expect("channel");
                ROOT.accept(stream).expect("consume");
                Peer::new(stream).open_channel(2).expect("barrier channel");
                let cancel = if held {
                    Method::receive(stream, 1, 50, 30).expect("head purge");
                    Method::receive(stream, 2, 50, 30).expect("consumer drop barrier");
                    Method::write(stream, 2, 50, 31, &[0; 4]).expect("drop barrier purge-ok");
                    Method::receive(stream, 2, 50, 30).expect("close decision barrier");
                    Method::write(stream, 1, 50, 31, &[0; 4]).expect("head purge-ok");
                    Method::read(stream).expect("cancel before close")
                } else {
                    let first = Method::read(stream).expect("consumer cancel or barrier");
                    let second = Method::read(stream).expect("remaining cancel or barrier");
                    let (cancel, barrier) = if first.0 == 1 {
                        (first, second)
                    } else {
                        (second, first)
                    };
                    barrier.check(2, 50, 30).expect("drop barrier purge");
                    cancel
                };
                cancel.check_cancel(1, ROOT.1).expect("consumer cancel");
                ROOT.send(stream, 31, &[]).expect("cancel-ok");
                Method::write(stream, 2, 50, 31, &[0; 4]).expect("decision barrier purge-ok");
                if abort {
                    Method::receive(stream, 1, 50, 30).expect("purge after cancelled close");
                    Method::write(stream, 1, 50, 31, &[0; 4]).expect("next purge-ok");
                } else {
                    Method::receive(stream, 1, 20, 40).expect("channel.close");
                    Method::write(stream, 1, 20, 41, &[]).expect("channel.close-ok");
                }
                Peer::new(stream).close().expect("no stray channel operation");
            },
            |broker| {
                Endpoint::capacity(broker.addr(), delivery::capacity(2, 2, 1, 1, 2))
                    .expect("config")
                    .check::<timing::Throughput>(POLICY, |rt| {
                        let conn = rt.connection();
                        rt.block_on(dope_fiber::fiber!('_ => async move {
                            let ready = conn.observe().ready().await.expect("ready");
                            let channel = conn.channels().open(1).await.expect("channel");
                            let args = Table::new();
                            let consumer = channel.basic().consume(ROOT.request(&args)).await.expect("consumer");
                            let barrier = conn.channels().open(2).await.expect("barrier channel");
                            let mut first = held.then(|| Box::pin(Task::new(channel.queue().purge("head"))));
                            if let Some(first) = &mut first {
                                assert!(TEST.poll_once(first.as_mut()).await.is_none());
                            }
                            let mut close = Some(Box::pin(Task::new(channel.close(200, ""))));
                            if held {
                                assert!(TEST.poll_once(close.as_mut().expect("close").as_mut()).await.is_none());
                            }
                            drop(consumer);
                            barrier.queue().purge("dropped").await.expect("consumer drop barrier");
                            if abort {
                                drop(close.take());
                            }
                            if held {
                                barrier.queue().purge("continue").await.expect("close decision barrier");
                            }
                            if let Some(mut first) = first {
                                let result = first.as_mut().await;
                                drop(first);
                                result.expect("head purge");
                            }
                            if abort {
                                channel.queue().purge("next").await.expect("purge after cancelled close");
                            } else {
                                let mut close = close.expect("retained close");
                                let result = close.as_mut().await;
                                drop(close);
                                result.expect("close after consumer cancel");
                            }
                            conn.control().close(ready, 200, "done").await.expect("connection close");
                        })).expect("close drive");
                    });
                broker.finish().expect("broker");
            },
        ).expect("consumer close ordering broker");
    }
}
