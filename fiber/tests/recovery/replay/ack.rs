use crate::common::Probe as _;
use crate::common::amqp::Peer;
use crate::common::amqp::app::{Endpoint, Policy};
use crate::common::amqp::wire::Method;
use crate::common::basic::delivery;
use crate::common::recovery::broker::{Delivery, Queue};
use dope::manifold::timing;
use dope_amqp091::adapter::consumer;
use dope_amqp091::config;
use dope_amqp091::message::ack::{self, Disposition};
use dope_amqp091::message::field::Table;
use dope_fiber::task::Task;
use dope_test::harness::peer::AcceptScript;
use dope_test::turn::TEST;

#[test]
fn rejects_stale_epoch() {
    AcceptScript::with(
        |broker| {
            let mut first = broker.accept()?;
            Delivery::open_tagged(&first)?;
            let initial = Delivery::tagged(1, &[])?;
            first.write_all(&initial)?;
            Method::receive(&mut first, 1, 50, 30)?;
            drop(first);

            let mut second = broker.accept()?;
            Delivery::open_tagged(&second)?;
            second.write_all(&initial)?;
            Method::receive(&mut second, 1, 50, 30)?;
            Method::write(&mut second, 1, 50, 31, &[0; 4])?;
            let ack = Method::receive(&mut second, 1, 60, 80)?;
            assert_eq!(Delivery::ack_tag(&ack)?, 1);

            for (tag, method, flags) in [(2, 120, 2), (3, 90, 1)] {
                second.write_all(&Delivery::tagged(tag, &[])?)?;
                let item = Method::receive(&mut second, 1, 60, method)?;
                assert_eq!(Delivery::ack_tag(&item)?, tag);
                assert_eq!(item.1[12], flags);
            }
            Peer::new(&mut second).close()
        },
        |broker| {
            Endpoint::guest(broker.addr()).expect("endpoint")
                .check::<timing::Throughput>(Policy::recovery(16), |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let target = conn.observe().ready().await.expect("first ready");
                        let channel = conn.channels().open_in(target, 1).await.expect("channel");
                        let args = Table::new();
                        channel.queue().declare(Queue(&args).declare("q")).await.expect("queue");
                        let mut input = channel.basic()
                            .consume(delivery::consume("q", "tag", ack::Manual, &args))
                            .await.expect("consumer");
                        let stale = input.recv().await.expect("consumer active").expect("first");
                        assert!(channel.queue().purge("q").await.is_err());
                        conn.observe().retired(target.epoch()).await.expect("first retirement");
                        let ready = conn.observe().ready().await.expect("recovered ready");
                        let channel = channel.into_auto();
                        let current = input.recv().await.expect("consumer active").expect("second");
                        assert_ne!(current.epoch(), stale.epoch());
                        let rejected = stale.settle(Disposition::Ack).await;
                        std::assert_matches!(rejected.err(), Some(consumer::Error::SourceUnavailable(_)));
                        channel.in_ready(ready).queue().purge("q").await.expect("stale fence");
                        current.settle(Disposition::Ack).await.expect("current settlement");
                        for action in [
                            Disposition::Nack { requeue: true },
                            Disposition::Reject { requeue: true },
                        ] {
                            let message = input.recv().await.expect("consumer active").expect("delivery");
                            let written = message.settle(action).written().await.expect("settlement");
                            assert_eq!(written.disposition(), action);
                        }
                        conn.control().close(ready, 200, "done").await.expect("close");
                    })).expect("recovery drive");
                });
            broker.finish().expect("join").expect("broker");
        },
    )
    .expect("scripted broker");
}

#[test]
fn settlement_credit() {
    for body in [false, true] {
        AcceptScript::with(
            move |broker| {
                let mut stream = broker.accept()?;
                Delivery::open_tagged(&stream)?;
                let bodies: &[&[u8]] = if body { &[b"a", b"b"] } else { &[b"", b"", b""] };
                for (tag, bytes) in (1..).zip(bodies) {
                    stream.write_all(&Delivery::tagged(tag, bytes)?)?;
                }
                for expected in [1, if body { 2 } else { 3 }] {
                    let ack = Method::receive(&mut stream, 1, 60, 80)?;
                    assert_eq!(Delivery::ack_tag(&ack)?, expected);
                }
                if body {
                    Method::receive(&mut stream, 1, 20, 40)?;
                    Method::write(&mut stream, 1, 20, 41, &[])?;
                }
                Peer::new(&mut stream).close()
            },
            |broker| {
                let capacity = config::Capacity::default();
                let capacity = if body {
                    capacity.body(config::Body::default().fragments(1))
                } else {
                    capacity.egress(config::Egress::new(1, 1024))
                };
                Endpoint::capacity(broker.addr(), capacity).expect("capacity")
                    .check::<timing::Throughput>(Policy::recovery(16), |rt| {
                        let conn = rt.connection();
                        rt.block_on(dope_fiber::fiber!('_ => async move {
                            let ready = conn.observe().ready().await.expect("ready");
                            let channel = conn.channels().open(1).await.expect("channel");
                            let args = Table::new();
                            channel.queue().declare(Queue(&args).declare("q")).await.expect("queue");
                            let mut input = channel.basic()
                                .consume(delivery::consume("q", "tag", ack::Manual, &args))
                                .await.expect("consumer");
                            let first = input.recv().await.expect("consumer active").expect("first");
                            if body {
                                assert!(first.body() == b"a"[..]);
                                let ack = first.settle(Disposition::Ack);
                                let second = input.recv().await.expect("consumer active").expect("second");
                                assert!(second.body() == b"b"[..]);
                                let one = ack.await.expect("first settlement");
                                let two = second.settle(Disposition::Ack).await.expect("second settlement");
                                let mut pending = Box::pin(Task::new(one.written()));
                                assert!(TEST.poll_once(pending.as_mut()).await.is_none());
                                channel.close(200, "done").await.expect("close with pending ACKs");
                                for result in [pending.as_mut().await, two.written().await] {
                                    std::assert_matches!(result, Err(consumer::Error::Uncertain(_)));
                                }
                            } else {
                                let second = input.recv().await.expect("consumer active").expect("second");
                                let third = input.recv().await.expect("consumer active").expect("third");
                                let mut first = Box::pin(Task::new(first.settle(Disposition::Ack)));
                                let admission = TEST.poll_once(first.as_mut()).await;
                                drop(admission.expect("queued in one turn").expect("first settlement"));
                                let mut second = Box::pin(Task::new(second.settle(Disposition::Ack)));
                                assert!(TEST.poll_once(second.as_mut()).await.is_none());
                                drop(second);
                                third.settle(Disposition::Ack).await.expect("resumed after egress credit");
                            }
                            conn.control().close(ready, 200, "OK").await.expect("close");
                        })).expect("settlement drive");
                    });
                broker.finish().expect("join").expect("broker");
            },
        )
        .expect("scripted broker");
    }
}
