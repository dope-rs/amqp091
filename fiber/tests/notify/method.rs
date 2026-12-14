use crate::common;

use common::Probe as _;
use common::amqp::app::{Endpoint, Policy};
use common::amqp::wire::{self, Frame, Method};
use common::amqp::{Error, Peer};
use common::basic::delivery;
use common::wake::{Flow, Open, PURGE, Purge, TUNE};
use dope::manifold::timing;
use dope_amqp091::message::ack;
use dope_amqp091::message::field::Table;
use dope_amqp091::message::property::Properties;
use dope_amqp091::protocol::method::basic;
use dope_amqp091::protocol::wire::text::short;
use dope_amqp091::{adapter, config, failure};
use dope_fiber::task::Join;
use dope_test::alloc::Tracker;
use dope_test::harness::peer::{AcceptScript, TcpScript};
use dope_test::turn::TEST;
use std::time::Duration;

#[test]
fn keeps_generation() {
    AcceptScript::with(
        |broker| -> Result<(), Error> {
            for reply in [false, true] {
                let mut stream = TUNE.accept(broker, 10)?;
                Peer::new(&mut stream).open_channel(1)?;
                Method::receive(&mut stream, 1, 50, 30)?;
                if reply {
                    Method::write(&mut stream, 1, 50, 31, &[0; 4])?;
                }
            }
            Ok(())
        },
        |broker| {
            Endpoint::guest(broker.addr())
                .expect("endpoint configuration")
                .check::<timing::Throughput>(Policy::PUBLISH, |scope| {
                    let amqp = adapter::Adapter::new(scope.port());
                    let observe = scope.connection().observe();
                    let first = scope
                        .block_on(observe.ready())
                        .expect("drive")
                        .expect("ready");
                    let lease = scope
                        .block_on(Open::Reserve(amqp, first))
                        .expect("drive")
                        .expect("open");
                    let mut guard = amqp.call(first, lease, PURGE);
                    let mut stale = Tracker::no_alloc(|| amqp.call(first, lease, PURGE));
                    let error = {
                        let guard = &mut guard;
                        let stale = &mut stale;
                        scope.block_on(dope_fiber::fiber!('_ => async move {
                            assert!(TEST.poll_once(Purge { call: &mut *guard }).await.is_none());
                            assert!(TEST.poll_once(Purge { call: &mut *stale }).await.is_none());
                            Purge { call: stale }.await
                        })).expect("queued method drive")
                    };
                    let Err(failure::Runtime::Terminal(cause)) = error else {
                        panic!("queued method retirement lost its terminal cause")
                    };
                    assert_eq!(cause.generation(), 1);
                    drop(guard);

                    let second = scope
                        .block_on(observe.ready())
                        .expect("drive")
                        .expect("reconnect");
                    let mut fresh = Tracker::no_alloc(|| amqp.call(second, lease, PURGE));
                    let reply = scope
                        .block_on(Purge { call: &mut fresh })
                        .expect("drive")
                        .expect("fresh purge");
                    assert_eq!(reply.message_count, 0);
                });
            broker.finish().expect("broker").expect("generation script");
        },
    )
    .expect("method generation broker");
}

#[test]
fn cancel_wakes_publish() {
    use common::publish::commit::{Cancel, Release};
    use dope_amqp091::protocol::{Confirmation, method::confirm};
    use dope_fiber::task::Task;

    TcpScript::with(
        |stream| -> Result<(), Error> {
            Peer::new(stream).open(TUNE)?;
            Peer::new(stream).open_channel(1)?;
            Peer::new(stream).confirm(1)?;
            Method::receive(stream, 1, 50, 30)?;
            Method::write(stream, 1, 50, 31, &[0; 4])?;
            let sent = Method::receive(stream, 1, 60, 40)?;
            assert_eq!(wire::route_key(sent.payload())?, "second");
            Frame::read(stream)?.check(2, 1)?;
            Method::write(stream, 1, 60, 80, &[0, 0, 0, 0, 0, 0, 0, 1, 0])
        },
        |broker| {
            Endpoint::guest(broker.addr()).expect("endpoint configuration").check::<timing::Throughput>(
                Policy::PUBLISH,
                |scope| {
                    let amqp = adapter::Adapter::new(scope.port());
                    let observe = scope.connection().observe();
                    let target = scope.block_on(observe.ready()).expect("drive").expect("ready");
                    let lease = scope.block_on(Open::Reserve(amqp, target)).expect("drive").expect("open");
                    scope.block_on(amqp.call(target, lease, confirm::Select))
                        .expect("fiber drive").expect("confirm select");
                    let mut head = amqp.call(target, lease, PURGE);
                    let mut guard = amqp.call(target, lease, PURGE);
                    {
                        let head = &mut head;
                        let guard = &mut guard;
                        scope.block_on(dope_fiber::fiber!('_ => async move {
                            assert!(TEST.poll_once(Purge { call: &mut *head }).await.is_none());
                            assert!(TEST.poll_once(Purge { call: &mut *guard }).await.is_none());
                            Purge { call: head }.await.expect("head reply leaves the pending method");
                        })).expect("pending method admission");
                    }
                    drop(head);
                    let props = Properties::default();
                    let first = Cancel {
                        send: Task::new(amqp.publish().confirm(target, lease,
                            Endpoint::request("", "first", &props, &[]))),
                        first: true,
                    };
                    let second = Release {
                        send: Task::new(amqp.publish().confirm(target, lease,
                            Endpoint::request("", "second", &props, &[]))),
                        guard: Some(guard),
                    };
                    let ((), result) = scope.block_on(Join::new(first, second))
                        .expect("surviving publish must retain its wake");
                    assert_eq!(result.expect("surviving confirmation"), Confirmation::Ack);
                },
            );
            broker.finish().expect("broker").expect("publish cancellation script");
        },
    )
    .expect("scripted broker");
}

#[test]
fn close_keeps_credit() {
    use std::cell::Cell;

    TcpScript::with(
        |stream| -> Result<(), Error> {
            stream.read_wait(Some(Duration::from_secs(5)))?;
            Peer::new(stream).open(TUNE)?;
            let channel = Peer::new(stream).channel()?;
            Method::receive(stream, channel, 50, 30)?;
            let beat = Frame::try_encode(8, 0, &[])?;
            let mut prefix = Method::try_encode(channel, 50, 31, &[0; 4])?;
            prefix.extend_from_slice(&beat[..2]);
            stream.write_all(&prefix)?;
            Peer::new(stream).publish(channel, "credit", &[])?;
            Peer::new(stream).publish(channel, "survivor", &[])?;
            stream.write_all(&beat[2..])?;
            Peer::new(stream).close()
        },
        |broker| {
            let capacity = config::Capacity::default().egress(config::Egress::new(1, 4096));
            Endpoint::capacity(broker.addr(), capacity).expect("config").check::<timing::Throughput>(
                Policy::PUBLISH,
                |scope| {
                    let amqp = adapter::Adapter::new(scope.port());
                    let observe = scope.connection().observe();
                    scope
                        .block_on(dope_fiber::fiber!('_ => async move {
                            let target = observe.ready().await.expect("connection ready");
                            let lease = Open::Reserve(amqp, target).await.expect("channel open");
                            amqp.call(target, lease, PURGE).await.expect("barrier reply");
                            let props = Properties::default();
                            let pending = Cell::new(0_u8);
                            let close = amqp.connection().control().close(target, 200, "done");
                            let send = amqp.publish().send(target, lease,
                                Endpoint::request("", "survivor", &props, &[]));
                            amqp.publish().send(target, lease, Endpoint::request("", "credit", &props, &[]))
                                .await.expect("fill the sole regular frame");
                            let (closed, published) = Join::new(
                                common::wake::Wait::<_, 1>::new(close, &pending),
                                common::wake::Wait::<_, 2>::new(send, &pending),
                            ).await;
                            closed.expect("close after input completion");
                            published.expect("publish retains its native credit wake");
                            assert_eq!(pending.get(), 3);
                        }))
                        .expect("fiber drive");
                },
            );
            broker.finish().expect("broker").expect("credit script");
        },
    )
    .expect("scripted broker");
}

#[test]
fn reuses_method_slot() {
    const TAGS: [&str; 2] = ["unbound", "reused"];

    TcpScript::with(
        |stream| -> Result<(), Error> {
            Peer::new(stream).open(TUNE)?;
            Peer::new(stream).open_channel(1)?;
            for count in [7_u32, 11] {
                Method::receive(stream, 1, 50, 30)?;
                Method::write(stream, 1, 50, 31, &count.to_be_bytes())?;
            }
            for (tag, active) in TAGS.into_iter().zip([false, true]) {
                delivery::accept::<ack::Manual>(stream, 1, "q", tag)?;
                Method::read(stream)?.check_cancel(1, tag)?;
                delivery::reply(stream, 1, 31, tag, &[])?;
                Method::write(stream, 1, 20, 20, &[u8::from(active)])?;
                Method::receive(stream, 1, 20, 21)?;
            }
            assert_eq!(stream.read(&mut [0])?, 0);
            Ok(())
        },
        |broker| {
            let capacity = config::Capacity::default()
                .channel(config::Channel::default().methods(1).consumers(1));
            Endpoint::capacity(broker.addr(), capacity)
                .expect("config")
                .check::<timing::Throughput>(Policy::PUBLISH, |scope| {
                    let amqp = adapter::Adapter::new(scope.port());
                    let observe = scope.connection().observe();
                    let target = scope
                        .block_on(observe.ready())
                        .expect("drive")
                        .expect("ready");
                    let lease = scope
                        .block_on(Open::Reserve(amqp, target))
                        .expect("drive")
                        .expect("open");
                    let mut first = amqp.call(target, lease, PURGE);
                    let reply = scope
                        .block_on(Purge { call: &mut first })
                        .expect("fiber drive")
                        .expect("first purge");
                    assert_eq!(reply.message_count, 7);
                    let mut next = amqp.call(target, lease, PURGE);
                    drop(first);
                    let reply = scope
                        .block_on(Purge { call: &mut next })
                        .expect("fiber drive")
                        .expect("purge after slot reuse");
                    assert_eq!(reply.message_count, 11);
                    drop(next);
                    let table = Table::new();
                    let queue =
                        short::Short::resource("q", short::Resource::Queue).expect("queue name");
                    for (tag, active) in TAGS.into_iter().zip([false, true]) {
                        let request = basic::Consume {
                            queue,
                            consumer_tag: short::Short::new(tag).expect("consumer tag"),
                            no_local: false,
                            ack: ack::Manual,
                            exclusive: false,
                            arguments: &table,
                        };
                        let value = scope
                            .block_on(amqp.call(target, lease, request))
                            .expect("fiber drive")
                            .expect("consumer registration must reuse the sole slot");
                        Tracker::no_alloc(|| drop(value));
                        scope
                            .block_on(Flow {
                                channels: amqp.channels(),
                                target,
                                lease,
                                active,
                            })
                            .expect("flow observation drive")
                            .expect("flow after cancel acknowledgement");
                    }
                });
            broker
                .finish()
                .expect("broker")
                .expect("consumer cancellation script");
        },
    )
    .expect("consumer cancellation broker");
}
