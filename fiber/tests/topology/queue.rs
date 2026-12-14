use crate::common::amqp::{
    Peer,
    app::{Endpoint, Policy},
    wire::{Method, short},
};
use crate::common::client::TUNE;
use crate::common::recovery::broker::Queue;
use dope::manifold::timing;
use dope_amqp091::config::{Capacity, Topology};
use dope_amqp091::failure::{Error, wire::Fault};
use dope_amqp091::message::field::Table;
use dope_amqp091_fiber::channel::{exchange, queue};
use dope_fiber::task::{Join, Race, Task};
use dope_test::harness::peer::{AcceptScript, TcpScript};
use o3::base::Either;

#[test]
fn commits_dropped_ops() {
    AcceptScript::with(
        |acceptor| {
            let mut first = TUNE.accept(acceptor, 10)?;
            Peer::new(&mut first).open_channel(1)?;

            Method::receive(&mut first, 1, 40, 10)?;
            Peer::new(&mut first).open_channel(2)?;
            Peer::new(&mut first).purge(2, "q")?;
            Method::write(&mut first, 1, 40, 11, &[])?;
            Method::write(&mut first, 2, 50, 31, &[0; 4])?;

            Method::receive(&mut first, 1, 50, 10)?;
            Peer::new(&mut first).purge(2, "q")?;
            Method::write(&mut first, 2, 50, 31, &[0; 4])?;
            Peer::new(&mut first).purge(2, "q")?;
            Method::declared(&mut first, 1, "q")?;
            Method::write(&mut first, 2, 50, 31, &[0; 4])?;

            Method::read(&mut first)?.bind("q", "rk")?;
            Method::write(&mut first, 1, 50, 21, &[])?;
            Method::receive(&mut first, 1, 50, 50)?;
            Peer::new(&mut first).purge(2, "q")?;
            Method::write(&mut first, 2, 50, 31, &[0; 4])?;
            Method::receive(&mut first, 2, 20, 40)?;
            Method::write(&mut first, 1, 50, 51, &[])?;
            Method::write(&mut first, 2, 20, 41, &[])?;
            drop(first);

            let mut second = TUNE.accept(acceptor, 10)?;
            Peer::new(&mut second).open_channel(1)?;
            Method::receive(&mut second, 1, 40, 10)?;
            Method::write(&mut second, 1, 40, 11, &[])?;
            Method::receive(&mut second, 1, 50, 10)?;
            Method::declared(&mut second, 1, "q")?;
            Peer::new(&mut second).close()
        },
        |broker| {
            Endpoint::guest(broker.addr())
                .expect("config")
                .check::<timing::Throughput>(Policy::CLIENT, |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let target = conn.observe().ready().await.expect("first ready");
                        let channel = conn.channels().open_in(target, 1).await.expect("open");
                        let args = Table::new();
                        let Either::Right(Ok(barrier)) = Race::new(
                            channel.exchange().declare(exchange::Declare {
                                exchange: "x",
                                kind: "direct",
                                durable: false,
                                auto_delete: false,
                                internal: false,
                                arguments: &args,
                            }),
                            conn.channels().open_in(target, 2),
                        ).await else { panic!("exchange completed before drop"); };
                        barrier.queue().purge("q").await.expect("dropped exchange committed");
                        assert!(matches!(Race::new(
                            channel.queue().declare(Queue(&args).declare("q")),
                            barrier.queue().purge("q"),
                        ).await, Either::Right(Ok(_))));
                        barrier.queue().purge("q").await.expect("dropped queue committed");
                        channel.queue().bind("q", "x", "rk", &args).await.expect("queue bind");
                        assert!(matches!(Race::new(
                            channel.queue().unbind("q", "x", "rk", &args),
                            barrier.queue().purge("q"),
                        ).await, Either::Right(Ok(_))));
                        barrier.close(200, "done").await.expect("dropped unbind committed");
                        conn.observe().retired(target.epoch()).await.expect("first retirement");
                        let ready = conn.observe().ready().await.expect("complete topology replay");
                        conn.control().close(ready, 200, "done").await.expect("close");
                    }))
                    .expect("fiber");
                });
            broker
                .finish()
                .expect("intent broker")
                .expect("intent protocol");
        },
    )
    .expect("topology intent broker");
}

#[derive(Clone, Copy)]
enum Pending {
    Bind,
    Declare { retain: bool },
}

#[test]
fn rejects_deleted_queue() {
    for pending in [
        Pending::Bind,
        Pending::Declare { retain: true },
        Pending::Declare { retain: false },
    ] {
        TcpScript::with(
            move |stream| {
                Peer::new(stream).open(TUNE)?;
                for channel in [1, 2] {
                    Peer::new(stream).open_channel(channel)?;
                }
                let original = Method::receive(stream, 1, 50, 10)?;
                let name = if matches!(pending, Pending::Bind) { "q" } else { "" };
                assert_eq!(short(original.payload(), 6)?.0, name);
                Method::declared(stream, 1, "q")?;
                if matches!(pending, Pending::Bind) {
                    Method::read(stream)?.bind("q", "rk")?;
                }
                let delete = Method::receive(stream, 2, 50, 40)?;
                assert_eq!(short(delete.payload(), 6)?.0, "q");
                match pending {
                    Pending::Bind => {
                        Method::write(stream, 2, 50, 41, &[0; 4])?;
                        Method::receive(stream, 2, 50, 10)?;
                        Method::declared(stream, 2, "q")?;
                        Method::write(stream, 1, 50, 21, &[])?;
                    }
                    Pending::Declare { .. } => {
                        let declare = Method::receive(stream, 1, 50, 10)?;
                        assert_eq!(short(declare.payload(), 6)?.0, "q");
                        Method::write(stream, 2, 50, 41, &[0; 4])?;
                        Method::declared(stream, 1, "q")?;
                    }
                }
                Peer::new(stream).close()
            },
            |broker| {
                let topology = Topology::default().queues(1);
                let topology = match pending {
                    Pending::Bind => topology,
                    Pending::Declare { .. } => topology.identities(2),
                };
                Endpoint::capacity(broker.addr(), Capacity::default().topology(topology))
                    .expect("config").check::<timing::Throughput>(
                        Policy::CLIENT,
                        |rt| {
                            let conn = rt.connection();
                            rt.block_on(dope_fiber::fiber!('_ => async move {
                                let target = conn.observe().ready().await.expect("ready");
                                let first = conn.channels().open_in(target, 1).await.expect("first channel");
                                let second = conn.channels().open_in(target, 2).await.expect("second channel");
                                let args = Table::new();
                                let queues = Queue(&args);
                                match pending {
                                    Pending::Bind => {
                                        first.queue().declare(queues.declare("q")).await.expect("original queue");
                                        let mut bind = Box::pin(Task::new(
                                            first.queue().bind("q", "amq.direct", "rk", &args)
                                        ));
                                        let Either::Right(deleted) = Race::new(
                                            bind.as_mut(),
                                            second.queue().delete("q", false, false),
                                        ).await else { panic!("binding completed before deletion"); };
                                        deleted.expect("delete original queue");
                                        second.queue().declare(queues.declare("q")).await.expect("reuse queue slot");
                                        let error = bind.as_mut().await.err().expect("stale binding");
                                        assert!(matches!(error.error(), Error::Protocol(Fault::TopologyQueue { .. })));
                                    }
                                    Pending::Declare { retain } => {
                                        let options = queue::Declare {
                                            exclusive: true,
                                            ..queues.declare("")
                                        };
                                        let initial = first.queue().declare(queue::Declare { ..options })
                                            .await.expect("anonymous queue");
                                        assert!(initial.queue.identity().is_some());
                                        assert_eq!(initial.queue.as_ref(), "q");
                                        let held = retain.then_some(initial.queue);
                                        let (deleted, redeclared) = Join::new(
                                            second.queue().delete("q", false, false),
                                            first.queue().declare(queue::Declare { queue: "q", ..options }),
                                        ).await;
                                        deleted.expect("delete original queue");
                                        let error = redeclared.err().expect("stale declaration");
                                        assert!(matches!(error.error(), Error::Protocol(Fault::TopologyQueue { .. })));
                                        if let Some(held) = held {
                                            assert_eq!(held.as_ref(), "q");
                                        }
                                    }
                                }
                            })).expect("fiber");
                        },
                    );
                broker.finish().expect("delete broker").expect("stale queue protocol");
            },
        )
        .expect("delete broker");
    }
}

#[test]
fn reuses_duplicate_queue() {
    TcpScript::with(
        |stream| {
            Peer::new(stream).open(TUNE)?;
            let channel = Peer::new(stream).channel()?;
            for (request, reply) in [("", "q"), ("", "q"), ("", "r"), ("q", "q")] {
                let declare = Method::receive(stream, channel, 50, 10)?;
                assert_eq!(short(declare.payload(), 6)?.0, request);
                Method::declared(stream, channel, reply)?;
            }
            Peer::new(stream).close()
        },
        |broker| {
            let topology = Topology::default().queues(2).identities(2);
            Endpoint::capacity(broker.addr(), Capacity::default().topology(topology))
                .expect("config").check::<timing::Throughput>(Policy::CLIENT, |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let target = conn.observe().ready().await.expect("ready");
                        let channel = conn.channels().open_in(target, 1).await.expect("channel");
                        let args = Table::new();
                        let options = queue::Declare {
                            exclusive: true,
                            ..Queue(&args).declare("")
                        };
                        let original = channel.queue().declare(queue::Declare { ..options })
                            .await.expect("original queue");
                        for name in ["q", "r"] {
                            let declared = channel.queue().declare(queue::Declare { ..options })
                                .await.expect("anonymous queue");
                            assert_eq!(declared.queue.as_ref(), name);
                        }
                        let named = channel.queue().declare(queue::Declare { queue: "q", ..options })
                            .await.expect("lookup at capacity");
                        assert!(std::ptr::eq(named.queue.as_ref(), original.queue.as_ref()));
                        conn.control().close(target, 200, "done").await.expect("close");
                    })).expect("fiber");
                });
            broker.finish().expect("broker").expect("queue protocol");
        },
    )
    .expect("queue broker");
}
