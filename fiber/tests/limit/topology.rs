use crate::common::amqp::{
    self, Peer,
    app::{Endpoint, Policy},
    wire::{Method, put_short, short},
};
use crate::common::client::{Redial, TUNE};
use dope::manifold::timing;
use dope_amqp091::config::{Capacity, Channel, Config, Topology};
use dope_amqp091::failure::{Error, wire};
use dope_amqp091::message::{ack, field::Table};
use dope_amqp091_fiber::channel::{basic, exchange, queue};
use dope_test::harness::peer::TcpScript;

#[derive(Clone, Copy, Debug)]
enum Limit {
    Budget,
    Records,
    Queue,
    Tag,
    Consumer,
    Exclusive,
}

#[test]
fn rejects_before_send() {
    let base = Capacity::default();
    let ids = base.topology(Topology::default().identities(0));
    for (case, limits) in [
        (Limit::Budget, base.topology(Topology::new(0).exchanges(1))),
        (
            Limit::Records,
            base.topology(Topology::default().exchanges(0)),
        ),
        (Limit::Queue, ids),
        (Limit::Tag, ids),
        (Limit::Consumer, base.channel(Channel::new(1, 1, 0, 1, 1))),
        (Limit::Exclusive, base),
    ] {
        TcpScript::with(
            Redial::rejection,
            move |broker| {
                let config = Config::new("guest", "guest").expect("config").capacity(limits);
                Endpoint::new(broker.addr(), config).check::<timing::Throughput>(Policy::CLIENT, move |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        conn.observe().ready().await.expect("ready");
                        let channel = conn.channels().open(1).await.expect("open");
                        let args = Table::new();
                        match case {
                            Limit::Budget | Limit::Records => {
                                let names: &[_] = if matches!(case, Limit::Budget) {
                                    &["retained-a", "retained-b"]
                                } else {
                                    &["no-record-slot"]
                                };
                                for &exchange in names {
                                    let error = channel.exchange().declare(exchange::Declare {
                                        exchange,
                                        kind: "direct",
                                        durable: false,
                                        auto_delete: false,
                                        internal: false,
                                        arguments: &args,
                                    }).await.err().expect("exchange admission");
                                    assert!(matches!((case, error.error()),
                                        (Limit::Budget, Error::Resident {
                                            target: wire::Allocation::Topology,
                                            error: wire::Resident::Budget { available: 0, .. },
                                        }) |
                                        (Limit::Records, Error::Capacity(wire::Capacity::TopologyMetadata))
                                    ), "{case:?} {error:?}");
                                }
                            }
                            Limit::Queue | Limit::Exclusive => {
                                let error = channel.queue().declare(queue::Declare {
                                    queue: "",
                                    durable: false,
                                    exclusive: matches!(case, Limit::Queue),
                                    auto_delete: false,
                                    arguments: &args,
                                }).await.err().expect("queue admission");
                                assert!(matches!((case, error.error()),
                                    (Limit::Queue, Error::Capacity(wire::Capacity::TopologyIdentity)) |
                                    (Limit::Exclusive, Error::ServerNamedQueueNotExclusive)
                                ), "{case:?} {error:?}");
                            }
                            Limit::Tag | Limit::Consumer => {
                                let error = channel.basic().consume(basic::Consume {
                                    queue: "q",
                                    consumer_tag: if matches!(case, Limit::Tag) { "" } else { "no-slot" },
                                    no_local: false,
                                    ack: ack::Manual,
                                    exclusive: false,
                                    arguments: &args,
                                }).await.err().expect("consumer admission");
                                assert!(matches!((case, error.error()),
                                    (Limit::Tag, Error::Capacity(wire::Capacity::TopologyIdentity)) |
                                    (Limit::Consumer, Error::Capacity(wire::Capacity::Consumer))
                                ), "{case:?} {error:?}");
                            }
                        }
                        channel.queue().purge("admission").await.expect("admission remains open");
                    })).expect("fiber");
                    broker.finish().expect("broker").expect("protocol");
                });
            },
        ).expect("topology broker");
    }
}

#[test]
fn commits_consumer_tag() {
    for (queue, tag, assigned) in [
        ("explicit-q", "explicit-c", "explicit-c"),
        ("q", "", "generated-c"),
    ] {
        TcpScript::with(
            move |stream| -> Result<(), amqp::Error> {
                Peer::new(stream).open(TUNE)?;
                assert_eq!(Peer::new(stream).channel()?, 1);
                let mut reply = Vec::new();
                if !tag.is_empty() {
                    let declare = Method::read(stream)?;
                    declare.check(1, 50, 10)?;
                    assert_eq!(short(declare.payload(), 6)?.0, queue);
                    put_short(&mut reply, queue.as_bytes())?;
                    reply.extend_from_slice(&[0; 8]);
                    Method::write(stream, 1, 50, 11, &reply)?;
                    reply.clear();
                }
                Method::read(stream)?.consume(queue, tag)?;
                put_short(&mut reply, assigned.as_bytes())?;
                Method::write(stream, 1, 60, 21, &reply)?;
                Peer::new(stream).close()
            },
            move |broker| {
                let mut config = Config::new("guest", "guest").expect("config");
                if !tag.is_empty() {
                    config = config
                        .capacity(Capacity::default().topology(Topology::default().identities(0)));
                }
                Endpoint::new(broker.addr(), config).check::<timing::Throughput>(
                    Policy::CLIENT,
                    move |rt| {
                        let conn = rt.connection();
                        rt.block_on(dope_fiber::fiber!('_ => async move {
                            let ready = conn.observe().ready().await.expect("ready");
                            let channel = conn.channels().open(1).await.expect("open");
                            let args = Table::new();
                            let declared;
                            if !tag.is_empty() {
                                declared = channel.queue().declare(queue::Declare {
                                    queue,
                                    durable: false,
                                    exclusive: false,
                                    auto_delete: false,
                                    arguments: &args,
                                }).await.expect("explicit queue");
                                assert_eq!(declared.queue.as_ref(), queue);
                            }
                            let consumer = channel.basic().consume(basic::Consume {
                                queue,
                                consumer_tag: tag,
                                no_local: false,
                                ack: ack::Manual,
                                exclusive: false,
                                arguments: &args,
                            }).await.expect("consume");
                            assert_eq!(consumer.tag(), assigned);
                            conn.control().close(ready, 200, "done").await.expect("close");
                            drop(consumer);
                        }))
                        .expect("fiber");
                    },
                );
                broker.finish().expect("broker").expect("protocol");
            },
        )
        .expect("topology broker");
    }
}
