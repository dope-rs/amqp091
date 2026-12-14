use crate::common::amqp::{
    Error, Peer,
    app::{Endpoint, Policy},
    wire::{Method, short},
};
use crate::common::client::TUNE;
use crate::common::recovery::broker::Queue;
use dope::manifold::timing;
use dope_amqp091::config::{Capacity, Topology};
use dope_amqp091::message::ack;
use dope_amqp091::message::field::{Table, Value};
use dope_amqp091_fiber::channel::{basic, exchange};
use dope_fiber::task::Join;
use dope_test::harness::peer::AcceptScript;

#[test]
fn keeps_binding_identity() {
    AcceptScript::with(
        |acceptor| {
            let mut first = TUNE.accept(acceptor, 10)?;
            Peer::new(&mut first).open_channel(1)?;
            Method::receive(&mut first, 1, 40, 10)?;
            Method::write(&mut first, 1, 40, 11, &[])?;
            Method::read(&mut first)?.bind("q", "external")?;
            Method::write(&mut first, 1, 50, 21, &[])?;
            Peer::new(&mut first).open_channel(2)?;
            for channel in [1, 2] {
                Method::receive(&mut first, channel, 50, 10)?;
            }
            for channel in [1, 2] {
                Method::declared(&mut first, channel, "q")?;
            }
            for (request, name) in [(20, "q"), (50, "")] {
                let method = Method::receive(&mut first, 1, 50, request)?;
                assert_eq!(short(method.payload(), 6)?.0, name);
                Method::write(&mut first, 1, 50, request + 1, &[])?;
            }
            Method::receive(&mut first, 2, 50, 10)?;
            Method::declared(&mut first, 2, "spare")?;
            Method::receive(&mut first, 2, 50, 40)?;
            Method::write(&mut first, 2, 50, 41, &[0; 4])?;

            for _ in 0..3 {
                Method::receive(&mut first, 1, 50, 20)?;
                Method::write(&mut first, 1, 50, 21, &[])?;
            }
            Method::receive(&mut first, 1, 50, 50)?;
            Method::receive(&mut first, 2, 50, 20)?;
            Method::write(&mut first, 1, 50, 51, &[])?;
            Method::write(&mut first, 2, 50, 21, &[])?;
            Method::receive(&mut first, 1, 50, 50)?;
            Method::write(&mut first, 1, 50, 51, &[])?;
            for channel in [1, 2] {
                Method::receive(&mut first, channel, 50, 20)?;
            }
            for channel in [1, 2] {
                Method::write(&mut first, channel, 50, 21, &[])?;
            }
            let aliases = [20, 20, 50, 20, 20, 50, 50];
            for request in [20, 50, 50]
                .into_iter()
                .chain(aliases)
                .chain(aliases)
                .chain([20, 20, 50, 20])
            {
                Method::receive(&mut first, 1, 50, request)?;
                Method::write(&mut first, 1, 50, request + 1, &[])?;
            }
            Peer::new(&mut first).purge(1, "q")?;
            drop(first);

            let mut second = TUNE.accept(acceptor, 10)?;
            Peer::new(&mut second).reopen_pair()?;
            let exchange = Method::read(&mut second)?;
            let root = exchange.channel();
            assert!(matches!(root, 1 | 2));
            exchange.check(root, 40, 10)?;
            Method::write(&mut second, root, 40, 11, &[])?;
            Method::receive(&mut second, root, 50, 10)?;
            Method::declared(&mut second, root, "q")?;
            let (mut literal, mut named) = (false, false);
            for _ in 0..2 {
                let binding = Method::receive(&mut second, root, 50, 20)?;
                let payload = binding.payload();
                assert!(payload.ends_with(&2_i32.to_be_bytes()), "wrong binding arguments");
                let (_, offset) = short(payload, 6)?;
                let (_, offset) = short(payload, offset)?;
                match short(payload, offset)?.0 {
                    "" => literal = true,
                    "q" => named = true,
                    key => panic!("unexpected route {key:?}"),
                }
                Method::write(&mut second, root, 50, 21, &[])?;
            }
            assert!(literal && named, "literal empty and queue-name routes differ");
            if root != 1 {
                let current = Method::receive(&mut second, 1, 50, 10)?;
                assert_eq!(short(current.payload(), 6)?.0, "q");
                Method::declared(&mut second, 1, "q")?;
            }
            Peer::new(&mut second).close()
        },
        |broker| {
            let topology = Topology::default().routes(2).queues(2);
            Endpoint::capacity(broker.addr(), Capacity::default().topology(topology))
                .expect("config").check::<timing::Throughput>(
                    Policy::CLIENT,
                    |rt| {
                        let conn = rt.connection();
                        rt.block_on(dope_fiber::fiber!('_ => async move {
                            let target = conn.observe().ready().await.expect("first ready");
                            let channel = conn.channels().open_in(target, 1).await.expect("first channel");
                            let empty = Table::new();
                            channel.exchange().declare(exchange::Declare {
                                exchange: "x",
                                kind: "direct",
                                durable: false,
                                auto_delete: false,
                                internal: false,
                                arguments: &empty,
                            }).await.expect("exchange declare");
                            channel.queue().bind("q", "x", "external", &empty)
                                .await.expect("binding before local queue declaration");
                            let second = conn.channels().open_in(target, 2).await.expect("second channel");
                            let queues = Queue(&empty);
                            let (first, other) = Join::new(
                                channel.queue().declare(queues.declare("q")),
                                second.queue().declare(queues.declare("q")),
                            ).await;
                            first.expect("first concurrent queue");
                            other.expect("coalesced concurrent queue");
                            channel.queue().bind("q", "x", "external", &empty)
                                .await.expect("binding with declared queue identity");
                            channel.queue().unbind("", "x", "external", &empty)
                                .await.expect("remove name and identity bindings");
                            second.queue().declare(queues.declare("spare"))
                                .await.expect("released queue reservation");
                            second.queue().delete("spare", false, false)
                                .await.expect("remove capacity probe queue");

                            let mut args1 = Table::new();
                            let mut same1 = Table::new();
                            let mut args2 = Table::new();
                            let mut same2 = Table::new();
                            for (id, forward, reverse) in [
                                (1_i32, &mut args1, &mut same1),
                                (2_i32, &mut same2, &mut args2),
                            ] {
                                forward.insert("z-id", Value::from(id)).expect("id");
                                forward.insert("a-kind", Value::from(true)).expect("kind");
                                reverse.insert("a-kind", Value::from(true)).expect("reordered kind");
                                reverse.insert("z-id", Value::from(id)).expect("reordered id");
                            }
                            for args in [&args1, &args2, &same2] {
                                channel.queue().bind("q", "x", "rk", args)
                                    .await.expect("bind and replace at capacity");
                            }
                            let (removed, moved) = Join::new(
                                channel.queue().unbind("q", "x", "rk", &same1),
                                second.queue().bind("q", "x", "rk", &same2),
                            ).await;
                            removed.expect("exact unbind");
                            moved.expect("moved binding redeclare");
                            channel.queue().unbind("q", "x", "rk", &same2)
                                .await.expect("remove retained binding");
                            let (first, other) = Join::new(
                                channel.queue().bind("q", "x", "rk", &args2),
                                second.queue().bind("q", "x", "rk", &same2),
                            ).await;
                            first.expect("first concurrent binding");
                            other.expect("coalesced concurrent binding");
                            channel.queue().bind("q", "x", "rk", &args1)
                                .await.expect("released reservation capacity");
                            channel.queue().unbind("q", "x", "rk", &same1)
                                .await.expect("remove capacity probe binding");
                            channel.queue().unbind("q", "x", "rk", &same2)
                                .await.expect("remove retained explicit route");

                            for (name, route) in [("", ""), ("q", "q")] {
                                channel.queue().bind("", "x", "", &args2)
                                    .await.expect("queue-name routing");
                                channel.queue().bind("q", "x", "q", &args2)
                                    .await.expect("literal queue-name route");
                                channel.queue().unbind(name, "x", route, &same2)
                                    .await.expect("remove both current routing aliases");
                                channel.queue().bind("q", "x", "", &args2)
                                    .await.expect("literal empty routing");
                                channel.queue().bind("q", "x", "rk", &args1)
                                    .await.expect("both aliases released their capacity");
                                channel.queue().unbind("q", "x", "rk", &same1)
                                    .await.expect("remove routing capacity probe");
                                channel.queue().unbind("q", "x", "", &same2)
                                    .await.expect("remove literal empty route");
                            }
                            channel.queue().bind("", "x", "", &args2)
                                .await.expect("distinct queue-name routing");
                            channel.queue().bind("q", "x", "", &args2)
                                .await.expect("distinct literal empty routing");
                            channel.queue().unbind("q", "x", "", &same2)
                                .await.expect("remove only literal empty routing");
                            channel.queue().bind("q", "x", "", &args2)
                                .await.expect("restore literal empty routing");
                            channel.queue().purge("q").await.err().expect("disconnect after bindings");
                            conn.observe().retired(target.epoch()).await.expect("first retirement");
                            let ready = conn.observe().ready().await.expect("complete binding replay");
                            conn.control().close(ready, 200, "done").await.expect("close");
                        })).expect("fiber");
                    },
                );
            broker.finish().expect("binding broker").expect("binding protocol");
        },
    )
    .expect("binding broker");
}

#[test]
fn selects_current_binding() {
    AcceptScript::with(
        |acceptor| {
            for replay in [false, true] {
                let mut stream = TUNE.accept(acceptor, 10)?;
                Peer::new(&mut stream).open_channel(1)?;
                if replay {
                    for _ in 0..2 {
                        let request = Method::receive(&mut stream, 1, 50, 10)?;
                        Method::declared(&mut stream, 1, short(request.payload(), 6)?.0)?;
                    }
                } else {
                    for (name, passive) in [("q", false), ("p", false), ("q", true)] {
                        let request = Method::receive(&mut stream, 1, 50, 10)?;
                        let (actual, flags) = short(request.payload(), 6)?;
                        assert_eq!(actual, name);
                        assert_eq!(request.payload()[flags] & 1, u8::from(passive));
                        Method::declared(&mut stream, 1, name)?;
                    }
                }
                Method::read(&mut stream)?.bind(if replay { "q" } else { "" }, "rk")?;
                Method::write(&mut stream, 1, 50, 21, &[])?;
                if replay {
                    Peer::new(&mut stream).close()?;
                } else {
                    Peer::new(&mut stream).purge(1, "q")?;
                }
            }
            Ok::<_, Error>(())
        },
        |broker| {
            let topology = Topology::default().queues(2).routes(1).identities(1);
            Endpoint::capacity(broker.addr(), Capacity::default().topology(topology))
                .expect("config")
                .check::<timing::Throughput>(Policy::CLIENT, |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let target = conn.observe().ready().await.expect("first ready");
                        let channel = conn.channels().open_in(target, 1).await.expect("channel");
                        let args = Table::new();
                        let queues = Queue(&args);
                        for name in ["q", "p"] {
                            channel.queue().declare(queues.declare(name)).await.expect("declare");
                        }
                        channel.queue().inspect(queues.inspect("q")).await.expect("inspect");
                        channel.queue().bind("", "x", "rk", &args).await.expect("bind");
                        channel.queue().purge("q").await.err().expect("disconnect fence");
                        conn.observe().retired(target.epoch()).await.expect("retired");
                        let ready = conn.observe().ready().await.expect("recovered");
                        conn.control().close(ready, 200, "done").await.expect("close");
                    }))
                    .expect("fiber");
                });
            broker
                .finish()
                .expect("passive broker")
                .expect("passive protocol");
        },
    )
    .expect("passive broker");
}

#[test]
fn replays_external_current() {
    AcceptScript::with(
        |acceptor| {
            for replay in [false, true] {
                let mut stream = TUNE.accept(acceptor, 10)?;
                Peer::new(&mut stream).open_channel(1)?;
                if !replay {
                    let inspect = Method::receive(&mut stream, 1, 50, 10)?;
                    let (name, flags) = short(inspect.payload(), 6)?;
                    assert_eq!(name, "external");
                    assert_eq!(inspect.payload()[flags] & 1, 1);
                    Method::declared(&mut stream, 1, "external")?;
                }
                let name = if replay { "external" } else { "" };
                Method::read(&mut stream)?.bind(name, name)?;
                Method::write(&mut stream, 1, 50, 21, &[])?;
                Method::read(&mut stream)?.consume(name, "c")?;
                Method::write(&mut stream, 1, 60, 21, b"\x01c")?;
                Peer::new(&mut stream).purge(1, name)?;
                if replay {
                    Method::write(&mut stream, 1, 50, 31, &[0; 4])?;
                    let inspect = Method::receive(&mut stream, 1, 50, 10)?;
                    assert_eq!(short(inspect.payload(), 6)?.0, "external");
                    Method::declared(&mut stream, 1, "external")?;
                    Peer::new(&mut stream).purge(1, "")?;
                    Method::write(&mut stream, 1, 50, 31, &[0; 4])?;
                    Peer::new(&mut stream).close()?;
                }
            }
            Ok::<_, Error>(())
        },
        |broker| {
            let topology = Topology::default().queues(1).routes(1).identities(1);
            Endpoint::capacity(broker.addr(), Capacity::default().topology(topology))
                .expect("config")
                .check::<timing::Throughput>(Policy::CLIENT, |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let target = conn.observe().ready().await.expect("ready");
                        let channel = conn.channels().open_in(target, 1).await.expect("channel");
                        let args = Table::new();
                        let queues = Queue(&args);
                        channel.queue().inspect(queues.inspect("external")).await.expect("inspect");
                        channel.queue().bind("", "x", "", &args).await.expect("bind");
                        let consumer = channel.basic().consume(basic::Consume {
                            queue: "",
                            consumer_tag: "c",
                            no_local: false,
                            ack: ack::Manual,
                            exclusive: false,
                            arguments: &args,
                        }).await.expect("consume");
                        channel.queue().purge("").await.err().expect("disconnect fence");
                        conn.observe().retired(target.epoch()).await.expect("retired");
                        let ready = conn.observe().ready().await.expect("recovered");
                        let channel = channel.into_auto();
                        channel.queue().purge("").await.expect("named current purge");
                        channel.queue().inspect(queues.inspect("")).await.expect("inspect current");
                        channel.queue().purge("").await.expect("live current purge");
                        conn.control().close(ready, 200, "done").await.expect("close");
                        drop(consumer);
                    }))
                    .expect("fiber");
                });
            broker
                .finish()
                .expect("external broker")
                .expect("external protocol");
        },
    )
    .expect("external broker");
}
