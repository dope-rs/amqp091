use crate::common::amqp::{
    Error, Peer,
    app::{Endpoint, Policy},
    wire::{Method, short},
};
use crate::common::client::TUNE;
use crate::common::recovery::broker::Queue;
use dope::manifold::timing;
use dope_amqp091::config::{Capacity, Topology};
use dope_amqp091::message::{ack, field::Table};
use dope_amqp091_fiber::channel::basic;
use dope_test::harness::peer::AcceptScript;

#[test]
fn keeps_queue_identities() {
    AcceptScript::with(
        |acceptor| {
            let names = [
                ("old-a", "new-a", "consumer-a"),
                ("old-b", "new-b", "consumer-b"),
            ];
            let mut first = TUNE.accept(acceptor, 10)?;
            Peer::new(&mut first).open_channel(1)?;
            for &(old, _, tag) in &names {
                let declare = Method::receive(&mut first, 1, 50, 10)?;
                assert_eq!(short(declare.payload(), 6)?.0, "");
                Method::declared(&mut first, 1, old)?;
                Method::read(&mut first)?.bind("", "")?;
                Method::write(&mut first, 1, 50, 21, &[])?;
                Method::read(&mut first)?.consume("", tag)?;
                Method::write_parts(&mut first, 1, 60, 21, &[b"\x0a", tag.as_bytes()])?;
            }
            drop(first);

            let mut second = TUNE.accept(acceptor, 10)?;
            Peer::new(&mut second).open_channel(1)?;
            for &(_, new, _) in &names {
                let declare = Method::receive(&mut second, 1, 50, 10)?;
                assert_eq!(short(declare.payload(), 6)?.0, "");
                Method::declared(&mut second, 1, new)?;
            }
            for &(_, new, _) in &names {
                Method::read(&mut second)?.bind(new, new)?;
                Method::write(&mut second, 1, 50, 21, &[])?;
            }
            for &(_, new, tag) in &names {
                Method::read(&mut second)?.consume(new, tag)?;
                Method::write_parts(&mut second, 1, 60, 21, &[b"\x0a", tag.as_bytes()])?;
            }
            Peer::new(&mut second).close()
        },
        |broker| {
            let capacity = Capacity::default().topology(Topology::default().identities(2));
            Endpoint::capacity(broker.addr(), capacity)
                .expect("config")
                .check::<timing::Throughput>(Policy::CLIENT, |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let target = conn.observe().ready().await.expect("first ready");
                        let channel = conn.channels().open_in(target, 1).await.expect("open");
                        let args = Table::new();
                        let request = basic::Consume {
                            queue: "",
                            consumer_tag: "consumer-a",
                            no_local: false,
                            ack: ack::Manual,
                            exclusive: false,
                            arguments: &args,
                        };
                        let queues = Queue(&args);
                        channel.queue().declare(queues.anonymous()).await.expect("first queue");
                        channel.queue().bind("", "x", "", &args).await.expect("first binding");
                        let first = channel.basic().consume(basic::Consume { ..request })
                            .await.expect("first consumer");
                        channel.queue().declare(queues.anonymous()).await.expect("second queue");
                        channel.queue().bind("", "x", "", &args).await.expect("second binding");
                        let second = channel.basic().consume(basic::Consume {
                            consumer_tag: "consumer-b", ..request
                        }).await.expect("second consumer");
                        conn.observe().retired(target.epoch()).await.expect("first retirement");
                        let ready = conn.observe().ready().await.expect("recovered ready");
                        conn.control().close(ready, 200, "done").await.expect("close");
                        drop(first);
                        drop(second);
                    }))
                    .expect("fiber");
                });
            broker
                .finish()
                .expect("identity broker")
                .expect("identity protocol");
        },
    )
    .expect("identity broker");
}

#[test]
fn restores_checked_slot() {
    AcceptScript::with(
        |acceptor| {
            for cycle in 1..=3 {
                let mut stream = TUNE.accept(acceptor, 10)?;
                Peer::new(&mut stream).open_channel(1)?;
                let declare = Method::receive(&mut stream, 1, 50, 10)?;
                assert_eq!(short(declare.payload(), 6)?.0, "");
                if cycle == 2 {
                    continue;
                }
                let (name, key) = if cycle == 1 { ("old", "") } else { ("new", "new") };
                Method::declared(&mut stream, 1, name)?;
                Method::read(&mut stream)?.bind(key, key)?;
                Method::write(&mut stream, 1, 50, 21, &[])?;
                if cycle == 1 {
                    Method::receive(&mut stream, 1, 50, 30)?;
                } else {
                    Peer::new(&mut stream).close()?;
                }
            }
            Ok::<_, Error>(())
        },
        |broker| {
            let capacity = Capacity::default().topology(Topology::default().identities(1));
            Endpoint::capacity(broker.addr(), capacity).expect("config").check::<timing::Throughput>(
                Policy::CLIENT,
                |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let target = conn.observe().ready().await.expect("first ready");
                        let channel = conn.channels().open_in(target, 1).await.expect("open");
                        let args = Table::new();
                        channel.queue().declare(Queue(&args).anonymous()).await.expect("anonymous queue");
                        channel.queue().bind("", "x", "", &args).await.expect("current binding");
                        channel.queue().purge("").await.err().expect("disconnect after committed binding");
                        conn.observe().retired(target.epoch()).await.expect("first retirement");
                        let ready = conn.observe().ready().await.expect("recovered ready");
                        conn.control().close(ready, 200, "done").await.expect("close");
                    })).expect("fiber");
                },
            );
            broker.finish().expect("rollback broker").expect("rollback protocol");
        },
    )
    .expect("rollback broker");
}
