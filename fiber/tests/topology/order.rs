use crate::common::amqp::{
    Error, Peer,
    app::{Endpoint, Policy},
    wire::Method,
};
use crate::common::client::TUNE;
use crate::common::recovery::broker::Queue;
use dope::manifold::timing;
use dope_amqp091::message::{ack, field::Table};
use dope_amqp091_fiber::channel::basic;
use dope_test::harness::peer::AcceptScript;

#[test]
fn replays_dependency_first() {
    AcceptScript::with(
        |acceptor| {
            for replay in [false, true] {
                let mut stream = TUNE.accept(acceptor, 10)?;
                let channel = if replay {
                    Peer::new(&mut stream).reopen_pair()?;
                    let declare = Method::read(&mut stream)?;
                    let id = declare.channel();
                    assert!(matches!(id, 1 | 2));
                    declare.check(id, 50, 10)?;
                    id
                } else {
                    for id in [1, 2] {
                        Peer::new(&mut stream).open_channel(id)?;
                    }
                    Method::receive(&mut stream, 2, 50, 10)?;
                    2
                };
                Method::declared(&mut stream, channel, "shared")?;
                Method::read(&mut stream)?.consume("shared", "cross-channel")?;
                Method::write(&mut stream, 1, 60, 21, b"\x0dcross-channel")?;
                if replay {
                    Peer::new(&mut stream).close()?;
                }
            }
            Ok::<_, Error>(())
        },
        |broker| {
            Endpoint::guest(broker.addr()).expect("config").check::<timing::Throughput>(
                Policy::CLIENT,
                |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let target = conn.observe().ready().await.expect("first ready");
                        let source = conn.channels().open_in(target, 1).await.expect("consumer channel");
                        let resource = conn.channels().open_in(target, 2).await.expect("resource channel");
                        let args = Table::new();
                        resource.queue().declare(Queue(&args).declare("shared"))
                            .await.expect("queue declare");
                        let sub = source.basic().consume(basic::Consume {
                            queue: "shared",
                            consumer_tag: "cross-channel",
                            no_local: false,
                            ack: ack::Manual,
                            exclusive: false,
                            arguments: &args,
                        }).await.expect("consumer");
                        conn.observe().retired(target.epoch()).await.expect("first retirement");
                        let ready = conn.observe().ready().await.expect("complete replay");
                        conn.control().close(ready, 200, "done").await.expect("close");
                        drop(sub);
                    })).expect("fiber");
                },
            );
            broker.finish().expect("dependency broker").expect("dependency protocol");
        },
    )
    .expect("dependency broker");
}
