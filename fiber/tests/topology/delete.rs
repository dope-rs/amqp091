use crate::common::amqp::{
    Peer,
    app::{Endpoint, Policy},
    wire::{Method, short},
};
use crate::common::client::TUNE;
use crate::common::recovery::broker::Queue;
use dope::manifold::timing;
use dope_amqp091::failure;
use dope_amqp091::message::{ack, field::Table};
use dope_amqp091_fiber::channel::basic;
use dope_test::harness::peer::AcceptScript;

#[test]
fn prevents_replay() {
    AcceptScript::with(
        |acceptor| {
            let mut first = TUNE.accept(acceptor, 10)?;
            Peer::new(&mut first).open_channel(1)?;
            for (request, name) in [(20, "external"), (40, "external"), (40, "")] {
                let method = Method::receive(&mut first, 1, 50, request)?;
                assert_eq!(short(method.payload(), 6)?.0, name);
                let args: &[u8] = if request == 40 { &[0; 4] } else { &[] };
                Method::write(&mut first, 1, 50, request + 1, args)?;
            }
            Method::read(&mut first)?.consume("shared", "name-only")?;
            Method::write(&mut first, 1, 60, 21, b"\x09name-only")?;
            Method::receive(&mut first, 1, 50, 10)?;
            Method::declared(&mut first, 1, "shared")?;
            Method::read(&mut first)?.consume("shared", "deleted-queue")?;
            Method::write(&mut first, 1, 60, 21, b"\x0ddeleted-queue")?;
            Peer::new(&mut first).open_channel(2)?;
            Method::receive(&mut first, 2, 50, 40)?;
            Method::write(&mut first, 2, 50, 41, &[0; 4])?;
            drop(first);

            let mut second = TUNE.accept(acceptor, 10)?;
            Peer::new(&mut second).reopen_pair()?;
            Peer::new(&mut second).purge(1, "shared")?;
            Method::write_parts(&mut second, 1, 20, 40, &[
                &404_u16.to_be_bytes(),
                b"\x0emissing shared",
                &50_u16.to_be_bytes(),
                &30_u16.to_be_bytes(),
            ])?;
            Method::read(&mut second)?.check(1, 20, 41)
        },
        |broker| {
            Endpoint::guest(broker.addr()).expect("config").check::<timing::Throughput>(
                Policy::CLIENT,
                |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let target = conn.observe().ready().await.expect("first ready");
                        let first = conn.channels().open_in(target, 1).await.expect("first channel");
                        let args = Table::new();
                        first.queue().bind("external", "amq.direct", "rk", &args)
                            .await.expect("external queue binding");
                        for name in ["external", ""] {
                            first.queue().delete(name, false, false).await.expect("delete");
                        }
                        let request = basic::Consume {
                            queue: "shared",
                            consumer_tag: "deleted-queue",
                            no_local: false,
                            ack: ack::Manual,
                            exclusive: false,
                            arguments: &args,
                        };
                        let named = first.basic().consume(basic::Consume {
                            consumer_tag: "name-only",
                            ..request
                        }).await.expect("name-only consumer");
                        first.queue().declare(Queue(&args).declare("shared")).await.expect("queue declare");
                        let consumer = first.basic().consume(request).await.expect("consumer");
                        let second = conn.channels().open_in(target, 2).await.expect("second channel");
                        second.queue().delete("shared", false, false).await.expect("cross-channel delete");
                        conn.observe().retired(target.epoch()).await.expect("first retirement");
                        conn.observe().ready().await.expect("complete replay");
                        let error = first.into_auto().queue().purge("").await
                            .err().expect("deleted current queue");
                        assert!(matches!(error.error(), failure::Error::Server {
                            reply_code: 404, reply_text, class_id: 50, method_id: 30,
                        } if reply_text.as_ref() == "missing shared"));
                        drop((named, consumer));
                    })).expect("fiber");
                },
            );
            broker.finish().expect("delete broker").expect("delete protocol");
        },
    )
    .expect("delete broker");
}
