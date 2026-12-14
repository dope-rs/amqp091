use dope::manifold::timing;
use dope_amqp091::message::ack::Disposition;
use dope_amqp091::message::field::Table;
use dope_test::harness::peer::AcceptScript;

use crate::common::amqp::Peer;
use crate::common::amqp::app::Endpoint;
use crate::common::amqp::wire::{self, Frame, Method};
use crate::common::basic::{POLICY, delivery};
use crate::common::cancel::{Binding, TUNE};
use crate::common::client::check_no_frame;

#[test]
fn is_terminal() {
    const ROOT: Binding = Binding(1, "server-root");

    AcceptScript::with(
        |broker| {
            let mut first = TUNE.accept(broker, 10).expect("first connection");
            Peer::new(&mut first).open_channel(1).expect("first channel");
            ROOT.accept(&mut first).expect("first consume");
            Method::receive(&mut first, 1, 50, 30).expect("delivery barrier");
            first
                .write_all(&Frame::delivery(1, ROOT.1, 1, b'y').expect("delivery"))
                .expect("queued basic.deliver");
            ROOT.send(&mut first, 30, &[1]).expect("server cancel");
            first
                .write_all(&Frame::delivery(1, ROOT.1, 2, b'x').expect("delivery"))
                .expect("late basic.deliver");
            Method::write(&mut first, 1, 50, 31, &[0; 4]).expect("delivery barrier reply");
            let ack = Method::receive(&mut first, 1, 60, 80).expect("queued delivery settlement");
            assert_eq!(&ack.1[4..], &[0, 0, 0, 0, 0, 0, 0, 1, 0]);
            Method::receive(&mut first, 1, 50, 30).expect("terminal consumer purge");
            Method::write(&mut first, 1, 50, 31, &[0; 4]).expect("terminal consumer reply");
            check_no_frame(&first, "server cancel reply or duplicate client cancel")
                .expect("no extra cancel");
            drop(first);

            let mut second = TUNE.accept(broker, 10).expect("recovered connection");
            Peer::new(&mut second).open_channel(1).expect("replayed channel");
            Method::receive(&mut second, 1, 50, 30).expect("canceled consumer replayed");
            Method::write(&mut second, 1, 50, 31, &[0; 4]).expect("post-replay reply");
            ROOT.accept(&mut second).expect("replacement consume");
            Method::read(&mut second).expect("client cancel").check_cancel(1, ROOT.1).expect("tag");
            ROOT.send(&mut second, 30, &[0]).expect("crossing server cancellation");
            let reply = Method::receive(&mut second, 1, 60, 31).expect("client basic.cancel-ok");
            assert_eq!(wire::short(&reply.1, 4).expect("tag"), (ROOT.1, reply.1.len()));
            ROOT.send(&mut second, 31, &[]).expect("replacement cancel-ok");
            Binding::retire(&mut second).expect("retirement after cancel-ok");
        },
        |broker| {
            Endpoint::capacity(broker.addr(), delivery::capacity(1, 1, 1, 1, 2))
                .expect("config")
                .check::<timing::Throughput>(POLICY, |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let target = conn.observe().ready().await.expect("first ready");
                        let channel = conn.channels().open_in(target, 1).await.expect("first channel");
                        let args = Table::new();
                        let mut consumer = channel.basic().consume(ROOT.request(&args)).await.expect("consume");
                        let channel = channel.into_auto();
                        channel.queue().purge("queued").await.expect("delivery barrier");
                        let queued = consumer.recv().await.expect("delivery").expect("queued message");
                        assert!(queued.body() == b"y"[..]);
                        queued.settle(Disposition::Ack).await.expect("ack");
                        assert!(consumer.recv().await.expect("server cancellation").is_none());
                        drop(consumer);
                        channel.queue().purge("terminal").await.expect("terminal consumer reply");
                        conn.observe().retired(target.epoch()).await.expect("first retirement");
                        let replay = conn.observe().ready().await.expect("topology replay");
                        channel.queue().purge("replayed").await.expect("no consumer replay");
                        let next = channel.basic().consume(ROOT.request(&args)).await
                            .expect("replacement consumer capacity");
                        drop(next);
                        conn.observe().retired(replay.epoch()).await.expect("replacement cancellation retired");
                    })).expect("server cancellation drive");
                });
            broker.finish().expect("server cancellation broker");
        },
    )
    .expect("server cancellation broker");
}
