use crate::common::Yield;
use crate::common::amqp::app::{Endpoint, Policy};
use crate::common::amqp::wire::{Method, short};
use crate::common::amqp::{Error, Peer};
use crate::common::basic::delivery;
use crate::common::recovery::TUNE;
use crate::common::recovery::broker::{Delivery, Queue};
use dope::manifold::timing;
use dope_amqp091::message::ack::{self, Disposition};
use dope_amqp091::message::field::Table;
use dope_amqp091::{config, failure};
use dope_amqp091_fiber::channel::basic;
use dope_test::harness::peer::AcceptScript;

#[test]
fn follows_active_queue() {
    AcceptScript::with(
        |broker| -> Result<(), Error> {
            for (epoch, name) in (1..).zip(["q1", "q2", "q3"]) {
                let mut stream = TUNE.accept(broker, 10)?;
                Peer::new(&mut stream).open_channel(1)?;
                let decl = Method::receive(&mut stream, 1, 50, 10)?;
                assert_eq!(short(decl.payload(), 6)?.0, "");
                let reply = Queue::reply(1, name, 0, 1)?;
                stream.write_all(&reply)?;
                let sub = Method::receive(&mut stream, 1, 60, 20)?;
                assert_eq!(short(sub.payload(), 6)?.0, name);
                delivery::reply(&mut stream, 1, 21, "tag", &[])?;

                if epoch == 2 {
                    stream.write_all(&Delivery::tagged(1, &[])?)?;
                    Method::receive(&mut stream, 1, 60, 80)?;
                }
                let query = Method::receive(&mut stream, 1, 50, 10)?;
                let (actual, flags) = short(query.payload(), 6)?;
                assert_eq!(actual, name);
                if epoch == 1 {
                    continue;
                }
                assert_ne!(query.payload()[flags] & 1, 0, "inspect must be passive");
                stream.write_all(&reply)?;
                if epoch == 2 {
                    Method::receive(&mut stream, 1, 50, 30)?;
                } else {
                    Peer::new(&mut stream).close()?;
                }
            }
            Ok(())
        },
        |broker| {
            let topology = config::Topology::default().queues(1).identities(2);
            Endpoint::capacity(broker.addr(), config::Capacity::default().topology(topology))
                .expect("capacity")
                .check::<timing::Throughput>(Policy::recovery(16), |rt| {
                    let conn = rt.connection();
                    let run = dope_fiber::fiber!('_ => async move {
                        let target = conn.observe().ready().await.expect("ready");
                        let chan = conn.channels().open_in(target, 1).await.expect("channel");
                        let args = Table::new();
                        let queues = Queue(&args);
                        let decl = chan.queue().declare(queues.anonymous()).await.expect("server queue");
                        assert_eq!(decl.queue.as_ref(), "q1");
                        let mut sub = chan.basic().consume(basic::Consume {
                            exclusive: true,
                            ..delivery::consume(decl.queue.as_ref(), "tag", ack::Manual, &args)
                        }).await.expect("consumer");
                        let initial = Box::<str>::from(decl.queue.as_ref());
                        drop(decl);
                        let chan = chan.into_auto();
                        let error = chan.in_ready(target).queue().inspect(queues.temporary(&initial))
                            .await.err().expect("in-flight fence must fail on retirement");
                        match &error {
                            failure::Runtime::Terminal(cause) => assert_eq!(cause.generation(), 1),
                            failure::Runtime::Local(cause) => std::assert_matches!(cause, failure::Error::Closed),
                        }
                        drop(error);
                        conn.observe().retired(target.epoch()).await.expect("first retirement");
                        let current = conn.observe().ready().await.expect("second ready");
                        let error = chan.in_ready(target).queue().inspect(queues.temporary(&initial))
                            .await.err().expect("retired fence cannot reach recovered transport");
                        std::assert_matches!(error.error(), failure::Error::Closed);
                        drop(error);
                        let snap = loop {
                            let snap = sub.snapshot().await.expect("consumer snapshot");
                            if snap.buffered_deliveries == 1 {
                                break snap;
                            }
                            Yield::new().await;
                        };
                        assert_eq!(snap.generation, 2);
                        assert_eq!(snap.queue.as_ref(), "q2");
                        drop(snap);

                        let item = sub.recv().await.expect("receive").expect("delivery");
                        let written = item.settle(Disposition::Ack).written().await.expect("generation-bound ACK");
                        assert_eq!(written.disposition(), Disposition::Ack);
                        let prior = sub.snapshot().await.expect("pre-fence snapshot");
                        assert_eq!(prior.buffered_deliveries, 0);
                        let name = Box::<str>::from(prior.queue.as_ref());
                        drop(prior);
                        let fence = chan.in_ready(current).queue().inspect(queues.temporary(&name))
                            .await.expect("same-channel settlement fence")
                            .confirm(&sub, current).expect("confirmed");
                        assert_eq!(fence.messages(), 0);
                        assert!(chan.in_ready(current).queue().purge(&name).await.is_err());
                        conn.observe().retired(current.epoch()).await.expect("second retirement");
                        let current = conn.observe().ready().await.expect("third ready");
                        let next = sub.snapshot().await.expect("third snapshot");
                        assert_eq!(next.generation, 3);
                        assert_eq!(next.queue.as_ref(), "q3");
                        assert_eq!(initial.as_ref(), "q1");
                        let name = Box::<str>::from(next.queue.as_ref());
                        drop(next);
                        let fence = chan.in_ready(current).queue().inspect(queues.temporary(&name))
                            .await.expect("third same-channel fence");
                        assert_eq!(fence.message_count, 0);
                        let error = fence.confirm(&sub, target).err().expect("stale epoch");
                        std::assert_matches!(error.error(), failure::Error::Closed);
                        conn.control().close(current, 200, "done").await.expect("close");
                    });
                    rt.block_on(run).expect("active queue drive");
                });
            broker.finish().expect("join").expect("broker");
        },
    )
    .expect("scripted broker");
}
