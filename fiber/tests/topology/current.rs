use crate::common::amqp::{
    Error, Peer, Tune,
    app::{Endpoint, Policy},
    wire::{Method, short},
};
use crate::common::client::TUNE;
use crate::common::recovery::broker::Queue;
use dope::manifold::timing;
use dope_amqp091::message::{ack, field::Table};
use dope_amqp091::{config::Capacity, failure};
use dope_amqp091_fiber::channel::basic;
use dope_test::harness::peer::AcceptScript;

#[test]
fn restores_current_queue() {
    for mismatch in [false, true] {
        AcceptScript::with(
            move |acceptor| {
                let mut first = TUNE.accept(acceptor, 10)?;
                for channel in [1, 2] {
                    Peer::new(&mut first).open_channel(channel)?;
                }
                for (channel, name) in [(1, ""), (2, "amq.gen-first")] {
                    let request = Method::receive(&mut first, channel, 50, 10)?;
                    assert_eq!(short(request.payload(), 6)?.0, name);
                    Method::declared(&mut first, channel, "amq.gen-first")?;
                }
                drop(first);

                let mut second = TUNE.accept(acceptor, 10)?;
                Peer::new(&mut second).reopen_pair()?;
                let replay = Method::read(&mut second)?;
                let source = replay.channel();
                assert!(matches!(source, 1 | 2));
                replay.check(source, 50, 10)?;
                assert_eq!(short(replay.payload(), 6)?.0, "");
                Method::declared(&mut second, source, "amq.gen-second")?;

                let current = Method::receive(&mut second, 3 - source, 50, 10)?;
                let (name, offset) = short(current.payload(), 6)?;
                assert_eq!(name, "amq.gen-second");
                assert_eq!(&current.payload()[offset..], &[1, 0, 0, 0, 0]);
                let reply = if mismatch { "amq.gen-different" } else { "amq.gen-second" };
                Method::declared(&mut second, current.channel(), reply)?;
                if mismatch {
                    return Peer::new(&mut second).check_close(504);
                }
                for channel in [1, 2] {
                    Peer::new(&mut second).purge(channel, "")?;
                    Method::write(&mut second, channel, 50, 31, &[0; 4])?;
                }
                Ok(())
            },
            |broker| {
                Endpoint::guest(broker.addr()).expect("config").check::<timing::Throughput>(
                    Policy::CLIENT,
                    |rt| {
                        let conn = rt.connection();
                        rt.block_on(dope_fiber::fiber!('_ => async move {
                            let target = conn.observe().ready().await.expect("first ready");
                            let first = conn.channels().open_in(target, 1).await.expect("first channel");
                            let second = conn.channels().open_in(target, 2).await.expect("second channel");
                            let args = Table::new();
                            let queues = Queue(&args);
                            let declared = first.queue().declare(queues.anonymous())
                                .await.expect("server-named queue");
                            second.queue().inspect(queues.temporary(declared.queue.as_ref()))
                                .await.expect("inspect on second channel");
                            conn.observe().retired(target.epoch()).await.expect("first retirement");
                            let ready = conn.observe().ready().await;
                            if mismatch {
                                let error = ready.err().expect("mismatched current queue");
                                std::assert_matches!(
                                    error.error(),
                                    failure::Error::QueueName { expected, actual }
                                        if expected.as_ref() == "amq.gen-second"
                                            && actual.as_ref() == "amq.gen-different"
                                );
                                return;
                            }
                            ready.expect("restored current queues");
                            let first = first.into_auto();
                            let second = second.into_auto();
                            first.queue().purge("").await.expect("first current queue purge");
                            second.queue().purge("").await.expect("second current queue purge");
                        })).expect("fiber");
                    },
                );
                broker.finish().expect("current queue broker").expect("restore protocol");
            },
        )
        .expect("current queue broker");
    }
}

#[test]
fn keeps_no_current_queue() {
    AcceptScript::with(
        |acceptor| {
            for replay in [false, true] {
                let mut stream = Tune::new(1, 4096, 0).accept(acceptor, 10)?;
                Peer::new(&mut stream).open_channel(1)?;
                let declare = Method::receive(&mut stream, 1, 50, 10)?;
                assert_eq!(short(declare.payload(), 6)?.0, "q");
                Method::declared(&mut stream, 1, "q")?;
                Method::receive(&mut stream, 1, 20, 40)?;
                Method::write(&mut stream, 1, 20, 41, &[])?;
                Peer::new(&mut stream).open_channel(1)?;
                Peer::new(&mut stream).confirm(1)?;
                let qos = Method::receive(&mut stream, 1, 60, 10)?;
                assert_eq!(&qos.payload()[4..], &[0, 0, 0, 0, 0, 3, 0]);
                Method::write(&mut stream, 1, 60, 11, &[])?;
                Method::read(&mut stream)?.consume("q", "kept")?;
                Method::write(&mut stream, 1, 60, 21, b"\x04kept")?;
                if replay {
                    Peer::new(&mut stream).purge(1, "")?;
                    Method::write_parts(&mut stream, 1, 20, 40, &[
                        &404_u16.to_be_bytes(),
                        b"\x10no current queue",
                        &50_u16.to_be_bytes(),
                        &30_u16.to_be_bytes(),
                    ])?;
                    Method::receive(&mut stream, 1, 20, 41)?;
                }
            }
            Ok::<_, Error>(())
        },
        |broker| {
            Endpoint::capacity(broker.addr(), Capacity::default().channels(1))
                .expect("config")
                .check::<timing::Throughput>(
                Policy::CLIENT,
                |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let ready = conn.observe().ready().await.expect("first ready");
                        let creator = conn.channels().open(1).await.expect("creator channel");
                        let args = Table::new();
                        creator.queue().declare(Queue(&args).declare("q")).await.expect("queue declare");
                        creator.close(200, "reuse").await.expect("creator close");
                        let channel = conn.channels().open(1).await.expect("channel reuse");
                        let _confirms = channel.confirm().select().await.expect("confirm select");
                        channel.basic().qos(3).await.expect("qos");
                        let sub = channel.basic().consume(basic::Consume {
                            queue: "q",
                            consumer_tag: "kept",
                            no_local: false,
                            ack: ack::Manual,
                            exclusive: false,
                            arguments: &args,
                        }).await.expect("consumer");
                        conn.observe().retired(ready.epoch()).await.expect("first retirement");
                        conn.observe().ready().await.expect("recovered ready");
                        let error = channel.queue().purge("").await.err().expect("no current queue");
                        assert!(matches!(error.error(), failure::Error::Server {
                            reply_code: 404, reply_text, class_id: 50, method_id: 30,
                        } if reply_text.as_ref() == "no current queue"));
                        drop(sub);
                    })).expect("fiber");
                },
            );
            broker.finish().expect("no-current broker").expect("no-current protocol");
        },
    )
    .expect("no-current broker");
}
