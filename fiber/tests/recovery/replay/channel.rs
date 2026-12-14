use crate::common::amqp::app::{Endpoint, Policy};
use crate::common::amqp::wire::{Frame, Method, short};
use crate::common::amqp::{Error, Peer};
use crate::common::basic::delivery;
use crate::common::recovery::TUNE;
use crate::common::recovery::broker::{Delivery, Queue, open_named};
use dope::manifold::timing;
use dope_amqp091::config;
use dope_amqp091::message::ack::{self, Disposition};
use dope_amqp091::message::field::Table;
use dope_amqp091_fiber::channel::queue;
use dope_fiber::task::PollFn;
use dope_test::harness::peer::{AcceptScript, Stream};
use std::task::Poll;
use std::time::Duration;

fn close(mut stream: &Stream<'_>, code: u16, text: &str, method: u16) -> Result<(), Error> {
    stream.write_all(&Frame::close(1, code, text, 50, method)?)?;
    Method::receive(&mut stream, 1, 20, 41)?;
    assert_eq!(
        stream.read(&mut [0])?,
        0,
        "retirement after Channel.CloseOk"
    );
    Ok(())
}

#[test]
fn replays_consumer() {
    for tracked in [false, true] {
        AcceptScript::with(
            move |broker| -> Result<(), Error> {
                for replay in [false, true] {
                    let mut stream = broker.accept()?;
                    stream.read_wait(Some(Duration::from_secs(10)))?;
                    if tracked {
                        stream.write_wait(Some(Duration::from_secs(10)))?;
                    }
                    Peer::new(&mut stream).open(TUNE)?;
                    if tracked {
                        open_named(&stream, 1, "q", "tag")?;
                    } else {
                        Peer::new(&mut stream).open_channel(1)?;
                        delivery::accept::<ack::Manual>(&mut stream, 1, "q", "tag")?;
                    }
                    if replay {
                        stream.write_all(&Delivery::tagged(1, &[])?)?;
                        Method::receive(&mut stream, 1, 60, 80)?;
                        Peer::new(&mut stream).close()?;
                    } else {
                        Method::receive(&mut stream, 1, 50, 30)?;
                        close(&stream, 404, "queue disappeared", if tracked { 10 } else { 30 })?;
                    }
                }
                Ok(())
            },
            |broker| {
                Endpoint::guest(broker.addr()).expect("endpoint")
                    .check::<timing::Throughput>(Policy::recovery(16), |rt| {
                        let conn = rt.connection();
                        rt.block_on(dope_fiber::fiber!('_ => async move {
                            let target = conn.observe().ready().await.expect("initial ready");
                            let channel = conn.channels().open_in(target, 1).await.expect("channel");
                            let args = Table::new();
                            if tracked {
                                channel.queue().declare(Queue(&args).declare("q")).await.expect("queue");
                            }
                            let mut input = channel.basic()
                                .consume(delivery::consume("q", "tag", ack::Manual, &args))
                                .await.expect("consumer");
                            let error = channel.queue().purge("q").await.err().expect("remote close");
                            if tracked {
                                drop(error);
                            } else {
                                assert_eq!(error.error().server_code(), Some(404));
                            }
                            conn.observe().retired(target.epoch()).await.expect("retired");
                            let ready = conn.observe().ready().await.expect("recovered");
                            if tracked {
                                PollFn::new(|context| {
                                    let view = conn.observe().read(context.region_token());
                                    let cause = view.last_exit().expect("retained Channel.Close");
                                    assert_eq!(cause.generation(), 1);
                                    assert_eq!(cause.error().server_code(), Some(404));
                                    Poll::Ready(())
                                }).await;
                            }
                            let item = input.recv().await.expect("receive").expect("delivery");
                            item.settle(Disposition::Ack).await.expect("recovered ACK");
                            conn.control().close(ready, 200, "done").await.expect("close");
                        })).expect("consumer drive");
                    });
                broker.finish().expect("join").expect("broker");
            },
        )
        .expect("scripted broker");
    }
}

#[test]
fn replays_pending_queue() {
    AcceptScript::with(
        |broker| -> Result<(), Error> {
            for epoch in 1..=3 {
                let mut stream = TUNE.accept(broker, 10)?;
                Peer::new(&mut stream).open_channel(1)?;
                let request = Method::receive(&mut stream, 1, 50, 10)?;
                assert_eq!(short(request.payload(), 6)?.0, "");
                match epoch {
                    1 => {
                        Method::declared(&mut stream, 1, "old")?;
                        Method::receive(&mut stream, 1, 50, 30)?;
                    }
                    2 => close(&stream, 404, "queue disappeared", 10)?,
                    _ => {
                        Method::declared(&mut stream, 1, "new")?;
                        Peer::new(&mut stream).close()?;
                    }
                }
            }
            Ok(())
        },
        |broker| {
            let topology = config::Topology::default().queues(1).identities(1);
            Endpoint::capacity(
                broker.addr(),
                config::Capacity::default().topology(topology),
            )
            .expect("capacity")
            .check::<timing::Throughput>(Policy::recovery(16), |rt| {
                let conn = rt.connection();
                rt.block_on(dope_fiber::fiber!('_ => async move {
                    let target = conn.observe().ready().await.expect("initial ready");
                    let channel = conn.channels().open_in(target, 1).await.expect("channel");
                    let args = Table::new();
                    channel.queue().declare(queue::Declare {
                        exclusive: true, ..Queue(&args).declare("")
                    }).await.expect("anonymous queue");
                    assert!(channel.queue().purge("old").await.is_err());
                    conn.observe().retired(target.epoch()).await.expect("first retirement");
                    let target = conn.observe().ready().await.expect("recovered ready");
                    PollFn::new(|context| {
                        let view = conn.observe().read(context.region_token());
                        assert_eq!(view.ready_cycle(), Some(3));
                        let cause = view.last_exit().expect("pending refresh close");
                        assert_eq!(cause.generation(), 2);
                        assert_eq!(cause.error().server_code(), Some(404));
                        Poll::Ready(())
                    }).await;
                    conn.control().close(target, 200, "done").await.expect("connection close");
                }))
                .expect("queue drive");
            });
            broker.finish().expect("join").expect("broker");
        },
    )
    .expect("scripted broker");
}

#[test]
fn preserves_fatal_close() {
    for (code, text) in [
        (403, "access refused"),
        (405, "resource locked"),
        (406, "declaration mismatch"),
        (599, "unrecognized channel failure"),
    ] {
        AcceptScript::with(
            move |broker| {
                let mut stream = TUNE.accept(broker, 10)?;
                Peer::new(&mut stream).open_channel(1)?;
                Method::receive(&mut stream, 1, 50, 30)?;
                close(&stream, code, text, 10)
            },
            |broker| {
                Endpoint::guest(broker.addr()).expect("endpoint")
                    .check::<timing::Throughput>(Policy::recovery(16), |rt| {
                        let conn = rt.connection();
                        rt.block_on(dope_fiber::fiber!('_ => async move {
                            let target = conn.observe().ready().await.expect("ready");
                            let channel = conn.channels().open_in(target, 1).await.expect("channel");
                            assert!(channel.queue().purge("").await.is_err());
                            conn.observe().retired(target.epoch()).await.expect("retired");
                            let cause = conn.observe().ready().await.err().expect("terminal close");
                            assert_eq!(cause.error().server_code(), Some(code));
                        })).expect("terminal close drive");
                    });
                broker.finish().expect("join").expect("broker");
            },
        )
        .expect("scripted broker");
    }
}
