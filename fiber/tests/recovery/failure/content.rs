use crate::common::amqp::app::{Endpoint, Policy};
use crate::common::amqp::wire::{Frame, Method};
use crate::common::amqp::{Error, Peer};
use crate::common::basic::{content_header, delivery};
use crate::common::recovery::TUNE;
use crate::common::recovery::broker::{Delivery, Queue, open_named};
use dope::manifold::timing;
use dope_amqp091::message::ack;
use dope_amqp091::message::field::Table;
use dope_amqp091::{config, failure};
use dope_test::harness::peer::{self, TcpScript};

#[test]
fn rejects_credit_cycle() {
    TcpScript::with(
        |stream| -> Result<(), Error> {
            TUNE.open(stream, 5)?;
            for channel in 1..=2 {
                open_named(stream, channel, "q", "tag")?;
            }
            Method::receive(stream, 2, 50, 30)?;
            let mut frames = Frame::deliver(1, "tag", 1)?;
            frames.extend_from_slice(&content_header(1, 3)?);
            frames.extend_from_slice(&Frame::deliver(2, "tag", 1)?);
            frames.extend_from_slice(&content_header(2, 4)?);
            frames.extend_from_slice(&Frame::try_encode(3, 1, b"abc")?);
            frames.extend_from_slice(&Frame::try_encode(3, 2, b"defg")?);
            stream.write_all(&frames)?;
            match stream.read(&mut [0]) {
                Ok(n) => assert_eq!(n, 0, "body credit cycle must retire transport"),
                Err(peer::Error::Syscall(error)) if error.is_reset() || error.is_aborted() => {}
                Err(error) => return Err(error.into()),
            }
            Ok(())
        },
        |broker| {
            let capacity = config::Capacity::default().body(config::Body::default().buffer(6));
            Endpoint::capacity(broker.addr(), capacity).expect("capacity")
                .shutdown(broker.completion()).check::<timing::Throughput>(
                    Policy::recovery(16), |rt| {
                        let conn = rt.connection();
                        rt.shutdown(dope_fiber::fiber!('_ => async move {
                            let ready = conn.observe().ready().await.expect("ready");
                            let args = Table::new();
                            let mut inputs = [None, None];
                            for (id, slot) in (1..).zip(&mut inputs) {
                                let channel = conn.channels().open_in(ready, id).await.expect("channel");
                                channel.queue().declare(Queue(&args).declare("q")).await.expect("queue");
                                *slot = Some(channel.basic()
                                    .consume(delivery::consume("q", "tag", ack::Manual, &args))
                                    .await.expect("consumer"));
                                if id == 2 {
                                    assert!(channel.queue().purge("q").await.is_err());
                                }
                            }
                            let input = inputs[1].as_mut().expect("second consumer");
                            let Err(error) = input.recv().await else {
                                panic!("partial bodies cannot free each other's credit");
                            };
                            let failure::Error::Capacity(failure::wire::Capacity::BodyBudget(credit)) = error.error() else {
                                panic!("body credit failure changed: {error:?}");
                            };
                            let (need, spare) = credit.into_parts();
                            assert_eq!((need.get(), spare), (4, 3));
                        })).expect("peer shutdown").expect("body credit drive");
                    },
                );
            broker.finish().expect("join").expect("broker");
        },
    ).expect("body credit peer");
}

#[test]
fn rejects_early_method() {
    TcpScript::with(
        |stream| {
            TUNE.open(stream, 5)?;
            Peer::new(stream).open_channel(1)?;
            Method::receive(stream, 1, 50, 30)?;
            stream.write_all(&Frame::deliver(1, "tag", 1)?)?;
            stream.write_all(&content_header(1, 10)?)?;
            stream.write_all(&Frame::try_encode(3, 1, b"12345")?)?;
            Method::write(stream, 1, 20, 20, &[1])?;
            Peer::new(stream).check_close(505)
        },
        |broker| {
            Endpoint::guest(broker.addr())
                .expect("endpoint")
                .check::<timing::Throughput>(Policy::recovery(16), |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let ready = conn.observe().ready().await.expect("ready");
                        let channel = conn.channels().open(1).await.expect("channel");
                        assert!(channel.queue().purge("").await.is_err());
                        conn.observe().retired(ready.epoch()).await.expect("retired");
                    }))
                    .expect("content violation drive");
                });
            broker.finish().expect("join").expect("broker");
        },
    )
    .expect("scripted broker");
}

#[test]
fn accepts_empty_fragment() {
    TcpScript::with(
        |stream| {
            Delivery::open_tagged(stream)?;
            stream.write_all(&Frame::deliver(1, "tag", 1)?)?;
            stream.write_all(&content_header(1, 5)?)?;
            stream.write_all(&Frame::try_encode(3, 1, &[])?)?;
            stream.write_all(&Frame::try_encode(3, 1, b"hello")?)?;
            Peer::new(stream).close()
        },
        |broker| {
            Endpoint::guest(broker.addr())
                .expect("endpoint")
                .check::<timing::Throughput>(Policy::recovery(16), |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let ready = conn.observe().ready().await.expect("ready");
                        let channel = conn.channels().open(1).await.expect("channel");
                        let args = Table::new();
                        channel.queue().declare(Queue(&args).declare("q")).await.expect("queue");
                        let mut input = channel.basic()
                            .consume(delivery::consume("q", "tag", ack::Manual, &args))
                            .await.expect("consumer");
                        let item = input.recv().await.expect("consumer active").expect("delivery");
                        assert!(item.body() == b"hello"[..]);
                        conn.control().close(ready, 200, "done").await.expect("close");
                        item.release();
                        drop(input);
                    }))
                    .expect("fragment drive");
                });
            broker.finish().expect("join").expect("broker");
        },
    )
    .expect("scripted broker");
}
