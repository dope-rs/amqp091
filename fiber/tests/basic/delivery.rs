use dope::manifold::timing;
use dope_amqp091::config;
use dope_amqp091::message::{ack, field::Table};
use dope_fiber::task::Race;
use dope_test::harness::peer::TcpScript;
use o3::base::Either;

use crate::common::Yield;
use crate::common::amqp::Peer;
use crate::common::amqp::app::Endpoint;
use crate::common::amqp::wire::{Frame, Method};
use crate::common::basic::{self, delivery, returned};

#[test]
fn interleaves_by_channel() {
    const FIRST_QUEUE: &str = "official-first-q";
    const FIRST_TAG: &str = "official-first-consumer";
    const SECOND_QUEUE: &str = "official-second-q";
    const SECOND_TAG: &str = "official-second-consumer";

    TcpScript::with(
        |stream| {
            Peer::new(stream).open(basic::TUNE).expect("handshake");
            let first = Peer::new(stream).channel().expect("first channel");
            let second = Peer::new(stream).channel().expect("second channel");
            assert_ne!(first, second);
            for (channel, queue, tag) in [
                (first, FIRST_QUEUE, FIRST_TAG),
                (second, SECOND_QUEUE, SECOND_TAG),
            ] {
                delivery::accept::<ack::Auto>(stream, channel, queue, tag).expect("basic.consume");
            }

            stream
                .write_all(&Frame::deliver(first, FIRST_TAG, 1).expect("AMQP fixture"))
                .expect("first method");
            stream
                .write_all(&basic::content_header(first, 4).expect("AMQP fixture"))
                .expect("first header");
            stream
                .write_all(&Frame::try_encode(3, first, b"le").expect("AMQP frame fixture"))
                .expect("first partial body");
            stream
                .write_all(&Frame::deliver(second, SECOND_TAG, 2).expect("AMQP fixture"))
                .expect("second method");
            stream
                .write_all(&basic::content_header(second, 0).expect("AMQP fixture"))
                .expect("second empty header");
            stream
                .write_all(&Frame::try_encode(3, first, b"ft").expect("AMQP frame fixture"))
                .expect("first final body");
            Peer::new(stream).close().expect("connection close");
        },
        |broker| {
            let cap = delivery::capacity(2, 1, 1, 2, 4);
            Endpoint::capacity(broker.addr(), cap)
                .expect("config")
                .check::<timing::Throughput>(basic::POLICY, |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let ready = conn.observe().ready().await.expect("ready");
                        let first = conn.channels().open(1).await.expect("first channel");
                        let second = conn.channels().open(2).await.expect("second channel");
                        let args = Table::new();
                        let mut first_consumer = first.basic()
                            .consume(delivery::consume(FIRST_QUEUE, FIRST_TAG, ack::Auto, &args))
                            .await.expect("first consume");
                        let mut second_consumer = second.basic()
                            .consume(delivery::consume(SECOND_QUEUE, SECOND_TAG, ack::Auto, &args))
                            .await.expect("second consume");

                        let empty = second_consumer.recv().await
                            .expect("second delivery state").expect("second delivery");
                        assert_eq!(empty.delivery_tag().get(), 2);
                        assert!(empty.body().is_empty());
                        empty.release();
                        let joined = first_consumer.recv().await
                            .expect("first delivery state").expect("first delivery");
                        assert_eq!(joined.delivery_tag().get(), 1);
                        assert_eq!(joined.body().as_slice(), Some(&b"left"[..]));
                        joined.release();
                        conn.control().close(ready, 200, "interleaved deliveries released")
                            .await.expect("connection close");
                    }))
                    .expect("AMQP fiber must complete");
                });
            broker.finish().expect("broker completion");
        },
    )
    .expect("scripted AMQP broker");
}

#[test]
fn held_deliveries_block() {
    const QUEUE: &str = "official-backpressure-q";
    const TAG: &str = "official-backpressure-consumer";

    TcpScript::with(
        |stream| {
            Peer::new(stream).open(basic::TUNE).expect("handshake");
            Peer::new(stream).open_channel(1).expect("channel");
            delivery::accept::<ack::Auto>(stream, 1, QUEUE, TAG).expect("basic.consume");
            for (tag, byte) in [(1, b'a'), (2, b'b'), (3, b'c'), (4, b'd')] {
                stream
                    .write_all(&Frame::delivery(1, TAG, tag, byte).expect("AMQP fixture"))
                    .expect("basic.deliver");
            }
            Peer::new(stream).close().expect("connection close");
        },
        |broker| {
            let cap = delivery::capacity(1, 1, 1, 2, 2);
            Endpoint::capacity(broker.addr(), cap).expect("config")
                .check::<timing::Throughput>(basic::POLICY, |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let ready = conn.observe().ready().await.expect("ready");
                        let channel = conn.channels().open(1).await.expect("channel open");
                        let args = Table::new();
                        let mut consumer = channel.basic()
                            .consume(delivery::consume(QUEUE, TAG, ack::Auto, &args))
                            .await.expect("basic.consume");

                        let first = consumer.recv().await.expect("delivery state").expect("first");
                        assert_eq!(first.delivery_tag().get(), 1);
                        let second = consumer.recv().await.expect("delivery state").expect("second");
                        assert_eq!(second.delivery_tag().get(), 2);
                        let third = consumer.recv().await.expect("delivery state").expect("third");
                        assert_eq!(third.delivery_tag().get(), 3);
                        let result = Race::new(consumer.recv(), Yield::new()).await;
                        assert!(matches!(result, Either::Right(())));
                        first.release();

                        let fourth = consumer.recv().await
                            .expect("fourth delivery state").expect("fourth basic.deliver");
                        assert_eq!(fourth.delivery_tag().get(), 4);
                        assert_eq!(fourth.body().as_slice(), Some(&b"d"[..]));
                        assert_eq!(second.body().as_slice(), Some(&b"b"[..]));
                        assert_eq!(third.body().as_slice(), Some(&b"c"[..]));
                        fourth.release();
                        second.release();
                        third.release();
                        conn.control().close(ready, 200, "held deliveries released")
                            .await.expect("connection close");
                    })).expect("AMQP fiber must complete");
                });
            broker.finish().expect("broker completion");
        },
    )
    .expect("scripted AMQP broker");
}

#[test]
fn cancel_wakes_route() {
    const FIRST_QUEUE: &str = "official-drain-first-q";
    const FIRST_TAG: &str = "official-drain-first-consumer";
    const SECOND_QUEUE: &str = "official-drain-second-q";
    const SECOND_TAG: &str = "official-drain-second-consumer";

    TcpScript::with(
        |stream| {
            Peer::new(stream).open(basic::TUNE).expect("handshake");
            Peer::new(stream).open_channel(1).expect("channel");
            for (queue, tag) in [(FIRST_QUEUE, FIRST_TAG), (SECOND_QUEUE, SECOND_TAG)] {
                delivery::accept::<ack::Auto>(stream, 1, queue, tag).expect("basic.consume");
            }
            for (tag, id, byte) in [(FIRST_TAG, 1, b'a'), (SECOND_TAG, 2, b'b')] {
                stream
                    .write_all(&Frame::delivery(1, tag, id, byte).expect("AMQP fixture"))
                    .expect("basic.deliver");
            }
            Method::read(stream)
                .expect("basic.cancel")
                .check_cancel(1, FIRST_TAG)
                .expect("canceled tag");
            delivery::reply(stream, 1, 31, FIRST_TAG, &[]).expect("basic.cancel-ok");
            Peer::new(stream)
                .purge(1, "canceled")
                .expect("cancellation barrier");
            Method::write(stream, 1, 50, 31, &[0; 4]).expect("queue.purge-ok");
            Peer::new(stream).close().expect("connection close");
        },
        |broker| {
            let cap = delivery::capacity(1, 1, 2, 1, 2);
            Endpoint::capacity(broker.addr(), cap)
                .expect("config")
                .check::<timing::Throughput>(basic::POLICY, |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let ready = conn.observe().ready().await.expect("ready");
                        let channel = conn.channels().open(1).await.expect("channel open");
                        let args = Table::new();
                        let first = channel.basic()
                            .consume(delivery::consume(FIRST_QUEUE, FIRST_TAG, ack::Auto, &args))
                            .await.expect("first basic.consume");
                        let mut second = channel.basic()
                            .consume(delivery::consume(SECOND_QUEUE, SECOND_TAG, ack::Auto, &args))
                            .await.expect("second basic.consume");

                        loop {
                            let snap = first.snapshot().await.expect("first consumer snapshot");
                            assert_eq!(snap.queue.as_ref(), FIRST_QUEUE);
                            if snap.buffered_deliveries == 1 {
                                break;
                            }
                            Yield::new().await;
                        }
                        let snapshot = second.snapshot().await.expect("second consumer snapshot");
                        assert_eq!(snapshot.queue.as_ref(), SECOND_QUEUE);
                        assert_eq!(snapshot.buffered_deliveries, 0);
                        let result = Race::new(second.recv(), Yield::new()).await;
                        assert!(matches!(result, Either::Right(())));
                        drop(first);
                        let delivery = second.recv().await
                            .expect("second delivery state").expect("second basic.deliver");
                        assert_eq!(delivery.consumer_tag(), SECOND_TAG);
                        assert_eq!(delivery.delivery_tag().get(), 2);
                        assert_eq!(delivery.body().as_slice(), Some(&b"b"[..]));
                        delivery.release();

                        let result = Race::new(second.recv(), Yield::new()).await;
                        assert!(matches!(result, Either::Right(())));
                        channel.queue().purge("canceled").await.expect("cancellation barrier");
                        conn.control().close(ready, 200, "canceled route released")
                            .await.expect("connection close");
                    }))
                    .expect("AMQP fiber must complete");
                });
            broker.finish().expect("broker completion");
        },
    )
    .expect("scripted AMQP broker");
}

#[test]
fn zero_route() {
    use dope_amqp091::failure::{Error, Runtime, wire::Capacity};

    for (limits, frame, expected) in [
        (
            config::Channel::new(1, 1, 1, 0, 1),
            Frame::deliver(1, "tag", 1),
            Capacity::Delivery,
        ),
        (
            config::Channel::new(1, 1, 1, 1, 0),
            returned::method(1, "", "q"),
            Capacity::Return,
        ),
    ] {
        let bytes = frame.expect("method");
        TcpScript::with(
            move |stream| {
                Peer::new(stream).open(basic::TUNE).expect("handshake");
                let id = Peer::new(stream).channel().expect("channel");
                delivery::accept::<ack::Auto>(stream, id, "q", "tag").expect("basic.consume");
                Peer::new(stream).purge(id, "q").expect("purge");
                stream.write_all(&bytes).expect("method");
            },
            |broker| {
                let cap = config::Capacity::default().channels(1).channel(limits);
                Endpoint::capacity(broker.addr(), cap).expect("config")
                    .check::<timing::Throughput>(basic::POLICY, |rt| {
                        let conn = rt.connection();
                        rt.block_on(dope_fiber::fiber!('_ => async move {
                            conn.observe().ready().await.expect("ready");
                            let ch = conn.channels().open(1).await.expect("open");
                            let args = Table::new();
                            let _consumer = ch.basic()
                                .consume(delivery::consume("q", "tag", ack::Auto, &args))
                                .await.expect("consume");
                            let result = ch.queue().purge("q").await;
                            assert!(matches!(result, Err(Runtime::Terminal(cause))
                                if matches!(cause.error(), Error::Capacity(cap) if *cap == expected)));
                        })).expect("AMQP fiber must complete");
                    });
                broker.finish().expect("broker");
            },
        )
        .expect("route broker");
    }
}
