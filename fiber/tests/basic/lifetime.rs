use dope::manifold::timing;
use dope_amqp091::message::{ack, field::Table};
use dope_test::harness::peer::TcpScript;

use crate::common::amqp::Peer;
use crate::common::amqp::app::Endpoint;
use crate::common::amqp::wire::{self, Frame, Method};
use crate::common::basic::{self, delivery};

#[test]
fn outlives_consumer() {
    const QUEUE: &str = "official-q";
    const TAG: &str = "한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한한";

    TcpScript::with(
        |stream| {
            Peer::new(stream).open(basic::TUNE).expect("handshake");
            Peer::new(stream).open_channel(1).expect("channel");
            delivery::accept::<ack::Manual>(stream, 1, QUEUE, TAG).expect("basic.consume");
            {
                let mut args = Vec::with_capacity(
                    TAG.len() + basic::EXCHANGE.len() + basic::ROUTING_KEY.len() + 12,
                );
                wire::put_short(&mut args, TAG).expect("tag");
                args.extend_from_slice(&1_u64.to_be_bytes());
                args.push(0);
                wire::put_short(&mut args, basic::EXCHANGE).expect("exchange");
                wire::put_short(&mut args, basic::ROUTING_KEY).expect("key");
                let mut frames = Method::try_encode(1, 60, 60, &args).expect("delivery");
                let header = basic::content_header(1, basic::BODY.len() as u64).expect("header");
                frames.extend_from_slice(&header);
                for body in [b"fragmented-".as_slice(), b"body"] {
                    frames.extend_from_slice(&Frame::try_encode(3, 1, body).expect("body"));
                }
                stream.write_all(&frames).expect("basic.deliver");
            }

            let mut ack_seen = false;
            loop {
                let method = Method::read(stream).expect("consumer cleanup or connection close");
                match method.method() {
                    30 => {
                        method.check_cancel(1, TAG).expect("canceled tag");
                        delivery::reply(stream, 1, 31, TAG, &[]).expect("basic.cancel-ok");
                    }
                    80 => {
                        method.check(1, 60, 80).expect("AMQP method route");
                        assert_eq!(&method.payload()[4..], &[0, 0, 0, 0, 0, 0, 0, 1, 0]);
                        ack_seen = true;
                    }
                    50 => {
                        method.check(0, 10, 50).expect("connection.close");
                        assert!(ack_seen, "retained delivery acknowledged before close");
                        Method::write(stream, 0, 10, 51, &[]).expect("connection.close-ok");
                        break;
                    }
                    _ => panic!("unexpected cleanup method"),
                }
            }
        },
        |broker| {
            let cap = delivery::capacity(1, 1, 1, 2, 2);
            Endpoint::capacity(broker.addr(), cap)
                .expect("config")
                .check::<timing::Throughput>(basic::POLICY, |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let ready = conn.observe().ready().await.expect("ready");
                        let channel = conn.channels().open(1).await.expect("channel open");
                        let args = Table::new();
                        let mut consumer = channel.basic()
                            .consume(delivery::consume(QUEUE, TAG, ack::Manual, &args))
                            .await.expect("basic.consume");
                        assert_eq!(consumer.tag(), TAG);
                        let delivery = consumer.recv().await
                            .expect("delivery state").expect("basic.deliver");
                        drop(consumer);
                        assert_eq!(delivery.consumer_tag(), TAG);
                        assert_eq!(delivery.exchange(), basic::EXCHANGE);
                        assert_eq!(delivery.routing_key(), basic::ROUTING_KEY);
                        assert_eq!(delivery.body().try_to_vec().expect("body copy"), basic::BODY);
                        delivery.settle(ack::Disposition::Ack).await.expect("basic.ack");
                        conn.control().close(ready, 200, "retained delivery settled")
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
fn empty_ends_at_header() {
    const QUEUE: &str = "official-empty-q";
    const TAG: &str = "official-empty-consumer";

    TcpScript::with(
        |stream| {
            Peer::new(stream).open(basic::TUNE).expect("handshake");
            Peer::new(stream).open_channel(1).expect("channel");
            delivery::accept::<ack::Auto>(stream, 1, QUEUE, TAG).expect("basic.consume");
            let mut frames = Frame::deliver(1, TAG, 2).expect("delivery method");
            frames.extend_from_slice(&basic::content_header(1, 0).expect("empty header"));
            stream.write_all(&frames).expect("empty basic.deliver");
            Peer::new(stream).close().expect("connection close");
        },
        |broker| {
            let cap = delivery::capacity(1, 1, 1, 2, 2);
            Endpoint::capacity(broker.addr(), cap)
                .expect("config")
                .check::<timing::Throughput>(basic::POLICY, |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let ready = conn.observe().ready().await.expect("ready");
                        let channel = conn.channels().open(1).await.expect("channel open");
                        let args = Table::new();
                        let mut consumer = channel.basic()
                            .consume(delivery::consume(QUEUE, TAG, ack::Auto, &args))
                            .await.expect("basic.consume");
                        let delivery = consumer.recv().await
                            .expect("delivery state").expect("empty basic.deliver");
                        assert_eq!(delivery.delivery_tag().get(), 2);
                        assert!(delivery.body().is_empty());
                        assert_eq!(delivery.body().as_slice(), Some(&[][..]));
                        delivery.release();
                        conn.control().close(ready, 200, "empty delivery released")
                            .await.expect("connection close");
                    }))
                    .expect("AMQP fiber must complete");
                });
            broker.finish().expect("broker completion");
        },
    )
    .expect("scripted AMQP broker");
}
