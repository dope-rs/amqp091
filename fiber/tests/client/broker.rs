use std::time;

use dope::manifold::timing;
use dope_amqp091::adapter::conn::Ready;
use dope_amqp091::adapter::consumer;
use dope_amqp091::message::ack::Disposition;
use dope_amqp091::message::field::Table;
use dope_amqp091::message::property::Properties;
use dope_amqp091::message::{Builder, ack};
use dope_amqp091::{config, protocol};
use dope_amqp091_fiber::channel::{basic, exchange};
use dope_amqp091_fiber::conn::Connection;
use dope_fiber::task::time::sleep::TimerExt as _;

use crate::common::amqp::app::{Endpoint, Policy, rabbit::Broker};
use crate::common::basic::delivery;
use crate::common::recovery::broker::Queue;

const EXCHANGE: &str = "amqp091.document.consumer-recovery";

#[test]
fn rabbitmq() {
    let (broker, addr) = Broker::start().expect("start RabbitMQ");
    const QUEUE_DOCUMENT: &str = "https://www.rabbitmq.com/docs/queues";
    const ACK_DOCUMENT: &str = "https://www.rabbitmq.com/docs/confirms";
    const LINK: &str = "https://www.rabbitmq.com/docs/e2e";
    const DEST: &str = "test.roundtrip";
    Endpoint::guest(addr)
        .expect("RabbitMQ")
        .check::<timing::Throughput>(Policy::CLIENT, |rt| {
            let conn = rt.connection();
            let run = dope_fiber::fiber!('_ => async move {
                let ready = conn.observe().ready().await.expect(QUEUE_DOCUMENT);
                let chan = conn
                    .channels()
                    .open_in(ready, 1)
                    .await
                    .expect(QUEUE_DOCUMENT);
                let args = Table::new();
                let queue = chan
                    .queue()
                    .declare(Queue(&args).anonymous())
                    .await
                    .expect(QUEUE_DOCUMENT);
                let key = queue.queue.as_ref();
                chan.exchange().declare(exchange::Declare {
                    exchange: DEST,
                    kind: "direct",
                    durable: false,
                    auto_delete: false,
                    internal: false,
                    arguments: &args,
                }).await.expect(LINK);
                chan.exchange().inspect(DEST).await.expect(LINK);
                chan.exchange().bind(DEST, "amq.direct", key, &args).await.expect(LINK);
                chan.queue().bind(key, DEST, key, &args)
                    .await
                    .expect(QUEUE_DOCUMENT);
                chan.basic().qos(1).await.expect(QUEUE_DOCUMENT);
                let mut recv = chan
                    .basic()
                    .consume(basic::Consume {
                        exclusive: true,
                        ..delivery::consume(key, "documented-roundtrip", ack::Manual, &args)
                    })
                    .await
                    .expect(QUEUE_DOCUMENT);
                let body = b"hello-from-test";
                let props = Builder::default()
                    .content_type("text/plain")
                    .expect(QUEUE_DOCUMENT)
                    .build();
                chan
                    .basic()
                    .publish(Endpoint::request("amq.direct", key, &props, body))
                    .await
                    .expect(QUEUE_DOCUMENT);
                let msg = recv
                    .recv()
                    .await
                    .expect(QUEUE_DOCUMENT)
                    .expect(QUEUE_DOCUMENT);
                assert!(msg.body() == body[..], "{QUEUE_DOCUMENT}");
                msg
                    .settle(Disposition::Ack)
                    .await
                    .expect(ACK_DOCUMENT);
                chan.exchange().unbind(DEST, "amq.direct", key, &args).await.expect(LINK);
                chan.exchange().delete(DEST, false).await.expect(LINK);
                conn
                    .control()
                    .start(ready, 200, "documented roundtrip complete")
                    .await
                    .expect(QUEUE_DOCUMENT);
            });
            assert!(rt.block_on(run).is_ok(), "AMQP fiber must complete");
        });

    Endpoint::guest(addr)
        .expect("RabbitMQ")
        .check::<timing::Throughput>(Policy::CLIENT, |rt| {
            const DOCUMENT: &str = ACK_DOCUMENT;
            let conn = rt.connection();
            let run = dope_fiber::fiber!('_ => async move {
                let ready = conn.observe().ready().await.expect(DOCUMENT);
                let chan = conn
                    .channels()
                    .open_in(ready, 1)
                    .await
                    .expect(DOCUMENT);
                let args = Table::new();
                let queue = chan
                    .queue()
                    .declare(Queue(&args).anonymous())
                    .await
                    .expect(DOCUMENT);
                let name = queue.queue.as_ref();
                chan
                    .queue()
                    .bind(name, "amq.direct", name, &args)
                    .await
                    .expect(DOCUMENT);
                let acks = chan.confirm().select().await.expect(DOCUMENT);
                let props = Properties::default();
                let reply = acks
                    .publish(Endpoint::request("amq.direct", name, &props, b"confirm-me"))
                    .await
                    .expect(DOCUMENT);
                assert_eq!(reply, protocol::Confirmation::Ack, "{DOCUMENT}");
                let message = chan
                    .basic()
                    .get(name, ack::Manual)
                    .await
                    .expect(DOCUMENT)
                    .expect("confirmed message");
                assert_eq!(message.remaining(), 0);
                assert!(message.body() == b"confirm-me"[..]);
                message.settle(Disposition::Ack).await.expect(DOCUMENT);
                assert!(chan.basic().get(name, ack::Auto).await.expect(DOCUMENT).is_none());
                conn
                    .control()
                    .start(ready, 200, "documented publisher confirm complete")
                    .await
                    .expect(DOCUMENT);
            });
            assert!(rt.block_on(run).is_ok(), "AMQP fiber must complete");
        });

    const DOCUMENT: &str = "https://www.rabbitmq.com/docs/consumers#connection-recovery";
    let target = &broker;
    Endpoint::guest(addr).expect("RabbitMQ")
        .tune(config::Tune::default().heartbeat(2))
        .check::<timing::Throughput>(
            Policy::CLIENT, |rt| {
            let conn = rt.connection();
            let timer = rt.timer();
            let run = dope_fiber::fiber!('_ => async move {
                let ready = conn.observe().ready().await.expect(DOCUMENT);
                let chan = conn
                    .channels()
                    .open_in(ready, 1)
                    .await
                    .expect(DOCUMENT);
                let args = Table::new();
                chan
                    .exchange()
                    .declare(exchange::Declare {
                        exchange: EXCHANGE,
                        kind: "topic",
                        durable: true,
                        auto_delete: false,
                        internal: false,
                        arguments: &args,
                    })
                    .await
                    .expect(DOCUMENT);
                let queue = chan
                    .queue()
                    .declare(Queue(&args).anonymous())
                    .await
                    .expect(QUEUE_DOCUMENT);
                let key = queue.queue.as_ref();
                assert!(!key.is_empty(), "{QUEUE_DOCUMENT}");
                chan
                    .queue()
                    .bind(key, EXCHANGE, "#", &args)
                    .await
                    .expect(DOCUMENT);
                chan.basic().qos(50).await.expect(DOCUMENT);
                let mut recv = chan
                    .basic()
                    .consume(basic::Consume {
                        exclusive: true,
                        ..delivery::consume(key, "amqp091-reconnect-tag", ack::Manual, &args)
                    })
                    .await
                    .expect(DOCUMENT);

                publish_reconnect(conn, ready, 20, b"generation-1").await;
                let first = recv
                    .recv()
                    .await
                    .expect(DOCUMENT)
                    .expect(DOCUMENT);
                assert!(first.epoch() == ready.epoch(), "{DOCUMENT}");
                assert!(first.body() == b"generation-1"[..], "{DOCUMENT}");
                publish_reconnect(
                    conn,
                    ready,
                    21,
                    b"retired-generation-1",
                )
                .await;
                loop {
                    let snap = recv.snapshot().await.expect(DOCUMENT);
                    if snap.buffered_deliveries != 0 {
                        break;
                    }
                    timer
                        .sleep(time::Duration::from_millis(10))
                        .expect("generation-1 buffer wait")
                        .await;
                }
                let queued = first.settle(Disposition::Ack).await.expect(DOCUMENT);
                target.disconnect().expect("disconnect owned broker");
                conn
                    .observe()
                    .retired(ready.epoch())
                    .await
                    .expect(DOCUMENT);
                std::assert_matches!(queued.written().await, Err(consumer::Error::Uncertain(_)));
                let next = conn.observe().ready().await.expect(DOCUMENT);
                assert!(next.epoch() != ready.epoch(), "{DOCUMENT}");
                publish_reconnect(conn, next, 22, b"generation-2")
                    .await;
                let second = recv
                    .recv()
                    .await
                    .expect(DOCUMENT)
                    .expect(DOCUMENT);
                assert!(second.epoch() == next.epoch(), "{DOCUMENT}");
                assert!(
                    second.body() == b"generation-2"[..],
                    "{DOCUMENT} | {QUEUE_DOCUMENT}: a buffered delivery from the deleted queue must not be relabeled into the recovered generation"
                );
                let written = second.settle(Disposition::Ack).written().await.expect(DOCUMENT);
                assert_eq!(written.disposition(), Disposition::Ack);
                conn
                    .control()
                    .start(
                        next,
                        200,
                        "documented recovery complete",
                    )
                    .await
                    .expect(DOCUMENT);
            });
            assert!(rt.block_on(run).is_ok(), "AMQP fiber must complete");
        },
        );
}

#[dope_fiber::fiber_fn('d)]
async fn publish_reconnect<'o, 'r, 'c, 'b, 'app, 'd: 'app, B: ?Sized>(
    conn: Connection<'app, 'o, 'r, 'c, 'b, 'd, B, 0>,
    ready: Ready<'d, 0>,
    id: u16,
    body: &[u8],
) {
    const ROUTING_KEY: &str = "live.odds_change.1.sr:match:1";
    let chan = conn
        .channels()
        .open_in(ready, id)
        .await
        .expect("open publisher channel");
    let props = Properties::default();
    chan.basic()
        .publish(Endpoint::request(EXCHANGE, ROUTING_KEY, &props, body))
        .await
        .expect("publish recovery probe");
    chan.close(200, "publisher complete")
        .await
        .expect("close publisher channel");
}
