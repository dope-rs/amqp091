use crate::common;

use crate::common::Probe as _;
use crate::common::amqp::app::{Endpoint, Policy};
use crate::common::amqp::wire::{Frame, Method};
use crate::common::basic::delivery;
use crate::common::recovery::TUNE;
use crate::common::recovery::broker::{Delivery, Queue, delivery_frames, open_named};
use dope::manifold::timing;
use dope_amqp091::message::ack;
use dope_amqp091::message::field::Table;
use dope_amqp091::{adapter, config, failure};
use dope_fiber::task::Task;
use dope_fiber::task::time::sleep::TimerExt as _;
use dope_test::harness::peer::AcceptScript;
use dope_test::turn::TEST;
use std::time::Duration;

#[test]
fn reuses_retired_slots() {
    AcceptScript::with(
        |broker| {
            let mut first = TUNE.accept(broker, 10)?;
            open_named(&first, 1, "q", "tag")?;
            Method::receive(&mut first, 1, 50, 30)?;
            drop(first);

            let mut second = TUNE.accept(broker, 10)?;
            open_named(&second, 1, "q", "tag")?;
            let fresh = Delivery {
                channel: 1,
                consumer_tag: "tag",
                delivery_tag: 1,
                redelivered: true,
                exchange: "",
                routing_key: "fresh-1",
                body: b"generation-2-delivery-1",
            };
            let next = Delivery {
                delivery_tag: 2,
                routing_key: "fresh-2",
                body: b"generation-2-delivery-2",
                ..fresh
            };
            let mut frames = delivery_frames(fresh)?;
            frames.extend_from_slice(&delivery_frames(next)?);
            for (key, body) in [
                ("fresh-1", b"generation-2-return-1"),
                ("fresh-2", b"generation-2-return-2"),
            ] {
                frames.extend_from_slice(&Frame::returned(1, "", key, &[body], None)?);
            }
            second.write_all(&frames)?;
            Method::receive(&mut second, 1, 50, 30)?;
            Method::write(&mut second, 1, 50, 31, &[0; 4])
        },
        |broker| {
            let limit = config::Channel::default()
                .methods(1)
                .consumers(1)
                .deliveries(1)
                .returns(1);
            let capacity = config::Capacity::default().channels(1).channel(limit);
            Endpoint::capacity(broker.addr(), capacity).expect("capacity")
                .check::<timing::Throughput>(Policy::recovery(16), |rt| {
                    let conn = rt.connection();
                    let observe = adapter::Adapter::new(rt.port()).connection().observe();
                    let timer = rt.timer();
                    let run = dope_fiber::fiber!('_ => async move {
                        let target = conn.observe().ready().await.expect("first ready");
                        let chan = conn.channels().open_in(target, 1).await.expect("channel");
                        let args = Table::new();
                        chan.queue().declare(Queue(&args).declare("q")).await.expect("queue");
                        let mut sub = chan.basic()
                            .consume(delivery::consume("q", "tag", ack::Manual, &args))
                            .await.expect("consumer");
                        let chan = chan.into_auto();

                        let mut recv = Box::pin(Task::new(sub.recv()));
                        assert!(TEST.poll_once(recv.as_mut()).await.is_none());
                        let mut reply = Box::pin(Task::new(chan.next_return()));
                        assert!(TEST.poll_once(reply.as_mut()).await.is_none());
                        let mut stale = Box::pin(Task::new(chan.queue().purge("generation-1")));
                        assert!(TEST.poll_once(stale.as_mut()).await.is_none());
                        let result = stale.as_mut().await;
                        drop(stale);
                        let Err(failure::Runtime::Terminal(cause)) = result else {
                            panic!("expected retirement failure from first purge");
                        };
                        assert_eq!(cause.generation(), 1);

                        while common::wake::Cycle(observe).await != Some(2) {
                            timer.sleep(Duration::from_millis(1)).expect("recovery wait").await;
                        }

                        let first = recv.as_mut().await;
                        drop(recv);
                        let first = first.expect("recovered receive").expect("first delivery");
                        assert!(first.is_repeat());
                        assert_eq!(first.routing_key(), "fresh-1");
                        assert!(first.body() == b"generation-2-delivery-1"[..]);
                        first.release();

                        let next = sub.recv().await.expect("next receive").expect("second delivery");
                        assert!(next.is_repeat());
                        assert_eq!(next.routing_key(), "fresh-2");
                        assert!(next.body() == b"generation-2-delivery-2"[..]);
                        next.release();

                        let first = reply.as_mut().await;
                        drop(reply);
                        let first = first.expect("recovered return").expect("first return");
                        assert_eq!(first.reply_code(), 312);
                        assert_eq!(first.reply_text(), "NO_ROUTE");
                        assert_eq!(first.routing_key(), "fresh-1");
                        assert!(first.body() == b"generation-2-return-1"[..]);
                        first.release();

                        let next = chan.next_return().await.expect("next return").expect("second return");
                        assert_eq!(next.reply_code(), 312);
                        assert_eq!(next.reply_text(), "NO_ROUTE");
                        assert_eq!(next.routing_key(), "fresh-2");
                        assert!(next.body() == b"generation-2-return-2"[..]);
                        next.release();
                        chan.queue().purge("generation-2").await.expect("method slot reuse");
                    });
                    rt.block_on(run).expect("recovery drive");
                });
            broker.finish().expect("join").expect("broker");
        },
    )
    .expect("scripted broker");
}
