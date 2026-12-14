use dope::manifold::timing;
use dope_amqp091::message::field::Table;
use dope_amqp091::{config, failure};
use dope_amqp091_fiber::channel::exchange;
use dope_fiber::task::Task;
use dope_test::harness::peer::TcpScript;
use dope_test::turn::TEST;

use crate::common::Probe as _;
use crate::common::amqp::Peer;
use crate::common::amqp::app::{Endpoint, Policy};
use crate::common::amqp::wire::{Method, short};
use crate::common::client::{TUNE, check_no_frame};
use crate::common::recovery::broker::Queue;

#[test]
fn reserves_inflight_slot() {
    TcpScript::with(
        |stream| {
            Peer::new(stream).open(TUNE)?;
            for channel in [1, 2] {
                Peer::new(stream).open_channel(channel)?;
            }
            Method::receive(stream, 1, 40, 10)?;
            check_no_frame(stream, "reserved topology slot")?;
            Method::write(stream, 1, 40, 11, &[])
        },
        |broker| {
            let cap =
                config::Capacity::default().topology(config::Topology::default().exchanges(1));
            Endpoint::capacity(broker.addr(), cap)
                .expect("config")
                .check::<timing::Throughput>(Policy::CLIENT, |rt| {
                    let conn = rt.connection();
                    assert!(rt.block_on(dope_fiber::fiber!('_ => async move {
                        conn.observe().ready().await.expect("ready");
                        let first = conn.channels().open(1).await.expect("first channel");
                        let second = conn.channels().open(2).await.expect("second channel");
                        let args = Table::new();
                        let declare = exchange::Declare {
                            exchange: "retained",
                            kind: "direct",
                            durable: false,
                            auto_delete: false,
                            internal: false,
                            arguments: &args,
                        };
                        let extra = exchange::Declare { exchange: "overflow", ..declare };
                        let mut retained = Box::pin(Task::new(first.exchange().declare(declare)));
                        let overflow = second.exchange().declare(extra);
                        assert!(TEST.poll_once(retained.as_mut()).await.is_none());
                        assert!(matches!(
                            TEST.poll_once(overflow).await,
                            Some(Err(error))
                                if matches!(error.error(), failure::Error::Capacity(
                                    failure::wire::Capacity::TopologyMetadata
                                ))
                        ));
                        retained.as_mut().await.expect("retained exchange");
                    })).is_ok(), "AMQP fiber must complete");
                });
            broker
                .finish()
                .expect("broker")
                .expect("exchange reservation");
        },
    )
    .expect("spawn topology-reservation broker");
}

#[test]
fn retains_queue_slot() {
    TcpScript::with(
        |stream| {
            Peer::new(stream).open(TUNE)?;
            for channel in [1, 2] {
                Peer::new(stream).open_channel(channel)?;
            }
            let method = Method::receive(stream, 1, 50, 10)?;
            assert_eq!(short(method.payload(), 6)?.0, "retained");
            Method::declared(stream, 1, "retained")?;
            Method::receive(stream, 1, 50, 40)?;
            Method::write(stream, 1, 50, 41, &[0; 4])?;
            Method::receive(stream, 2, 50, 10)?;
            Method::declared(stream, 2, "reused")
        },
        |broker| {
            let cap = config::Capacity::default().topology(config::Topology::new(64).queues(1));
            Endpoint::capacity(broker.addr(), cap).expect("config").check::<timing::Throughput>(
                Policy::CLIENT,
                |rt| {
                    let conn = rt.connection();
                    assert!(rt.block_on(dope_fiber::fiber!('_ => async move {
                        conn.observe().ready().await.expect("ready");
                        let first = conn.channels().open(1).await.expect("first channel");
                        let second = conn.channels().open(2).await.expect("second channel");
                        let args = Table::new();
                        let queues = Queue(&args);
                        let queue = std::str::from_utf8(&[b'q'; 127]).expect("ASCII");
                        let result = first.queue().declare(queues.declare(queue)).await;
                        assert!(matches!(result,
                            Err(failure::Runtime::Local(failure::Error::Resident {
                                target: failure::wire::Allocation::Topology,
                                error: failure::wire::Resident::Budget { available: 64, .. },
                            }))
                        ));
                        let pending = first.queue().declare(queues.declare("retained"));
                        let mut retained = Box::pin(Task::new(pending));
                        let overflow = second.queue().declare(queues.declare("overflow"));
                        assert!(TEST.poll_once(retained.as_mut()).await.is_none());
                        assert!(matches!(
                            TEST.poll_once(overflow).await,
                            Some(Err(error))
                                if matches!(error.error(), failure::Error::Capacity(
                                    failure::wire::Capacity::TopologyMetadata
                                ))
                        ));
                        let retained_name = retained.as_mut().await.expect("reserved queue succeeds");
                        drop(retained);
                        first.queue().delete("retained", false, false).await.expect("remove queue");
                        second.queue().declare(queues.declare("reused")).await.expect("reuse freed slot");
                        drop(retained_name);
                    })).is_ok(), "AMQP fiber must complete");
                },
            );
            broker.finish().expect("broker").expect("queue reservation");
        },
    )
    .expect("queue reservation broker");
}
