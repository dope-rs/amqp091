use crate::common::amqp::Peer;
use crate::common::amqp::app::{Endpoint, Policy};
use crate::common::wake::TUNE;
use crate::common::wake::progress::{Phase, Progress};
use dope::core::driver::schedule::ready::wake::fanout;
use dope::manifold::timing;
use dope_amqp091::adapter;
use dope_fiber::task::batch::{Join, Pool};
use dope_test::alloc::Tracker;
use dope_test::harness::peer::TcpScript;
use std::{array, time::Duration};

#[test]
fn stays_allocation_free() {
    const WIDTH: usize = 8;

    TcpScript::with(
        |stream| {
            Peer::new(stream).open(TUNE).expect("AMQP broker handshake");
            assert_eq!(stream.read(&mut [0]).expect("connection retirement"), 0);
        },
        |broker| {
            Endpoint::guest(broker.addr())
                .expect("endpoint configuration")
                .check::<timing::Throughput>(
                    Policy::new(1, WIDTH, Duration::from_secs(10)),
                    |scope| {
                        let amqp = adapter::Adapter::new(scope.port());
                        let observe = scope.connection().observe();
                        let target = scope
                            .block_on(observe.ready())
                            .expect("drive")
                            .expect("ready");
                        let epoch = scope
                            .block_on(observe.epoch())
                            .expect("drive")
                            .expect("epoch");
                        assert!(
                            epoch == target.epoch(),
                            "ready connection must retain the same epoch"
                        );
                        let group = amqp.channels();
                        let fibers = array::from_fn::<_, WIDTH, _>(|index| Progress {
                            channels: group,
                            connection: amqp.connection(),
                            target: epoch,
                            wait: fanout::Registration::new(),
                            phase: if index + 1 == WIDTH {
                                Phase::Retire
                            } else {
                                Phase::Wait
                            },
                        });
                        let mut pool = scope
                            .block_on(Pool::<WIDTH>::acquire())
                            .expect("drive")
                            .expect("batch pool");
                        let batch = Join::from_array(&mut pool, fibers);
                        let items = Tracker::no_alloc(|| scope.block_on(batch))
                            .expect("drive")
                            .expect("batch root");
                        assert!(items.into_iter().all(|item| item.is_ok()));
                    },
                );
            broker.finish().expect("broker completion");
        },
    )
    .expect("spawn recovery fanout broker");
}
