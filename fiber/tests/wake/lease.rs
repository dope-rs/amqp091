use crate::common::amqp::Peer;
use crate::common::amqp::app::{Endpoint, Policy};
use crate::common::wake::TUNE;
use crate::common::wake::probe::{Phase, Probe};
use dope::core::driver::schedule::ready::wake::fanout;
use dope::manifold::timing;
use dope_amqp091::adapter;
use dope_test::harness::peer::TcpScript;
use std::time::Duration;

#[test]
fn keeps_linear() {
    TcpScript::with(
        |stream| {
            Peer::new(stream).open(TUNE).expect("AMQP broker handshake");
            assert_eq!(stream.read(&mut [0]).expect("connection retirement"), 0);
        },
        |broker| {
            Endpoint::guest(broker.addr())
                .expect("endpoint configuration")
                .check::<timing::Throughput>(Policy::new(1, 1, Duration::from_secs(10)), |scope| {
                    let amqp = adapter::Adapter::new(scope.port());
                    let observe = scope.connection().observe();
                    let target = scope
                        .block_on(observe.ready())
                        .expect("drive")
                        .expect("ready");
                    scope
                        .block_on(Probe {
                            channels: amqp.channels(),
                            connection: amqp.connection(),
                            target: target.epoch(),
                            owner: fanout::Registration::new(),
                            contender: fanout::Registration::new(),
                            phase: Phase::Owner,
                        })
                        .expect("drive")
                        .expect("wake ownership");
                });
            broker.finish().expect("broker completion");
        },
    )
    .expect("spawn lease broker");
}
