use crate::common::amqp::Peer;
use crate::common::amqp::app::{Endpoint, Policy};
use crate::common::wake::{TUNE, progress::Event};
use dope::core::driver::schedule;
use dope::core::driver::schedule::ready::wake::fanout;
use dope::manifold::timing;
use dope_amqp091::adapter;
use dope_fiber::task::batch::{Join, Pool};
use dope_test::harness::peer::TcpScript;
use std::{array, time::Duration};

#[test]
fn drains_budget() {
    const WIDTH: usize = schedule::LIMIT + 17;

    TcpScript::with(
        |stream| {
            Peer::new(stream).open(TUNE).expect("AMQP broker handshake");
            Peer::new(stream).close().expect("connection close");
        },
        |broker| {
            Endpoint::guest(broker.addr())
                .expect("endpoint configuration")
                .check::<timing::Throughput>(
                    Policy::new(1, WIDTH, Duration::from_secs(10)),
                    |scope| {
                        let conn = adapter::Adapter::new(scope.port()).connection();
                        let observe = scope.connection().observe();
                        let target = scope
                            .block_on(observe.ready())
                            .expect("fiber drive")
                            .expect("connection ready");
                        let fibers = array::from_fn::<_, WIDTH, _>(|index| Event {
                            connection: conn,
                            target,
                            wait: fanout::Registration::new(),
                            retire: index + 1 == WIDTH,
                        });
                        let mut pool = scope
                            .block_on(Pool::<WIDTH>::acquire())
                            .expect("fiber drive")
                            .expect("batch pool");
                        let items = scope
                            .block_on(Join::from_array(&mut pool, fibers))
                            .expect("batch root")
                            .expect("retirement waiter batch");
                        assert_eq!(items.len(), WIDTH);
                        assert!(items.into_iter().all(|item| item.is_ok()));
                    },
                );
            broker.finish().expect("broker completion");
        },
    )
    .expect("spawn connection-event broker");
}
