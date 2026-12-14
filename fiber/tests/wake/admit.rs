use crate::common::Probe as _;
use crate::common::amqp::Peer;
use crate::common::amqp::app::{Endpoint, Policy};
use crate::common::amqp::wire::Method;
use crate::common::wake::{Open, PURGE, Publish, TUNE};
use dope::core::driver::schedule;
use dope::manifold::timing;
use dope_amqp091::failure::Error;
use dope_amqp091::message::property::Properties;
use dope_amqp091::{adapter, config, failure};
use dope_fiber::task::{Task, batch::Join, batch::Pool};
use dope_test::harness::peer::TcpScript;
use dope_test::turn::TEST;
use std::{
    array,
    pin::{self, Pin},
    time::Duration,
};

#[test]
fn drains_disconnect() {
    const WIDTH: usize = schedule::LIMIT + 17;

    TcpScript::with(
        |stream| {
            Peer::new(stream).open(TUNE).expect("AMQP broker handshake");
            Peer::new(stream).open_channel(1).expect("channel");
            Method::receive(stream, 1, 50, 30).expect("sent method barrier");
            Method::write(stream, 1, 50, 31, &[0; 4]).expect("barrier reply");
            Method::receive(stream, 2, 20, 10)
                .expect("second channel after every credit waiter registered");
        },
        |broker| {
            let capacity =
                config::Capacity::default().channel(config::Channel::default().methods(2));
            Endpoint::capacity(broker.addr(), capacity)
                .expect("config")
                .check::<timing::Throughput>(
                    Policy::new(1, WIDTH, Duration::from_secs(10)),
                    |scope| {
                        let amqp = adapter::Adapter::new(scope.port());
                        let conn = scope.connection();
                        let target = scope
                            .block_on(conn.observe().ready())
                            .expect("drive")
                            .expect("ready");
                        let lease = scope
                            .block_on(Open::Reserve(amqp, target))
                            .expect("drive")
                            .expect("open");
                        let mut first = Task::new(amqp.call(target, lease, PURGE));
                        let mut guard = Task::new(amqp.call(target, lease, PURGE));
                        scope
                            .block_on({
                                let (first, guard) = (&mut first, &mut guard);
                                dope_fiber::fiber!('_ => async move {
                                    assert!(TEST.poll_once(Pin::new(&mut *first)).await.is_none());
                                    assert!(TEST.poll_once(Pin::new(guard)).await.is_none());
                                    Pin::new(first).await.expect("barrier reply");
                                })
                            })
                            .expect("pending method barrier");
                        drop(first);
                        let mut opening = pin::pin!(Task::new(conn.channels().open(2)));
                        let mut head = Some(opening.as_mut());
                        let props = Properties::default();
                        let turn = array::from_fn::<_, WIDTH, _>(|index| Publish {
                            send: Task::new(amqp.publish().send(
                                target,
                                lease,
                                Endpoint::request("", "", &props, b""),
                            )),
                            head: if index + 1 == WIDTH {
                                head.take()
                            } else {
                                None
                            },
                        });
                        let mut pool = scope
                            .block_on(Pool::<WIDTH>::acquire())
                            .expect("drive")
                            .expect("batch pool");
                        let items = scope
                            .block_on(Join::from_array(&mut pool, turn))
                            .expect("batch root")
                            .expect("batch root");
                        assert_eq!(items.len(), WIDTH);
                        let mut shared = None;
                        for item in items {
                            let Err(failure::Runtime::Terminal(cause)) = item else {
                                panic!("disconnect waiter lost its terminal cause")
                            };
                            assert_eq!(cause.generation(), 1);
                            std::assert_matches!(
                                cause.error(),
                                Error::Disconnected(failure::Reason::Remote)
                            );
                            match &shared {
                                Some(first) => assert!(cause.is_same(first)),
                                None => shared = Some(cause),
                            }
                        }
                        assert!(shared.is_some());
                        drop(guard);
                    },
                );
            broker.finish().expect("broker completion");
        },
    )
    .expect("spawn disconnect broker");
}
