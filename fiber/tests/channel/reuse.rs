use crate::common::Probe as _;
use crate::common::amqp::Peer;
use crate::common::amqp::app::{Endpoint, Policy};
use crate::common::amqp::wire::{Method, short};
use crate::common::client::TUNE;
use dope::manifold::timing;
use dope_amqp091::message::property::Properties;
use dope_amqp091::{config, failure::Error};
use dope_fiber::task::Task;
use dope_test::alloc::Tracker;
use dope_test::harness::peer::TcpScript;
use dope_test::turn::TEST;

#[test]
fn reuses_id() {
    TcpScript::with(
        |stream| {
            Peer::new(stream).open(TUNE).expect("handshake");
            Peer::new(stream).open_channel(1).expect("first channel");
            Method::receive(stream, 1, 20, 40).expect("close channel");
            Method::write(stream, 1, 20, 41, &[]).expect("close ok");
            Peer::new(stream).open_channel(1).expect("reused channel");
            let fresh = Method::receive(stream, 1, 50, 30).expect("fresh purge");
            assert_eq!(short(fresh.payload(), 6).expect("queue name").0, "fresh");
            Method::write(stream, 1, 50, 31, &[0; 4]).expect("fresh purge ok");
            Peer::new(stream).close().expect("connection close");
        },
        |broker| {
            Endpoint::capacity(broker.addr(), config::Capacity::default().channels(1))
                .expect("config")
                .check::<timing::Throughput>(Policy::CLIENT, |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let ready = conn.observe().ready().await.expect("ready");
                        let first = conn.channels().open_auto().await.expect("first channel");
                        assert_eq!(first.id(), 1);
                        let late = first.queue().purge("late");
                        let mut close = Box::pin(Task::new(first.close(200, "OK")));
                        assert!(TEST.poll_once(close.as_mut()).await.is_none());
                        assert!(matches!(late.await, Err(error) if matches!(error.error(), Error::Closed)));
                        close.as_mut().await.expect("close channel");
                        drop(close);
                        let second = conn.channels().open_auto().await.expect("second channel");
                        assert_eq!(second.id(), 1);
                        let properties = Properties::default();
                        let (publish, allocation) = Tracker::usage(|| {
                            first.basic().publish(Endpoint::request("", "stale", &properties, b"old"))
                        });
                        assert_eq!(allocation, (0, 0));
                        assert!(matches!(publish.await, Err(error) if matches!(error.error(), Error::Closed)));
                        assert!(matches!(first.queue().purge("stale").await, Err(error) if matches!(error.error(), Error::Closed)));
                        assert!(matches!(first.close(200, "stale").await, Err(error) if matches!(error.error(), Error::Closed)));
                        assert!(matches!(first.flow().await, Err(error) if matches!(error.error(), Error::Closed)));
                        assert!(matches!(first.next_return().await, Err(error) if matches!(error.error(), Error::Closed)));
                        second.queue().purge("fresh").await.expect("fresh purge");
                        conn.control().close(ready, 200, "OK").await.expect("close");
                    })).expect("fiber");
                });
            broker.finish().expect("broker");
        },
    )
    .expect("auto-channel broker");
}
