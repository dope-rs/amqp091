use std::pin::Pin;

use dope::manifold::timing;
use dope_amqp091::message::property::Properties;
use dope_amqp091::{adapter, config, failure};
use dope_fiber::task::Task;
use dope_test::alloc::Tracker;
use dope_test::harness::peer::AcceptScript;
use dope_test::turn::TEST;

use common::Probe as _;
use common::amqp::app::{Endpoint, Policy};
use common::amqp::wire::{self, Frame, Method};
use common::amqp::{Error, Peer};
use common::publish::TUNE;

use crate::common;

#[test]
fn stale_drop_keeps_stream() {
    AcceptScript::with(
        |acceptor| -> Result<(), Error> {
            let mut first = TUNE.accept(acceptor, 10)?;
            Peer::new(&mut first).open_channel(1)?;
            let stale = Method::receive(&mut first, 1, 60, 40)?;
            assert_eq!(wire::route_key(stale.payload())?, "stale-stream");
            drop(first);

            let mut second = TUNE.accept(acceptor, 10)?;
            Peer::new(&mut second).open_channel(1)?;
            let current = Method::receive(&mut second, 1, 60, 40)?;
            assert_eq!(wire::route_key(current.payload())?, "current-stream");
            Method::write(&mut second, 1, 20, 20, &[0])?;
            Method::write(&mut second, 0, 10, 60, b"\x05ready")?;
            let header = Frame::read(&mut second)?;
            header.check(2, 1)?;
            assert_eq!(&header.payload()[4..12], &3u64.to_be_bytes());
            let body = Frame::read(&mut second)?;
            body.check(3, 1)?;
            assert_eq!(body.payload(), b"new");

            let flow = Method::receive(&mut second, 1, 20, 21)?;
            assert_eq!(&flow.payload()[4..], &[0]);
            Method::receive(&mut second, 1, 50, 30)?;
            Method::write(&mut second, 1, 20, 20, &[1])?;
            Method::write(&mut second, 0, 10, 61, &[])?;
            Method::write(&mut second, 1, 50, 31, &[0; 4])?;
            let flow = Method::receive(&mut second, 1, 20, 21)?;
            assert_eq!(&flow.payload()[4..], &[1]);

            Method::receive(&mut second, 1, 60, 40)?;
            Method::write(&mut second, 1, 60, 30, b"\x03tag\0")?;
            Method::write(&mut second, 0, 10, 60, b"\x05ready")?;
            Frame::read(&mut second)?.check(2, 1)?;
            let ok = Method::receive(&mut second, 1, 60, 31)?;
            assert_eq!(&ok.payload()[4..], b"\x03tag");
            Method::receive(&mut second, 1, 50, 30)?;
            Method::write(&mut second, 0, 10, 61, &[])?;
            Method::write(&mut second, 1, 50, 31, &[0; 4])?;

            Method::receive(&mut second, 1, 60, 40)?;
            Method::write(&mut second, 1, 20, 20, &[0])?;
            Method::write(&mut second, 1, 20, 20, &[1])?;
            assert_eq!(second.read(&mut [0])?, 0);
            Ok(())
        },
        |broker| {
            let cap = config::Capacity::default().egress(config::Egress::new(1, 4096));
            Endpoint::capacity(broker.addr(), cap).expect("config").check::<timing::Throughput>(
                Policy::PUBLISH,
                |rt| {
                    let conn = rt.connection();
                    let observe = adapter::Adapter::new(rt.port()).connection().observe();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let target = conn.observe().ready().await.expect("first ready");
                        let channel = conn.channels().open_in(target, 1).await
                            .expect("channel open").into_auto();
                        let props = Properties::default();
                        let mut body = *b"old";
                        let mut stale = Task::new(channel.basic().publish(
                            Endpoint::request("", "stale-stream", &props, &body),
                        ));
                        assert!(TEST.poll_once(Pin::new(&mut stale)).await.is_none());
                        conn.observe().retired(target.epoch()).await.expect("retired");
                        let ready = conn.observe().ready().await.expect("replayed topology");
                        assert_ne!(ready.epoch(), target.epoch());

                        let mut current = Task::new(channel.basic().publish(
                            Endpoint::request("", "current-stream", &props, b"new"),
                        ));
                        assert!(TEST.poll_once(Pin::new(&mut current)).await.is_none());
                        common::wake::Blocked(observe).await;
                        let measure = Tracker::begin();
                        drop(stale);
                        let alloc = measure.finish();
                        assert_eq!((alloc.allocations, alloc.allocated_bytes), (0, 0));
                        body.fill(0);
                        Pin::new(&mut current).await.expect("current publish");
                        channel.queue().purge("barrier").await.expect("post-drop barrier");

                        let mut probe = Task::new(channel.basic().publish(
                            Endpoint::request("", "cancel", &props, &[]),
                        ));
                        assert!(TEST.poll_once(Pin::new(&mut probe)).await.is_none());
                        common::wake::Blocked(observe).await;
                        Pin::new(&mut probe).await.expect("publish before cancel");
                        channel.queue().purge("cancel").await.expect("cancel barrier");

                        let mut resumed = Task::new(channel.basic().publish(
                            Endpoint::request("", "resumed", &props, &[]),
                        ));
                        assert!(TEST.poll_once(Pin::new(&mut resumed)).await.is_none());
                        conn.observe().retired(ready.epoch()).await.expect("flow capacity retirement");
                        let error = conn.observe().ready().await.err().expect("flow capacity failure");
                        assert!(matches!(error.error(),
                            failure::Error::Capacity(failure::wire::Capacity::Method)));
                    })).expect("AMQP fiber must complete");
                },
            );
            broker.finish().expect("broker").expect("stream reconnect");
        },
    ).expect("stream reconnect broker");
}
