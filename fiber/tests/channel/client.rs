use crate::common::Probe as _;
use crate::common::amqp::Peer;
use crate::common::amqp::app::{Endpoint, Policy};
use crate::common::amqp::wire::Method;
use crate::common::client::TUNE;
use dope::manifold::timing;
use dope_amqp091::failure::Error;
use dope_fiber::task::Task;
use dope_test::alloc::Tracker;
use dope_test::harness::peer::TcpScript;
use dope_test::turn::TEST;
use std::pin::Pin;

#[test]
fn drop_closes_before_reuse() {
    TcpScript::with(
        |stream| {
            TUNE.open(stream, 10).expect("handshake");
            for id in 1..=2 {
                Method::receive(stream, id, 20, 10).expect("channel open");
                if id == 1 {
                    Peer::new(stream).open_channel(4).expect("observer");
                }
                Method::receive(stream, 4, 50, 30).expect("open barrier");
                Method::write(stream, id, 20, 11, &[0; 4]).expect("open ok");
                if id == 2 {
                    Method::write(stream, 4, 50, 31, &[0; 4]).expect("open response processed");
                    Peer::new(stream).open_channel(3).expect("first filler");
                    Method::receive(stream, 4, 50, 30).expect("second filler");
                }
                Method::receive(stream, id, 20, 40).expect("compensating close");
                Method::write(stream, 4, 50, 31, &[0; 4]).expect("close observed");
                Method::receive(stream, 4, 50, 30).expect("reuse rejected");
                Method::write(stream, id, 20, 41, &[]).expect("close ok");
                Method::write(stream, 4, 50, 31, &[0; 4]).expect("close processed");
                Peer::new(stream).open_channel(id).expect("reopen");
            }
            Peer::new(stream).close().expect("connection close");
        },
        |broker| {
            Endpoint::opening(broker.addr(), 4)
                .expect("config")
                .check::<timing::Throughput>(Policy::CLIENT, |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let ready = conn.observe().ready().await.expect("ready");
                        let channels = conn.channels();
                        let mut first = Task::new(channels.open(1));
                        assert!(TEST.poll_once(Pin::new(&mut first)).await.is_none());
                        let observer = channels.open(4).await.expect("first open observed");
                        assert_eq!(Tracker::usage(|| drop(first)).1, (0, 0));
                        observer.queue().purge("dropped").await.expect("first close observed");
                        let error = channels.open(1).await.err().expect("first id reused before close-ok");
                        assert!(matches!(error.error(), Error::ChannelInUse(1)));
                        observer.queue().purge("rejected").await.expect("first close processed");
                        let _first = channels.open(1).await.expect("first id reuse");

                        let mut pending = Task::new(channels.open(2));
                        assert!(TEST.poll_once(Pin::new(&mut pending)).await.is_none());
                        observer.queue().purge("replied").await.expect("second response processed");
                        let mut third = Task::new(channels.open(3));
                        let mut fourth = Box::pin(Task::new(observer.queue().purge("filler")));
                        assert!(TEST.poll_once(Pin::new(&mut third)).await.is_none());
                        assert!(TEST.poll_once(fourth.as_mut()).await.is_none());
                        assert_eq!(Tracker::usage(|| drop(pending)).1, (0, 0));
                        let _third = Pin::new(&mut third).await.expect("first filler channel");
                        fourth.as_mut().await.expect("second close observed");
                        drop(fourth);

                        let error = channels.open(2).await.err().expect("second id reused before close-ok");
                        assert!(matches!(error.error(), Error::ChannelInUse(2)));
                        observer.queue().purge("rejected").await.expect("second close processed");
                        let _second = channels.open(2).await.expect("second id reuse");
                        conn.control().close(ready, 200, "done").await.expect("close");
                    })).expect("fiber");
                });
            broker.finish().expect("open lifetime broker");
        },
    )
    .expect("open lifetime broker");
}
