use crate::common::Probe as _;
use crate::common::amqp::Peer;
use crate::common::amqp::app::{Endpoint, Policy};
use crate::common::amqp::wire::Method;
use crate::common::client::TUNE;
use dope::manifold::timing;
use dope_fiber::task::Task;
use dope_test::harness::peer::AcceptScript;
use dope_test::turn::TEST;
use std::pin::Pin;

#[test]
fn releases_detached_open() {
    AcceptScript::with(
        |acceptor| {
            let mut first = TUNE.accept(acceptor, 10).expect("first connection");
            Method::receive(&mut first, 1, 20, 10).expect("pending open");
            Peer::new(&mut first).open_channel(2).expect("observer");
            Method::receive(&mut first, 2, 50, 30).expect("post-drop purge");
            drop(first);

            let mut second = TUNE.accept(acceptor, 10).expect("recovered connection");
            Peer::new(&mut second).open_channel(2).expect("replayed observer");
            Method::receive(&mut second, 2, 50, 30).expect("detached open must not replay");
            Method::write(&mut second, 2, 50, 31, &[0; 4]).expect("replay observed");
            Peer::new(&mut second).open_channel(1).expect("reused channel");
            Peer::new(&mut second).close().expect("connection close");
        },
        |broker| {
            Endpoint::opening(broker.addr(), 2)
                .expect("config")
                .check::<timing::Throughput>(Policy::CLIENT, |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let target = conn.observe().ready().await.expect("first ready");
                        let mut opening = Task::new(conn.channels().open_in(target, 1));
                        assert!(TEST.poll_once(Pin::new(&mut opening)).await.is_none());
                        let observer = conn.channels().open(2).await.expect("pending open observed");
                        drop(opening);
                        observer.queue().purge("dropped").await.err().expect("peer closes after observing drop");
                        conn.observe().retired(target.epoch()).await.expect("old epoch retired");
                        let ready = conn.observe().ready().await.expect("recovered ready");
                        observer.queue().purge("replayed").await.expect("only retained channel replayed");
                        conn.channels().open(1).await.expect("generation reuse");
                        conn.control().close(ready, 200, "done").await.expect("connection close");
                    })).expect("fiber");
                });
            broker.finish().expect("open generation broker");
        },
    )
    .expect("open generation broker");
}
