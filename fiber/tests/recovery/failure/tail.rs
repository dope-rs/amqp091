use crate::common::Yield;
use crate::common::amqp::app::{Endpoint, Policy};
use crate::common::amqp::wire::Method;
use crate::common::amqp::{Error, Peer};
use crate::common::recovery::TUNE;
use dope::manifold::timing;
use dope_amqp091::failure;
use dope_fiber::task::PollFn;
use dope_test::harness::peer::AcceptScript;
use std::task::Poll;

const SOURCES: [&str; 2] = [
    "https://www.rabbitmq.com/docs/reliability",
    "https://www.rabbitmq.com/resources/specs/amqp0-9-1.pdf",
];

#[test]
fn isolates_partial_frame() {
    AcceptScript::with(
        |acceptor| -> Result<(), Error> {
            let mut first = TUNE.accept(acceptor, 10)?;
            Peer::new(&mut first).open_channel(1)?;
            Method::receive(&mut first, 1, 50, 30)?;
            first.write_all(&[1, 0, 1, 0])?;
            drop(first);

            let mut second = TUNE.accept(acceptor, 10)?;
            Peer::new(&mut second).open_channel(1)?;
            while second.read(&mut [0; 256])? != 0 {}
            Ok(())
        },
        |broker| {
            Endpoint::guest(broker.addr())
                .expect("endpoint")
                .check::<timing::Throughput>(Policy::recovery(16), |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let target = conn.observe().ready().await.expect("first ready");
                        let channel = conn.channels().open_in(target, 1).await.expect("channel");
                        assert!(channel.queue().purge("q").await.is_err());
                        while !PollFn::new(|context| {
                            let view = conn.observe().read(context.region_token());
                            if view.ready_cycle() != Some(2) {
                                return Poll::Ready(false);
                            }
                            assert!(view.is_ready(), "replayed topology must be ready");
                            let cause = view.last_exit().expect("first disconnect");
                            assert_eq!(cause.generation(), 1);
                            assert_eq!(cause.reason(), failure::Reason::Remote,
                                "mid-frame I/O loss must remain recoverable per {SOURCES:?}");
                            Poll::Ready(true)
                        }).await {
                            Yield::new().await;
                        }
                    }))
                    .expect("replay drive");
                });
            broker.finish().expect("join").expect("broker");
        },
    )
    .expect("scripted broker");
}
