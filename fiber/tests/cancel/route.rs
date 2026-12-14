use dope::manifold::timing;
use dope_amqp091::message::field::Table;
use dope_test::harness::peer::TcpScript;

use crate::common::amqp::Peer;
use crate::common::amqp::app::Endpoint;
use crate::common::amqp::wire::Frame;
use crate::common::basic::{POLICY, TUNE, delivery};
use crate::common::cancel::Binding;

#[test]
fn isolates_equal_keys() {
    const LEFT: Binding = Binding(1, "route-left");
    const RIGHT: Binding = Binding(2, "route-right");

    TcpScript::with(
        |stream| {
            Peer::new(stream).open(TUNE).expect("handshake");
            for channel in [1, 2] {
                Peer::new(stream).open_channel(channel).expect("channel");
            }
            LEFT.accept(stream).expect("left consume");
            RIGHT.accept(stream).expect("right consume");
            LEFT.cancel(stream).expect("left cancel");
            stream
                .write_all(&Frame::delivery(2, RIGHT.1, 1, b'x').expect("delivery"))
                .expect("right survives left retirement");
            RIGHT.cancel(stream).expect("right cancel");
            Binding::retire(stream).expect("both cancellations processed");
        },
        |broker| {
            Endpoint::capacity(broker.addr(), delivery::capacity(2, 1, 1, 1, 2))
                .expect("config")
                .check::<timing::Throughput>(POLICY, |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let target = conn.observe().ready().await.expect("ready");
                        let first = conn.channels().open(1).await.expect("left channel");
                        let second = conn.channels().open(2).await.expect("right channel");
                        let args = Table::new();
                        let left = first.basic().consume(LEFT.request(&args)).await.expect("left consumer");
                        let mut right = second.basic().consume(RIGHT.request(&args)).await.expect("right consumer");
                        drop(left);
                        let delivery = right.recv().await.expect("right consumer active")
                            .expect("right delivery after left retirement");
                        assert_eq!(delivery.consumer_tag(), RIGHT.1);
                        assert!(delivery.body() == b"x"[..]);
                        delivery.release();
                        drop(right);
                        conn.observe().retired(target.epoch()).await.expect("both cancellations retired");
                    })).expect("route drive");
                });
            broker.finish().expect("broker completion");
        },
    )
    .expect("broker");
}
