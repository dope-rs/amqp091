use dope::manifold::timing;
use dope_amqp091::message::ack::Disposition;
use dope_amqp091::message::field::Table;
use dope_test::alloc::Tracker;
use dope_test::harness::peer::TcpScript;

use crate::common::amqp::Peer;
use crate::common::amqp::app::Endpoint;
use crate::common::amqp::wire::{Frame, Method};
use crate::common::basic::{POLICY, delivery};
use crate::common::cancel::{Binding, TUNE};

#[test]
fn cancels_when_full() {
    const ROOT: Binding = Binding(1, "drop-root");

    TcpScript::with(
        |stream| {
            Peer::new(stream).open(TUNE).expect("handshake");
            Peer::new(stream).open_channel(1).expect("channel");
            ROOT.accept(stream).expect("consume");
            for tag in [1, 2] {
                stream
                    .write_all(&Frame::delivery(1, ROOT.1, tag, b'x').expect("delivery"))
                    .expect("basic.deliver");
            }
            for _ in 0..2 {
                Method::receive(stream, 1, 60, 80).expect("ACK before cancel");
            }
            Method::read(stream).expect("cancel").check_cancel(1, ROOT.1).expect("tag");
            ROOT.send(stream, 30, &[1]).expect("racing server cancel");
            ROOT.send(stream, 31, &[]).expect("cancel-ok");
            Binding::retire(stream).expect("cancel race before retirement");
        },
        |broker| {
            Endpoint::capacity(broker.addr(), delivery::capacity(1, 1, 1, 2, 2))
                .expect("config")
                .check::<timing::Throughput>(POLICY, |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let target = conn.observe().ready().await.expect("ready");
                        let channel = conn.channels().open(1).await.expect("channel");
                        let args = Table::new();
                        let mut consumer = channel.basic().consume(ROOT.request(&args)).await.expect("consume");
                        let first = consumer.recv().await.expect("consumer active").expect("first delivery");
                        let second = consumer.recv().await.expect("consumer active").expect("second delivery");
                        let ((first, second), alloc) = Tracker::usage(|| {
                            let first = first.settle(Disposition::Ack);
                            let second = second.settle(Disposition::Ack);
                            drop(consumer);
                            (first, second)
                        });
                        assert_eq!(alloc, (0, 0));
                        first.await.expect("fill egress");
                        second.await.expect("fill egress");
                        conn.observe().retired(target.epoch()).await.expect("cancel race retirement");
                    })).expect("egress drive");
                });
            broker.finish().expect("broker completion");
        },
    )
    .expect("broker");
}
