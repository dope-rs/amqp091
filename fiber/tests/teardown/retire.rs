use dope::manifold::timing;
use dope_amqp091::message::field::Table;
use dope_test::harness::peer::AcceptScript;

use crate::common::amqp::Peer;
use crate::common::amqp::app::Endpoint;
use crate::common::amqp::wire::Method;
use crate::common::basic::POLICY;
use crate::common::basic::delivery;
use crate::common::cancel::{Binding, TUNE};

#[test]
fn releases_lease() {
    const ROOT: Binding = Binding(1, "retire-root");

    AcceptScript::with(
        |broker| {
            let mut first = TUNE.accept(broker, 10).expect("first connection");
            Peer::new(&mut first).open_channel(1).expect("first channel");
            ROOT.accept(&mut first).expect("first consumer");
            Method::read(&mut first)
                .expect("pending cancel")
                .check_cancel(1, ROOT.1)
                .expect("cancel route");
            drop(first);

            let mut second = TUNE.accept(broker, 10).expect("recovered connection");
            Peer::new(&mut second).open_channel(1).expect("replayed channel");
            ROOT.accept(&mut second).expect("replacement consumer");
            ROOT.cancel(&mut second).expect("recovered cancellation");
            Binding::retire(&mut second).expect("retirement after cancel-ok");
        },
        |broker| {
            Endpoint::capacity(broker.addr(), delivery::capacity(1, 1, 1, 1, 2))
                .expect("config")
                .check::<timing::Throughput>(POLICY, |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let target = conn.observe().ready().await.expect("first ready");
                        let channel = conn.channels().open_in(target, 1).await.expect("first channel");
                        let args = Table::new();
                        let consumer = channel.basic().consume(ROOT.request(&args)).await.expect("first consume");
                        let channel = channel.into_auto();
                        drop(consumer);
                        conn.observe().retired(target.epoch()).await.expect("first retirement");
                        let next = conn.observe().ready().await.expect("topology replay");
                        let consumer = channel.basic().consume(ROOT.request(&args)).await
                            .expect("recovered consumer capacity");
                        drop(consumer);
                        conn.observe().retired(next.epoch()).await.expect("second retirement");
                    })).expect("retirement drive");
                });
            broker.finish().expect("recovery broker");
        },
    )
    .expect("recovery broker");
}
