use dope::manifold::timing;
use dope_amqp091::message::field::Table;
use dope_fiber::task::Task;
use dope_test::harness::peer::AcceptScript;
use dope_test::turn::TEST;

use crate::common::Probe as _;
use crate::common::amqp::Peer;
use crate::common::amqp::app::Endpoint;
use crate::common::amqp::wire::Method;
use crate::common::basic::{POLICY, TUNE, delivery};
use crate::common::cancel::Binding;

#[test]
fn drops_uncommitted() {
    const ROOT: Binding = Binding(1, "transport-intent");

    AcceptScript::with(
        |broker| {
            let mut first = TUNE.accept(broker, 10).expect("first connection");
            Peer::new(&mut first).open_channel(1).expect("first channel");
            Method::receive(&mut first, 1, 60, 10).expect("first qos");
            Method::write(&mut first, 1, 60, 11, &[]).expect("first qos-ok");
            Method::read(&mut first).expect("consume").consumer(1, ROOT.1).expect("tag");
            Peer::new(&mut first).open_channel(2).expect("request observation channel");
            Method::receive(&mut first, 2, 20, 40).expect("future drop close");
            Method::write(&mut first, 2, 20, 41, &[]).expect("future drop reply");
            drop(first);

            let mut second = TUNE.accept(broker, 10).expect("recovered connection");
            Peer::new(&mut second).open_channel(1).expect("replayed channel");
            Method::receive(&mut second, 1, 60, 10).expect("replayed qos");
            Method::write(&mut second, 1, 60, 11, &[]).expect("recovered qos-ok");
            Method::receive(&mut second, 1, 50, 30).expect("uncommitted consumer replayed");
            Method::write(&mut second, 1, 50, 31, &[0; 4]).expect("post-replay reply");
            ROOT.accept(&mut second).expect("replacement consume");
            ROOT.cancel(&mut second).expect("replacement cancel");
            Binding::retire(&mut second).expect("retirement after cancel-ok");
        },
        |broker| {
            Endpoint::capacity(broker.addr(), delivery::capacity(2, 1, 1, 1, 2))
                .expect("config")
                .check::<timing::Throughput>(POLICY, |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let target = conn.observe().ready().await.expect("first ready");
                        let chan = conn.channels().open_in(target, 1).await.expect("first channel");
                        chan.basic().qos(1).await.expect("topology anchor qos");
                        let chan = chan.into_auto();
                        let args = Table::new();
                        let mut op = Box::pin(Task::new(chan.basic().consume(ROOT.request(&args))));
                        assert!(TEST.poll_once(op.as_mut()).await.is_none());
                        let barrier = conn.channels().open(2).await.expect("consume request observed");
                        drop(op);
                        barrier.close(200, "").await.expect("future drop observed");
                        conn.observe().retired(target.epoch()).await.expect("first retirement");
                        let replay = conn.observe().ready().await.expect("topology replay");
                        chan.queue().purge("replayed").await.expect("no consumer replay");
                        let next = chan.basic().consume(ROOT.request(&args)).await
                            .expect("replacement consumer");
                        drop(next);
                        conn.observe().retired(replay.epoch()).await.expect("replacement cancellation retired");
                    })).expect("transport intent drive");
                });
            broker.finish().expect("transport intent broker");
        },
    )
    .expect("transport intent broker");
}
