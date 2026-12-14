use dope::manifold::timing;
use dope_amqp091::message::field::Table;
use dope_test::alloc::Tracker;
use dope_test::harness::peer::AcceptScript;

use crate::common::amqp::Peer;
use crate::common::amqp::app::Endpoint;
use crate::common::amqp::wire::{Frame, Method};
use crate::common::basic::{POLICY, delivery};
use crate::common::cancel::{Binding, TUNE};

#[test]
fn preserves_same_tag() {
    const SAME: Binding = Binding(1, "same-tag");
    const PROBE: Binding = Binding(1, "capacity-probe");

    AcceptScript::with(
        |broker| {
            let mut first = TUNE.accept(broker, 10).expect("first connection");
            Peer::new(&mut first).open_channel(1).expect("first channel");
            SAME.accept(&mut first).expect("original consume");
            SAME.send(&mut first, 30, &[1]).expect("cancel original");
            SAME.accept(&mut first).expect("same-tag replacement");
            PROBE.accept(&mut first).expect("capacity probe");
            PROBE.send(&mut first, 30, &[1]).expect("cancel probe");
            Method::receive(&mut first, 1, 60, 10).expect("qos barrier");
            Method::write(&mut first, 1, 60, 11, &[]).expect("qos-ok");
            drop(first);

            let mut second = TUNE.accept(broker, 10).expect("recovered connection");
            Peer::new(&mut second).open_channel(1).expect("replayed channel");
            Method::receive(&mut second, 1, 60, 10).expect("replayed qos");
            Method::write(&mut second, 1, 60, 11, &[]).expect("recovered qos-ok");
            SAME.accept(&mut second).expect("replacement replay");
            second
                .write_all(&Frame::delivery(1, SAME.1, 1, b'x').expect("delivery"))
                .expect("replacement delivery");
            SAME.cancel(&mut second).expect("replacement cancel");
            Binding::retire(&mut second).expect("retirement after cancel-ok");
        },
        |broker| {
            Endpoint::capacity(broker.addr(), delivery::capacity(1, 1, 2, 1, 2))
                .expect("config")
                .check::<timing::Throughput>(POLICY, |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let target = conn.observe().ready().await.expect("first ready");
                        let chan = conn.channels().open_in(target, 1).await.expect("first channel");
                        let args = Table::new();
                        let mut stale = chan.basic().consume(SAME.request(&args)).await
                            .expect("original consumer");
                        let chan = chan.into_auto();
                        for _ in 0..2 {
                            assert!(matches!(stale.recv().await, Ok(None)));
                        }

                        let mut next = chan.basic().consume(SAME.request(&args)).await
                            .expect("same-tag replacement");
                        assert_eq!(Tracker::usage(|| drop(stale)).1, (0, 0));

                        let mut probe = chan.basic().consume(PROBE.request(&args)).await
                            .expect("stale slot capacity reuse");
                        assert!(probe.recv().await.expect("probe server cancellation").is_none());
                        assert_eq!(Tracker::usage(|| drop(probe)).1, (0, 0));

                        chan.basic().qos(1).await.expect("server cancel dispatch barrier");
                        conn.observe().retired(target.epoch()).await.expect("first retirement");
                        let replay = conn.observe().ready().await.expect("topology replay");
                        let msg = next.recv().await.expect("replacement receive").expect("delivery");
                        assert_eq!(msg.consumer_tag(), SAME.1);
                        assert!(msg.body() == b"x"[..]);
                        msg.release();
                        assert_eq!(Tracker::usage(|| drop(next)).1, (0, 0));
                        conn.observe().retired(replay.epoch()).await.expect("replacement retirement");
                    })).expect("same-tag drive");
                });
            broker.finish().expect("same-tag replacement broker");
        },
    )
    .expect("same-tag replacement broker");
}
