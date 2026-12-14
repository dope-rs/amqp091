use std::str;
use std::time::Duration;

use dope::core::driver::schedule::ready::wake::fanout;
use dope::manifold::timing;
use dope_amqp091::adapter;
use dope_amqp091::config::{Capacity, Channel, Topology};
use dope_amqp091::message::field::Table;
use dope_test::harness::peer::AcceptScript;

use crate::common::amqp::Peer;
use crate::common::amqp::app::Endpoint;
use crate::common::amqp::wire::{Frame, Method};
use crate::common::basic::{POLICY, delivery};
use crate::common::cancel::{Binding, TUNE};
use crate::common::wake::progress::{Phase, Progress};
use crate::common::wake::{Blocked, ReplayFailed};

#[test]
fn replays_without_identity() {
    let root = Binding(1, str::from_utf8(&[b't'; 255]).expect("ASCII consumer tag"));

    AcceptScript::with(
        move |broker| {
            let mut first = TUNE.accept(broker, 10).expect("first connection");
            Peer::new(&mut first).open_channel(1).expect("first channel");
            root.accept(&mut first).expect("first consume");
            Method::receive(&mut first, 1, 50, 30).expect("bound consumer purge");
            Method::write(&mut first, 1, 50, 31, &[0; 4]).expect("consumer readiness reply");
            drop(first);

            let mut second = TUNE.accept(broker, 10).expect("recovered connection");
            Peer::new(&mut second).open_channel(1).expect("replayed channel");
            root.accept(&mut second).expect("replayed consume");
            second
                .write_all(&Frame::delivery(1, root.1, 1, b'x').expect("delivery"))
                .expect("replayed delivery");
            root.cancel(&mut second).expect("replayed cancel");
            Binding::retire(&mut second).expect("retirement after replayed cancel-ok");
        },
        move |broker| {
            let cap = delivery::capacity(1, 1, 1, 1, 2).topology(Topology::default().identities(0));
            Endpoint::capacity(broker.addr(), cap)
                .expect("config")
                .check::<timing::Throughput>(POLICY, |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let target = conn.observe().ready().await.expect("first ready");
                        let channel = conn.channels().open_in(target, 1).await.expect("first channel");
                        let args = Table::new();
                        let mut consumer = channel.basic().consume(root.request(&args)).await.expect("first consume");
                        channel.queue().purge("ready").await.expect("consumer readiness reply");
                        let delivery = consumer.recv().await.expect("replayed receive").expect("replayed delivery");
                        assert_eq!(delivery.consumer_tag(), root.1);
                        delivery.release();
                        let replay = conn.observe().ready().await.expect("replayed ready");
                        drop(consumer);
                        conn.observe().retired(replay.epoch()).await.expect("replayed cancellation retired");
                    })).expect("identity replay drive");
                });
            broker.finish().expect("identity replay broker");
        },
    )
    .expect("identity replay broker");
}

#[test]
fn cancels_during_replay() {
    const DROPPED: Binding = Binding(1, "dropped");
    const KEPT: Binding = Binding(1, "kept");
    const WAIT: Option<Duration> = Some(Duration::from_secs(10));

    AcceptScript::with(
        |broker| {
            let mut first = broker.accept().expect("first connection");
            first.read_wait(WAIT).expect("read deadline");
            Peer::new(&mut first).open(TUNE).expect("handshake");
            Peer::new(&mut first).open_channel(1).expect("first channel");
            DROPPED.accept(&mut first).expect("first consume");
            KEPT.accept(&mut first).expect("retained consume");
            Method::receive(&mut first, 1, 50, 30).expect("purge");
            drop(first);

            let mut second = broker.accept().expect("recovery in progress");
            second.read_wait(WAIT).expect("read deadline");
            Peer::new(&mut second).open(TUNE).expect("recovered handshake");
            Peer::new(&mut second).open_channel(1).expect("replayed channel");
            Method::read(&mut second).expect("pending replay").consumer(1, DROPPED.1)
                .expect("pending replay route");
            Method::write(&mut second, 0, 10, 60, b"\x04drop").expect("drop barrier");
            assert_eq!(second.read(&mut [0]).expect("retired pending replay"), 0);
            drop(second);

            let mut third = broker.accept().expect("recovery after cancellation");
            third.read_wait(WAIT).expect("read deadline");
            Peer::new(&mut third).open(TUNE).expect("third handshake");
            Peer::new(&mut third).open_channel(1).expect("retained channel");
            KEPT.accept(&mut third).expect("only retained consumer replays");
            Method::receive(&mut third, 1, 50, 30).expect("ready purge");
            Method::write(&mut third, 1, 50, 31, &[0; 4]).expect("ready purge-ok");
            KEPT.cancel(&mut third).expect("retained cancel");
            Binding::retire(&mut third).expect("retirement after cancel-ok");
        },
        |broker| {
            let cap = Capacity::default()
                .channels(1)
                .channel(Channel::default().methods(1).consumers(2));
            Endpoint::capacity(broker.addr(), cap)
                .expect("config")
                .check::<timing::Throughput>(POLICY, |rt| {
                    let conn = rt.connection();
                    let amqp = adapter::Adapter::new(rt.port());
                    let observe = amqp.connection().observe();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let ready = conn.observe().ready().await.expect("first ready");
                        let channel = conn.channels().open_in(ready, 1).await.expect("channel").into_auto();
                        let args = Table::new();
                        let dropped = channel.basic().consume(DROPPED.request(&args)).await.expect("first consume");
                        let kept = channel.basic().consume(KEPT.request(&args)).await.expect("retained consume");
                        assert!(channel.queue().purge("disconnect").await.is_err());
                        Blocked(observe).await;
                        ReplayFailed(observe).await;
                        drop(dropped);
                        let epoch = conn.observe().epoch().await.expect("recovery epoch");
                        Progress {
                            channels: amqp.channels(),
                            connection: amqp.connection(),
                            target: epoch,
                            wait: fanout::Registration::new(),
                            phase: Phase::Retire,
                        }.await.expect("retire pending replay");
                        let replay = conn.observe().ready().await.expect("ready after cancellation");
                        channel.queue().purge("ready").await.expect("ready purge");
                        drop(kept);
                        conn.observe().retired(replay.epoch()).await.expect("retired");
                    })).expect("replay cancellation drive");
                });
            broker.finish().expect("replay cancellation broker");
        },
    ).expect("replay cancellation broker");
}
