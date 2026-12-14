use crate::common::amqp::app::{Endpoint, Policy};
use crate::common::amqp::wire::Method;
use crate::common::amqp::{Peer, Tune};
use dope::manifold::timing;
use dope_amqp091::{
    config,
    failure::{Error, wire::Fault},
};
use dope_test::alloc::Tracker;
use dope_test::harness::peer::TcpScript;

#[test]
fn rejects_and_reuses() {
    for (slots, server, client, max) in [(1, 16, 0, 16), (2, 1, 0, 1), (2, 16, 1, 1)] {
        TcpScript::with(
            move |stream| {
                Tune::new(server, 131_072, 0).open(stream, 10).expect("handshake");
                Peer::new(stream).open_channel(1).expect("open");
                Method::receive(stream, 1, 20, 40).expect("close after rejection");
                Method::write(stream, 1, 20, 41, &[]).expect("close ok");
                Peer::new(stream).open_channel(1).expect("reopen");
                Peer::new(stream).close().expect("connection close");
            },
            |broker| {
                Endpoint::capacity(broker.addr(), config::Capacity::default().channels(slots))
                    .expect("config")
                    .tune(config::Tune::default().channel_max(client))
                    .check::<timing::Throughput>(Policy::PUBLISH, |rt| {
                        let conn = rt.connection();
                        let ready = rt.block_on(conn.observe().ready()).expect("ready fiber").expect("ready");
                        let channels = conn.channels();
                        let error = rt.block_on(channels.open(0)).expect("reserved channel").err().expect("reserved id");
                        assert!(matches!(error.error(), Error::Protocol(Fault::ChannelZero)));
                        let error = rt.block_on(channels.open(max + 1)).expect("bound").err().expect("above max");
                        assert!(matches!(error.error(), Error::Protocol(Fault::ChannelMax { channel, max: actual })
                            if *channel == max + 1 && *actual == max));
                        let first = rt.block_on(channels.open_auto()).expect("open fiber").expect("open");
                        assert_eq!(first.id(), 1);
                        let error = rt.block_on(channels.open(1)).expect("duplicate").err().expect("occupied id");
                        assert!(matches!(error.error(), Error::ChannelInUse(1)));
                        let (result, counts) = Tracker::usage(|| rt.block_on(channels.open_auto()));
                        let error = result.expect("capacity fiber").err().expect("full");
                        assert!(matches!(error.error(), Error::ChannelCapacity { capacity: 1 }));
                        assert_eq!(counts, (0, 0));
                        rt.block_on(first.close(200, "done")).expect("close fiber").expect("release");
                        let second = rt.block_on(channels.open_auto()).expect("reuse fiber").expect("reuse");
                        assert_eq!(second.id(), 1);
                        rt.block_on(conn.control().close(ready, 200, "done")).expect("close fiber").expect("close");
                    });
                broker.finish().expect("broker completion");
            },
        ).expect("broker");
    }
}
