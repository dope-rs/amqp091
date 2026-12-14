use crate::common::amqp::app::{Endpoint, Policy};
use crate::common::amqp::wire::Method;
use crate::common::amqp::{Error, Greeting, Peer, Tune};
use dope::manifold::timing;
use dope_amqp091::failure;
use dope_amqp091::message::field::{Table, Value};
use dope_test::harness::peer::{AcceptScript, TcpScript};
use std::time::Duration;

#[test]
fn replay_limit() {
    AcceptScript::with(
        |acceptor| -> Result<(), Error> {
            for max in [2, 1] {
                let mut stream = acceptor.accept()?;
                stream.read_wait(Some(Duration::from_secs(5)))?;
                Peer::new(&mut stream).open(Tune::new(max, 131_072, 0))?;
                if max == 2 {
                    assert_eq!(Peer::new(&mut stream).channel()?, 2);
                    Method::receive(&mut stream, 2, 50, 30)?;
                } else {
                    assert_eq!(stream.read(&mut [0])?, 0);
                }
            }
            Ok(())
        },
        |broker| {
            Endpoint::guest(broker.addr())
                .expect("endpoint")
                .check::<timing::Throughput>(Policy::recovery(16), |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let channel = conn.channels().open(2).await.expect("channel");
                        assert!(channel.queue().purge("q").await.is_err());
                        let error = conn.observe().ready().await.err().expect("replay failed");
                        std::assert_matches!(error.error(),
                            failure::Error::Protocol(failure::wire::Fault::ChannelMax {
                                channel: 2, max: 1
                            })
                        );
                    }))
                    .expect("replay observation");
                });
            broker.finish().expect("join").expect("broker");
        },
    )
    .expect("scripted broker");
}

#[test]
fn rejects_large_method() {
    TcpScript::with(
        |stream| {
            Tune::new(16, 4096, 0).open(stream, 5)?;
            Peer::new(stream).open_channel(1)?;
            Method::receive(stream, 1, 50, 30)?;
            Method::write(stream, 1, 50, 31, &[0; 4])
        },
        |broker| {
            Endpoint::guest(broker.addr()).expect("endpoint")
                .check::<timing::Throughput>(Policy::recovery(16), |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        conn.observe().ready().await.expect("ready");
                        let channel = conn.channels().open(1).await.expect("channel");
                        let value = Value::string(vec![b'x'; 5_000]).expect("AMQP field");
                        let mut args = Table::new();
                        args.insert("oversized", value).expect("first table field");
                        let error = channel.queue().bind("queue", "exchange", "#", &args)
                            .await.err().expect("oversized method passed frame-max");
                        std::assert_matches!(error.error(),
                            failure::Error::FrameTooLarge { max: 4096, .. }
                        );
                        channel.queue().purge("queue").await.expect("transport survives local rejection");
                    })).expect("method drive");
                });
            broker.finish().expect("join").expect("broker");
        },
    )
    .expect("scripted broker");
}

#[test]
fn rejects_small_frame_max() {
    TcpScript::with(
        |stream| -> Result<(), Error> {
            let wait = Some(Duration::from_secs(5));
            stream.read_wait(wait)?;
            stream.write_wait(wait)?;
            Peer::new(stream)
                .preface()?
                .start(Greeting::PLAIN)?
                .recv()?
                .tune(Tune::new(16, 1024, 0))?;
            Ok(())
        },
        |broker| {
            Endpoint::guest(broker.addr())
                .expect("endpoint")
                .check::<timing::Throughput>(Policy::recovery(16), |rt| {
                    let observe = rt.connection().observe();
                    let error = rt
                        .block_on(observe.epoch())
                        .expect("handshake drive")
                        .err()
                        .expect("invalid server frame-max");
                    std::assert_matches!(error.error(), failure::Error::Protocol(_));
                });
            broker.finish().expect("join").expect("broker");
        },
    )
    .expect("scripted broker");
}
