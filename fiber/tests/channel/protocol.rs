use std::{pin::Pin, task::Poll};

use crate::common::Probe as _;
use crate::common::amqp::{
    self, Peer,
    app::{Endpoint, Policy},
    wire::{Frame, Method},
};
use crate::common::client::{Redial, TUNE, Terminal};
use dope::manifold::timing;
use dope_amqp091::failure::{
    self, Error,
    wire::{ConnMethod, ConnPhase, Fault},
};
use dope_amqp091::protocol::method::conn::UpdateSecret;
use dope_amqp091::protocol::wire::{
    frame,
    text::{long::Long, short::Short},
};
use dope_fiber::task::{PollFn, Task};
use dope_test::alloc::Tracker;
use dope_test::harness::peer::{AcceptScript, TcpScript};
use dope_test::turn::TEST;

#[test]
fn rejects_channel_input() {
    for beat in [false, true] {
        TcpScript::with(
            move |stream| -> Result<(), amqp::Error> {
                Peer::new(stream).open(TUNE)?;
                Method::read(stream)?.check(1, 20, 10)?;
                let mut frames = Method::try_encode(1, 20, 11, &[0; 4])?;
                if beat {
                    stream.write_all(&frames)?;
                    Method::read(stream)?.check(1, 50, 30)?;
                    stream.write_all(&Frame::try_encode(8, 0, b"x")?)?;
                    while stream.read(&mut [0; 256])? != 0 {}
                    Ok(())
                } else {
                    frames.extend_from_slice(&Method::try_encode(1, 10, 60, b"\x03bad")?);
                    stream.write_all(&frames)?;
                    Peer::new(stream).check_close(503)
                }
            },
            move |broker| {
                Endpoint::guest(broker.addr()).expect("guest").check::<timing::Throughput>(
                    Policy::CLIENT,
                    move |rt| {
                        let conn = rt.connection();
                        rt.block_on(dope_fiber::fiber!('_ => async move {
                            conn.observe().ready().await.expect("ready");
                            let channel = conn.channels().open(1).await.expect("open");
                            let name = if beat { "trigger" } else { "never" };
                            let error = channel.queue().purge(name).await.err().expect("invalid input");
                            assert!(matches!((beat, error.error()),
                                (true, Error::Frame(frame::Fault::HeartbeatPayload { len: 1 })) |
                                (false, Error::Protocol(Fault::ConnectionChannel { channel: 1 }))
                            ), "{error:?}");
                        })).expect("fiber");
                    },
                );
                broker.finish().expect("broker").expect("protocol");
            },
        ).expect("script");
    }
}

#[test]
fn rejects_unknown_channel() {
    TcpScript::with(
        |stream| {
            Peer::new(stream).open(TUNE)?;
            Method::write(stream, 7, 20, 20, &[1])?;
            Peer::new(stream).check_close(504)
        },
        |broker| {
            Endpoint::guest(broker.addr())
                .expect("guest")
                .check::<timing::Throughput>(Policy::CLIENT, |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let result = match conn.observe().epoch().await {
                            Ok(epoch) => {
                                conn.observe().retired(epoch).await.expect("retired");
                                conn.observe().epoch().await
                            }
                            failure => failure,
                        };
                        assert!(matches!(result.err().expect("unknown channel").error(),
                            Error::Protocol(Fault::ChannelUnknown { channel: 7 })
                        ));
                    }))
                    .expect("fiber");
                });
            broker.finish().expect("broker").expect("protocol");
        },
    )
    .expect("script");
}

#[test]
fn terminal_connection() {
    for case in [
        Terminal::Version,
        Terminal::Locale,
        Terminal::Blocked,
        Terminal::Flow,
        Terminal::Close(true),
        Terminal::Close(false),
    ] {
        AcceptScript::with(
            move |acceptor| case.serve(acceptor),
            move |broker| {
                Endpoint::guest(broker.addr()).expect("guest")
                    .shutdown(broker.completion())
                    .check::<timing::Throughput>(Policy::CLIENT, move |rt| {
                        let conn = rt.connection();
                        rt.shutdown(dope_fiber::fiber!('_ => async move {
                            if let Terminal::Close(ack) = case {
                                let ready = conn.observe().ready().await.expect("ready");
                                let track = ack.then(Tracker::begin);
                                let close = conn.control().close(ready, 200, "done").await;
                                if let Some(track) = track {
                                    close.expect("graceful close");
                                    let stats = track.finish();
                                    assert_eq!((stats.allocations, stats.allocated_bytes), (0, 0));
                                } else {
                                    assert!(matches!(close.err().expect("close lost").error(), Error::Closed));
                                }
                                let ready = PollFn::new(|cx| {
                                    Poll::Ready(conn.observe().read(cx.region_token()).is_ready())
                                }).await;
                                assert!(!ready);
                            }
                            let error = conn.observe().epoch().await.err().expect("terminal");
                            assert!(matches!((case, error.error()),
                                (Terminal::Version, Error::Version { major: 1, minor: 0 }) |
                                (Terminal::Locale, Error::UnsupportedLocale) |
                                (Terminal::Blocked, Error::Protocol(Fault::ConnMethod {
                                    method: ConnMethod::Blocked,
                                    phase: ConnPhase::Start,
                                    closing: false,
                                })) |
                                (Terminal::Flow, Error::Protocol(Fault::ChannelNotReady {
                                    channel: 1,
                                    phase: ConnPhase::Start,
                                    closing: false,
                                })) |
                                (Terminal::Close(_), Error::Closed)
                            ), "{case:?} {error:?}");
                            if !matches!(case, Terminal::Close(_)) {
                                let failed = PollFn::new(|cx| {
                                    Poll::Ready(conn.observe().read(cx.region_token()).is_failed())
                                }).await;
                                assert!(failed);
                            }
                        })).expect("broker completion").expect("fiber");
                    });
                assert_eq!(broker.finish().expect("broker").expect("protocol"), Redial::Elapsed, "{case:?}");
            },
        ).expect("bind broker");
    }
}

#[test]
fn rejects_joined_handshake() {
    for partial in [false, true] {
        TcpScript::with(
            move |stream| {
                Peer::new(stream).preface().expect("client preface");
                let mut frames =
                    Method::try_encode(0, 10, 10, b"\0\x09\0\0\0\0\0\0\0\x05PLAIN\0\0\0\x05en_US")
                        .expect("start");
                let prefix = frames.len() + 2;
                frames.extend_from_slice(
                    &Method::try_encode(0, 10, 30, b"\0\x10\0\x02\0\0\0\0").expect("tune"),
                );
                frames.extend_from_slice(&Method::try_encode(0, 10, 41, &[0]).expect("open ok"));
                let end = if partial { prefix } else { frames.len() };
                stream
                    .write_all(&frames[..end])
                    .expect("coalesced handshake");
                if partial {
                    Method::read(stream)
                        .expect("start ok")
                        .check(0, 10, 11)
                        .expect("start ok route");
                    stream.write_all(&frames[end..]).expect("handshake tail");
                }
                let _ = stream.read(&mut [0; 128]);
            },
            |broker| {
                Endpoint::guest(broker.addr())
                    .expect("guest")
                    .check::<timing::Throughput>(Policy::CLIENT, |rt| {
                        let conn = rt.connection();
                        rt.block_on(dope_fiber::fiber!('_ => async move {
                            let result = conn.observe().epoch().await;
                            assert!(
                                matches!(result, Err(ref error) if matches!(
                                    error.error(),
                                    Error::Protocol(Fault::ConnMethod {
                                        method: ConnMethod::Tune,
                                        phase: ConnPhase::Start,
                                        closing: false,
                                    })
                                )),
                                "premature Tune: {result:?}"
                            );
                        }))
                        .expect("AMQP fiber");
                    });
                broker.finish().expect("broker");
            },
        )
        .expect("spawn handshake broker");
    }
}

#[test]
fn drains_detached_renewal() {
    use crate::common::cancel::FlowWaits;
    use dope::core::driver::schedule::ready::wake::fanout;
    use dope_amqp091::adapter::Adapter;
    use o3::depot::queue::resident::Refusal;

    for full in [false, true] {
        TcpScript::with(
            |stream| {
                Peer::new(stream).open(TUNE).expect("handshake");
                let first = Method::read(stream).expect("first renewal");
                first.check(0, 10, 70).expect("renewal route");
                assert_eq!(&first.1[4..], b"\0\0\0\x03old\0");
                Method::read(stream)
                    .expect("open")
                    .check(1, 20, 10)
                    .expect("open before retry");
                Method::write(stream, 0, 10, 71, &[]).expect("late acknowledgement");
                Method::write(stream, 1, 20, 11, &[0; 4]).expect("open reply");
                for args in [b"\0\0\0\x03new\x03ttl", b"\0\0\0\x03end\x03ttl"] {
                    let next = Method::read(stream).expect("next renewal");
                    next.check(0, 10, 70).expect("renewal route");
                    assert_eq!(&next.1[4..], args);
                    Method::write(stream, 0, 10, 71, &[]).expect("acknowledgement");
                }
                Peer::new(stream).close().expect("close");
            },
            move |broker| {
                Endpoint::guest(broker.addr())
                    .expect("guest")
                    .check::<timing::Throughput>(Policy::recovery(1), move |rt| {
                        let conn = rt.connection();
                        let channels = Adapter::new(rt.port()).channels();
                        rt.block_on(dope_fiber::fiber!('_ => async move {
                            let ready = conn.observe().ready().await.expect("ready");
                            let mut waits = [fanout::Registration::new()];
                            if full {
                                FlowWaits { channels, waits: &mut waits }.await.expect("flow slot");
                            }
                            let mut first = Task::new(conn.control().renew(ready, UpdateSecret {
                                secret: Long::new(b"old").expect("secret"),
                                reason: Short::EMPTY,
                            }));
                            let polled = TEST.poll_once(Pin::new(&mut first)).await;
                            if full {
                                assert!(matches!(polled, Some(Err(failure::Runtime::Local(
                                    failure::Error::Fanout(Refusal::Full)
                                )))));
                            } else {
                                assert!(polled.is_none());
                            }
                            drop(first);
                            drop(waits);
                            let reason = Short::new("ttl").expect("reason");
                            let mut second = Task::new(conn.control().renew(ready, UpdateSecret {
                                secret: Long::new(b"new").expect("secret"),
                                reason,
                            }));
                            assert!(TEST.poll_once(Pin::new(&mut second)).await.is_none());
                            let _channel = conn.channels().open(1).await.expect("open");
                            Pin::new(&mut second).await.expect("renewed");
                            conn.control().renew(ready, UpdateSecret {
                                secret: Long::new(b"end").expect("secret"),
                                reason,
                            }).await.expect("reuse after acknowledgement");
                            conn.control().close(ready, 200, "OK").await.expect("close");
                        }))
                        .expect("fiber");
                    });
                broker.finish().expect("broker");
            },
        )
        .expect("scripted broker");
    }
}

#[test]
fn renews_after_restart() {
    use std::time::Duration;

    AcceptScript::with(
        |acceptor| -> Result<(), amqp::Error> {
            for retry in [false, true] {
                let mut stream = acceptor.accept()?;
                stream.read_wait(Some(Duration::from_secs(10)))?;
                Peer::new(&mut stream).open(TUNE)?;
                Method::read(&mut stream)?.check(0, 10, 70)?;
                if retry {
                    Method::write(&mut stream, 0, 10, 71, &[])?;
                    Peer::new(&mut stream).close()?;
                }
            }
            Ok(())
        },
        |broker| {
            Endpoint::guest(broker.addr())
                .expect("guest")
                .check::<timing::Throughput>(Policy::recovery(2), |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let prior = conn.observe().ready().await.expect("ready");
                        let secret = Long::new(b"key").expect("secret");
                        let mut old = Task::new(conn.control().renew(prior, UpdateSecret {
                            secret,
                            reason: Short::EMPTY,
                        }));
                        assert!(TEST.poll_once(Pin::new(&mut old)).await.is_none());
                        conn.observe().retired(prior.epoch()).await.expect("retired");
                        let ready = conn.observe().ready().await.expect("reconnected");
                        assert!(matches!(Pin::new(&mut old).await,
                            Err(failure::Runtime::Local(failure::Error::Closed))));
                        conn.control().renew(ready, UpdateSecret {
                            secret,
                            reason: Short::EMPTY,
                        }).await.expect("new epoch");
                        conn.control().close(ready, 200, "OK").await.expect("close");
                    }))
                    .expect("fiber");
                });
            broker.finish().expect("broker").expect("reconnect");
        },
    )
    .expect("script");
}
