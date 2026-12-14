use crate::common;

use crate::common::amqp::app::{Endpoint, Policy};
use crate::common::amqp::wire::{Frame, Method};
use crate::common::amqp::{Error, Greeting, Peer};
use crate::common::basic::delivery;
use crate::common::recovery::{Startup, TUNE};
use dope::manifold::timing;
use dope::manifold::timing::Policy as _;
use dope_amqp091::message::ack;
use dope_amqp091::message::field::Table;
use dope_amqp091::{adapter, config, failure};
use dope_fiber::task::time::sleep::TimerExt as _;
use dope_test::harness::peer::AcceptScript;
use std::time::Duration;

#[test]
fn plain_challenge() {
    for nonce in [b"".as_slice(), b"nonce"] {
        AcceptScript::with(
            move |acceptor| -> Result<(), Error> {
                let mut stream = acceptor.accept()?;
                let limit = Some(Duration::from_secs(5));
                stream.read_wait(limit)?;
                stream.write_wait(limit)?;
                let secure = Peer::new(&mut stream)
                    .preface()?
                    .start(Greeting::PLAIN)?
                    .recv()?
                    .secure(nonce)?;
                if nonce.is_empty() {
                    secure
                        .recv(b"\0guest\0guest")?
                        .tune(TUNE)?
                        .recv()?
                        .recv()?
                        .send()?;
                }
                assert_eq!(stream.read(&mut [0])?, 0);
                Ok(())
            },
            |broker| {
                Endpoint::guest(broker.addr())
                    .expect("endpoint")
                    .check::<timing::Throughput>(Policy::recovery(16), |rt| {
                        let conn = rt.connection();
                        let epoch = rt
                            .block_on(conn.observe().epoch())
                            .expect("challenge drive");
                        if nonce.is_empty() {
                            epoch.expect("empty challenge");
                        } else {
                            let error = epoch.err().expect("nonempty challenge");
                            std::assert_matches!(error.error(), failure::Error::Protocol(
                                failure::wire::Fault::Challenge { actual }
                            ) if actual.get() == nonce.len());
                        }
                    });
                broker.finish().expect("join").expect("broker");
            },
        )
        .expect("scripted broker");
    }
}

#[test]
fn startup_times_out() {
    for open in [false, true] {
        AcceptScript::with(
            move |acceptor| -> Result<(), Error> {
                let mut first = acceptor.accept()?;
                let preface = Peer::new(&mut first).preface()?;
                if open {
                    preface.start(Greeting::PLAIN)?.recv()?.tune(TUNE)?.recv()?.recv()?;
                }
                assert_eq!(first.read(&mut [0])?, 0);
                drop(first);
                let mut second = acceptor.accept()?;
                Peer::new(&mut second).open(TUNE)?;
                assert_eq!(second.read(&mut [0])?, 0);
                Ok(())
            },
            |broker| {
                Endpoint::guest(broker.addr()).expect("endpoint")
                    .tune(config::Tune::default().heartbeat(0))
                    .check::<Startup>(Policy::recovery(16), |rt| {
                        let timer = rt.timer();
                        let conn = rt.connection();
                        let observe = adapter::Adapter::new(rt.port()).connection().observe();
                        rt.block_on(dope_fiber::fiber!('_ => async move {
                            let ready = conn.observe().ready().await.expect("startup recovery");
                            common::wake::Timeout(observe).await;
                            timer.sleep(Startup::IDLE_WINDOW.get() * 2).expect("ready idle wait").await;
                            common::wake::StillReady { observe, ready }.await;
                        })).expect("startup timeout drive");
                    });
                broker.finish().expect("join").expect("broker");
            },
        )
        .expect("scripted broker");
    }
}

#[test]
fn discards_during_close() {
    for short in [false, true] {
        AcceptScript::with(
            move |acceptor| -> Result<(), Error> {
                let mut stream = TUNE.accept(acceptor, 5)?;
                Peer::new(&mut stream).open_channel(1)?;
                delivery::accept::<ack::Manual>(&mut stream, 1, "q", "closing")?;
                Method::receive(&mut stream, 0, 10, 50)?;
                let mut frames = if short {
                    Frame::try_encode(1, 1, &[0, 60, 0])?
                } else {
                    Frame::delivery(1, "closing", 1, b'x')?
                };
                frames.extend_from_slice(&Method::try_encode(0, 10, 60, b"\x07ignored")?);
                frames.extend_from_slice(&Method::try_encode(0, 10, 51, &[])?);
                stream.write_all(&frames)?;
                Ok(())
            },
            |broker| {
                Endpoint::guest(broker.addr()).expect("endpoint")
                    .check::<timing::Throughput>(Policy::recovery(16), |rt| {
                        let conn = rt.connection();
                        let result = rt.block_on(dope_fiber::fiber!('_ => async move {
                            let ready = conn.observe().ready().await.expect("ready");
                            let channel = conn.channels().open_in(ready, 1).await.expect("channel");
                            let args = Table::new();
                            let _input = channel.basic()
                                .consume(delivery::consume("q", "closing", ack::Manual, &args))
                                .await.expect("consumer");
                            conn.control().close(ready, 200, "contract complete").await
                        })).expect("fiber drive");
                        if short {
                            assert!(matches!(result, Err(ref error) if matches!(error.error(), failure::Error::Closed)));
                        } else {
                            result.expect("close");
                        }
                    });
                broker.finish().expect("join").expect("broker");
            },
        )
        .expect("scripted broker");
    }
}
