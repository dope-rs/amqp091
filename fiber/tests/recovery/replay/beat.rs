use crate::common;

use crate::common::amqp::app::{Endpoint, Policy};
use crate::common::amqp::wire::{Frame, Method};
use crate::common::amqp::{Error, Greeting, Peer, Tune};
use dope::core::driver::schedule::{self, ready::wake::fanout};
use dope::manifold::timing;
use dope_amqp091::{adapter, config, failure};
use dope_test::harness::peer::{self, AcceptScript, TcpScript};
use std::time::{Duration, Instant};

const REFUSAL: [u8; 7] = [1, 147, 0, 0, 0, 0, 0];

#[test]
fn honors_heartbeat() {
    for beat in [0, 1, 2] {
        TcpScript::with(
            move |stream| -> Result<(), Error> {
                Peer::new(stream).open(Tune::new(16, 131_072, beat))?;
                let started = Instant::now();
                let timeout = Duration::from_millis(u64::from(beat.max(1)) * 750);
                stream.read_wait(Some(timeout))?;
                if beat == 0 {
                    let error = stream.read(&mut [0]).err().expect("disabled heartbeat emitted a frame");
                    assert!(matches!(error, peer::Error::TimedOut)
                        || matches!(error, peer::Error::Syscall(error) if error.is_block()));
                } else {
                    let frame = Frame::read(stream)?;
                    frame.check(8, 0)?;
                    assert!(frame.payload().is_empty());
                }
                if beat != 1 {
                    Method::write(stream, 0, 10, 50, &REFUSAL)?;
                }
                while stream.read(&mut [0; 256])? != 0 {}
                if beat == 1 {
                    assert!(started.elapsed() < Duration::from_millis(1500),
                        "peer silence must expire at one negotiated second");
                }
                Ok(())
            },
            |broker| {
                Endpoint::guest(broker.addr()).expect("endpoint")
                    .tune(config::Tune::default().heartbeat(beat))
                    .shutdown(broker.completion())
                    .check::<timing::Throughput>(Policy::new(1, 16, Duration::from_secs(5)), |rt| {
                        let conn = rt.connection();
                        let observe = adapter::Adapter::new(rt.port()).connection().observe();
                        rt.shutdown(dope_fiber::fiber!('_ => async move {
                            let ready = conn.observe().ready().await.expect("ready");
                            conn.observe().retired(ready.epoch()).await.expect("heartbeat retirement");
                            if beat == 1 {
                                common::wake::Timeout(observe).await;
                            } else {
                                common::wake::ServerClose(observe).await;
                            }
                        })).expect("peer shutdown").expect("heartbeat drive");
                    });
                broker.finish().expect("join").expect("broker");
            },
        ).expect("heartbeat peer");
    }
}

#[test]
fn readies_after_replay() {
    let offers = "PLAIN ".repeat(700);
    for complete in [false, true] {
        AcceptScript::with(
            |acceptor| -> Result<(), Error> {
                let mut first = Tune::new(16, 4096, 0).accept(acceptor, 10)?;
                Peer::new(&mut first).open_channel(1)?;
                Method::receive(&mut first, 1, 50, 30)?;
                drop(first);

                let mut second = acceptor.accept()?;
                let wait = Some(Duration::from_secs(10));
                second.read_wait(wait)?;
                second.write_wait(wait)?;
                Peer::new(&mut second).preface()?
                    .start(Greeting::new(0, 9, offers.as_bytes(), b"en_US"))?
                    .recv()?.tune(Tune::new(16, 131_072, 1))?.recv()?.recv()?.send()?;
                Method::receive(&mut second, 1, 20, 10)?;
                let beat = Frame::try_encode(8, 0, &[])?;
                second.write_all(&beat)?;
                let frame = Frame::read(&mut second)?;
                frame.check(8, 0)?;
                assert!(frame.payload().is_empty(), "heartbeat payload");
                if complete {
                    let mut reply = Method::try_encode(1, 20, 11, &[0; 4])?;
                    reply.extend_from_slice(&beat[..2]);
                    second.write_all(&reply)?;
                } else {
                    Method::write(&mut second, 0, 10, 50, &REFUSAL)?;
                }
                while second.read(&mut [0; 256])? != 0 {}
                Ok(())
            },
            |broker| {
                Endpoint::guest(broker.addr()).expect("endpoint")
                    .check::<timing::Throughput>(Policy::recovery(schedule::LIMIT), |rt| {
                        let conn = rt.connection();
                        let amqp = adapter::Adapter::new(rt.port());
                        let mut waits = [const { fanout::Registration::new() }; schedule::LIMIT];
                        rt.block_on(dope_fiber::fiber!('_ => async move {
                            let target = conn.observe().ready().await.expect("first ready");
                            let channel = conn.channels().open_in(target, 1).await.expect("channel");
                            let observe = amqp.connection().observe();
                            assert_eq!(common::wake::Cycle(observe).await, Some(1));
                            common::cancel::FlowWaits {
                                channels: amqp.channels(), waits: &mut waits,
                            }.await.expect("flow subscription");
                            assert!(channel.queue().purge("retained").await.is_err());
                            let ready = conn.observe().ready().await;
                            if complete {
                                ready.expect("ready before next frame completes");
                                assert_eq!(common::wake::Cycle(observe).await, Some(2));
                            } else {
                                let error = ready.err().expect("half-replayed topology must not be ready");
                                std::assert_matches!(error.error(), failure::Error::Server {
                                    reply_code: 403, class_id: 0, method_id: 0, ..
                                });
                                common::wake::ReplayFailed(observe).await;
                            }
                            drop(waits);
                        })).expect("replay drive");
                    });
                broker.finish().expect("join").expect("broker");
            },
        )
        .expect("scripted broker");
    }
}
