use crate::common;

use common::Probe as _;
use common::amqp::{
    self, Peer,
    app::{Endpoint, Policy},
    wire::{Frame, Method, short},
};
use common::client::TUNE;
use dope::manifold::timing;
use dope_amqp091::adapter;
use dope_amqp091::failure::{Error, wire};
use dope_amqp091::message::property::Properties;
use dope_amqp091::protocol::{method, wire::frame};
use dope_fiber::task::Task;
use dope_test::{harness::peer::TcpScript, turn::TEST};

#[test]
fn rejects_old_prefix() {
    for closing in [false, true] {
        TcpScript::with(
            move |stream| -> Result<(), amqp::Error> {
                Peer::new(stream).open(TUNE)?;
                for id in 1..=2 {
                    assert_eq!(Peer::new(stream).channel()?, id);
                }
                Method::read(stream)?.check(1, 50, 30)?;
                let old = if closing {
                    Method::try_encode(0, 10, 51, &[])?
                } else {
                    Method::try_encode(1, 50, 31, &299_u32.to_be_bytes())?
                };
                let split = if closing { 2 } else { old.len() - 1 };
                let mut frames = Method::try_encode(1, 50, 31, &7_u32.to_be_bytes())?;
                frames.extend_from_slice(&old[..split]);
                stream.write_all(&frames)?;

                let mut next = Method::read(stream)?;
                if !closing && next.channel() == 1 {
                    next.check(1, 50, 30)?;
                    next = Method::read(stream)?;
                }
                next.check(2, 60, 40)?;
                Frame::read(stream)?.check(2, 2)?;
                frames.clear();
                frames.extend_from_slice(&old[split..]);
                if !closing {
                    frames.extend_from_slice(&Method::try_encode(1, 50, 31, &11_u32.to_be_bytes())?);
                }
                stream.write_all(&frames)?;
                while stream.read(&mut [0; 256])? != 0 {}
                Ok(())
            },
            move |broker| {
                Endpoint::guest(broker.addr()).expect("guest").check::<timing::Throughput>(
                    Policy::CLIENT,
                    move |rt| {
                        let conn = rt.connection();
                        rt.block_on(dope_fiber::fiber!('_ => async move {
                            let ready = conn.observe().ready().await.expect("ready");
                            let channel = conn.channels().open(1).await.expect("channel");
                            let sender = conn.channels().open(2).await.expect("publisher");
                            let first = channel.queue().purge("first").await.expect("purge");
                            assert_eq!(first.message_count, 7);

                            let props = Properties::default();
                            let publish = Endpoint::request("", "", &props, &[]);
                            let error = if closing {
                                let mut wait = Box::pin(Task::new(conn.control().close(ready, 200, "OK")));
                                let poll = TEST.poll_once(wait.as_mut()).await;
                                sender.basic().publish(publish).await.expect("publish during close");
                                match poll {
                                    Some(out) => out,
                                    None => wait.as_mut().await,
                                }.err()
                            } else {
                                let mut wait = Box::pin(Task::new(channel.queue().purge("second")));
                                let poll = TEST.poll_once(wait.as_mut()).await;
                                sender.basic().publish(publish).await.expect("publish during purge");
                                match poll {
                                    Some(out) => out,
                                    None => wait.as_mut().await,
                                }.err()
                            }.expect("unsolicited prefix");
                            assert!(matches!((closing, error.error()),
                                (false, Error::Protocol(wire::Fault::ChanResponse {
                                    channel: 1, expected: None, actual: method::Kind::QueuePurge,
                                })) |
                                (true, Error::Protocol(wire::Fault::ConnMethod {
                                    method: wire::ConnMethod::CloseOk,
                                    phase: wire::ConnPhase::Ready,
                                    closing: false,
                                }))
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
fn rejects_invalid_frames() {
    for zero_tag in [false, true] {
        TcpScript::with(
            move |stream| -> Result<(), amqp::Error> {
                Peer::new(stream).open(TUNE)?;
                assert_eq!(Peer::new(stream).channel()?, 1);
                let trigger = Method::read(stream)?;
                trigger.check(1, 50, 30)?;
                assert_eq!(short(trigger.payload(), 6)?.0, "trigger");
                if zero_tag {
                    stream.write_all(&Frame::deliver(1, "consumer", 0)?)?;
                } else {
                    let mut header = [1, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0xce];
                    header[3..7].copy_from_slice(&131_072_u32.to_be_bytes());
                    stream.write_all(&header)?;
                    let close = Method::read(stream)?;
                    close.check(0, 10, 50)?;
                    assert_eq!(&close.1[4..6], &501_u16.to_be_bytes());
                    assert_eq!(stream.read(&mut [0])?, 0);
                }
                Ok(())
            },
            move |broker| {
                Endpoint::guest(broker.addr()).expect("guest").check::<timing::Throughput>(
                    Policy::CLIENT,
                    move |rt| {
                        let conn = rt.connection();
                        let observe = adapter::Adapter::new(rt.port()).connection().observe();
                        rt.block_on(dope_fiber::fiber!('_ => async move {
                            let ready = conn.observe().ready().await.expect("ready");
                            let channel = conn.channels().open(1).await.expect("channel");
                            let error = channel.queue().purge("trigger").await.err().expect("invalid frame");
                            assert!(matches!((zero_tag, error.error()),
                                (false, Error::Frame(frame::Fault::FrameTooLarge {
                                    size: 131_080, max: 131_072,
                                })) |
                                (true, Error::Protocol(wire::Fault::DeliveryTagZero))
                            ), "{error:?}");
                            if !zero_tag {
                                conn.observe().retired(ready.epoch()).await.expect("retired");
                                common::wake::ProtocolExit(observe).await;
                            }
                        })).expect("fiber");
                    },
                );
                broker.finish().expect("broker").expect("protocol");
            },
        ).expect("script");
    }
}
