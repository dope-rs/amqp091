use std::{pin::Pin, task::Poll};

use dope::manifold::timing;
use dope_amqp091::failure::Error;
use dope_amqp091::message::property::Properties;
use dope_amqp091::{adapter, failure};
use dope_fiber::task::Task;
use dope_test::harness::peer::TcpScript;
use dope_test::turn::TEST;

use crate::common::Probe as _;
use crate::common::amqp::app::{Endpoint, Policy};
use crate::common::amqp::wire::{Frame, Method};
use crate::common::amqp::{self, Greeting, Peer};
use crate::common::publish::{Blocked, TUNE};

#[test]
fn keeps_reason_exact() {
    TcpScript::with(
        |stream| -> Result<(), amqp::Error> {
            let started = Peer::new(stream)
                .preface()?
                .start(Greeting::PLAIN)?
                .recv()?;
            started.tune(TUNE)?.recv()?.recv()?;
            let mut frames = Method::try_encode(0, 10, 41, &[0])?;
            frames.extend_from_slice(&Method::try_encode(0, 10, 60, b"\x08pressure")?);
            stream.write_all(&frames)?;
            assert_eq!(stream.read(&mut [0])?, 0);
            Ok(())
        },
        |broker| {
            Endpoint::publishing(broker.addr())
                .expect("endpoint configuration")
                .check::<timing::Throughput>(Policy::PUBLISH, |scope| {
                    let amqp = adapter::Adapter::new(scope.port());
                    let conn = scope.connection();
                    let target = scope
                        .block_on(conn.observe().ready())
                        .expect("fiber drive")
                        .expect("AMQP operation must succeed");
                    let props = Properties::default();
                    let attempt = scope
                        .block_on(Blocked {
                            adapter: amqp,
                            target,
                            properties: &props,
                        })
                        .expect("blocked publish drive")
                        .expect("channel reservation");
                    assert!(matches!(attempt,
                        Poll::Ready(Err(error)) if matches!(error.error(),
                            Error::ConnectionBlocked(reason) if reason.as_ref() == "pressure")
                    ));
                });
            broker.finish().expect("broker").expect("blocked publish");
        },
    )
    .expect("broker");
}

#[test]
fn separates_text_credit() {
    use dope_amqp091::config;

    for topology in [0, 8] {
        TcpScript::with(
            move |stream| -> Result<(), amqp::Error> {
                Peer::new(stream).open(TUNE)?;
                Method::receive(stream, 1, 20, 10)?;
                Method::write(stream, 0, 10, 60, b"\x08pressure")?;
                if topology == 0 {
                    return Ok(());
                }
                Method::write(stream, 1, 20, 11, &[0; 4])?;
                Method::receive(stream, 1, 50, 30)?;
                Method::write(stream, 0, 10, 61, &[])?;
                stream.write_all(&Frame::properties(1, b"abc", &[])?)?;
                Method::write(stream, 1, 50, 31, &[0; 4])?;
                Method::receive(stream, 1, 50, 30)?;
                Method::write(stream, 0, 10, 60, b"\x08pressure")
            },
            |broker| {
                let cap = config::Capacity::default()
                    .topology(config::Topology::new(topology))
                    .body(config::Body::default().buffer(Frame::PROPERTY_BYTES));
                Endpoint::capacity(broker.addr(), cap).expect("config").check::<timing::Throughput>(
                    Policy::PUBLISH,
                    |scope| {
                        let conn = scope.connection();
                        scope.block_on(dope_fiber::fiber!('_ => async move {
                            conn.observe().ready().await.expect("ready");
                            let channel = conn.channels().open(1).await;
                            let error = if topology == 0 {
                                channel.err().expect("control text needs topology credit")
                            } else {
                                let channel = channel.expect("channel opened after blocked");
                                let properties = Properties::default();
                                let blocked = channel.basic().publish(Endpoint::request(
                                    "", "blocked", &properties, b"body",
                                )).await.err().expect("blocked publish");
                                let mut returned = Task::new(channel.next_return());
                                assert!(TEST.poll_once(Pin::new(&mut returned)).await.is_none());
                                channel.queue().purge("unblock").await.expect("unblock purge");
                                conn.observe().unblocked().await.expect("unblocked");
                                let returned = Pin::new(&mut returned).await.expect("return operation")
                                    .expect("returned properties before error drop");
                                assert_eq!(returned.properties().content_type(), Some("abc"));
                                assert!(matches!(blocked.error(), Error::ConnectionBlocked(reason)
                                    if reason.as_ref() == "pressure"));
                                let error = channel.queue().purge("full").await
                                    .err().expect("retained reason fills topology credit");
                                returned.release();
                                drop(blocked);
                                error
                            };
                            assert!(matches!(error.error(), Error::Resident {
                                target: failure::wire::Allocation::Short,
                                error: failure::wire::Resident::Budget { required, available: 0 },
                            } if required.get() == 8));
                        })).expect("AMQP fiber must complete");
                    },
                );
                broker.finish().expect("broker").expect("control text");
            },
        )
        .expect("broker");
    }
}

#[test]
fn crossed_flow() {
    use dope_amqp091::protocol::method::Kind;

    TcpScript::with(
        |stream| -> Result<(), amqp::Error> {
            Peer::new(stream).open(TUNE)?;
            Peer::new(stream).open_channel(1)?;
            for active in [0, 1] {
                let request = Method::receive(stream, 1, 20, 20)?;
                assert_eq!(&request.payload()[4..], &[active]);
                Method::write(stream, 1, 20, 20, &[active])?;
                let reply = Method::receive(stream, 1, 20, 21)?;
                assert_eq!(&reply.payload()[4..], &[active]);
                Method::write(stream, 1, 20, 21, &[1 - active])?;
            }
            Method::receive(stream, 1, 50, 30)?;
            Method::write(stream, 1, 20, 21, &[1])?;
            Peer::new(stream).check_close(504)
        },
        |broker| {
            Endpoint::publishing(broker.addr())
                .expect("endpoint")
                .check::<timing::Throughput>(Policy::PUBLISH, |scope| {
                    let conn = scope.connection();
                    scope.block_on(dope_fiber::fiber!('_ => async move {
                        conn.observe().ready().await.expect("ready");
                        let channel = conn.channels().open(1).await.expect("channel");
                        assert!(channel.set_flow(false).await.expect("pause request"));
                        let mut outbound = Task::new(channel.flow());
                        assert!(TEST.poll_once(Pin::new(&mut outbound)).await.is_none());
                        assert!(!channel.set_flow(true).await.expect("resume request"));
                        Pin::new(&mut outbound).await.expect("server resumed publishing");
                        let error = channel.queue().purge("q").await.err().expect("wrong reply");
                        assert!(matches!(error.error(), Error::Protocol(
                            failure::wire::Fault::ChanResponse {
                                channel: 1,
                                expected: Some(Kind::QueuePurge),
                                actual: Kind::FlowOk,
                            }
                        )));
                    })).expect("flow drive");
                });
            broker.finish().expect("broker").expect("crossed flow");
        },
    )
    .expect("broker");
}

#[test]
fn close_wakes_flow() {
    use dope_fiber::task::{batch::Join, batch::Pool};

    TcpScript::with(
        |stream| -> Result<(), amqp::Error> {
            Peer::new(stream).open(TUNE)?;
            Peer::new(stream).open_channel(1)?;
            Method::receive(stream, 1, 50, 30)?;
            Method::write(stream, 0, 10, 60, b"\x08pressure")?;
            Method::write(stream, 1, 20, 20, &[0])?;
            Method::write(stream, 1, 50, 31, &[0; 4])?;
            Method::receive(stream, 1, 20, 21)?;
            Method::receive(stream, 0, 10, 50)?;
            assert_eq!(stream.read(&mut [0])?, 0);
            Ok(())
        },
        |broker| {
            Endpoint::publishing(broker.addr()).expect("endpoint configuration").check::<timing::Throughput>(
                Policy::PUBLISH,
                |scope| {
                    let conn = scope.connection();
                    scope
                        .block_on(dope_fiber::fiber!('_ => async move {
                            let ready = conn.observe().ready().await.expect("ready");
                            let channel = conn.channels().open(1).await.expect("channel");
                            channel.queue().purge("fence").await.expect("flow fence");
                            let channel = &channel;
                            let turn = std::array::from_fn::<_, 3, _>(|index| {
                                dope_fiber::fiber!('_ => async move {
                                    match index {
                                        0 => conn.observe().unblocked().await.expect("unblocked wake"),
                                        1 => {
                                            let error = channel.flow().await.err().expect("closed flow");
                                            assert!(matches!(error.error(), Error::Closed));
                                        }
                                        _ => conn.control().start(ready, 200, "done").await
                                            .expect("close admission"),
                                    }
                                })
                            });
                            let mut pool = Pool::<3>::acquire().await.expect("waiter pool");
                            Join::from_array(&mut pool, turn).await.expect("flow wakes");
                        }))
                        .expect("flow wake deadline");
                },
            );
            broker.finish().expect("broker").expect("flow close");
        },
    )
    .expect("broker");
}
