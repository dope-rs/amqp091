use crate::common::Probe as _;
use crate::common::amqp::Peer;
use crate::common::amqp::app::{Endpoint, Policy};
use crate::common::amqp::wire::{Frame, Method};
use crate::common::basic::{self, returned};
use crate::common::client::{TUNE, check_no_frame};
use dope::manifold::timing;
use dope_amqp091::{config, failure::Error};
use dope_fiber::task::Task;
use dope_test::harness::peer::TcpScript;
use dope_test::turn::TEST;
use std::pin::Pin;
use std::time::Duration;

#[test]
fn close_settles_pending() {
    for cancel in [false, true] {
        TcpScript::with(
            move |stream| {
                stream.read_wait(Some(Duration::from_secs(10)))?;
                Peer::new(stream).open(TUNE)?;
                Peer::new(stream).open_channel(1)?;
                Peer::new(stream).purge(1, "first")?;
                check_no_frame(stream, "RPC ahead of pending purge")?;
                Method::write(stream, 1, 50, 31, &[0; 4])?;
                if cancel {
                    Peer::new(stream).purge(1, "next")?;
                    Method::write(stream, 1, 50, 31, &[0; 4])?;
                } else {
                    Method::receive(stream, 1, 20, 40)?;
                    Method::write(stream, 1, 20, 41, &[])?;
                }
                Peer::new(stream).close()
            },
            |broker| {
                let capacity = config::Capacity::default()
                    .channels(1)
                    .channel(config::Channel::default().methods(2));
                Endpoint::capacity(broker.addr(), capacity)
                    .expect("config")
                    .check::<timing::Throughput>(Policy::CLIENT, |rt| {
                        let conn = rt.connection();
                        rt.block_on(dope_fiber::fiber!('_ => async move {
                            let ready = conn.observe().ready().await.expect("ready");
                            let channel = conn.channels().open(1).await.expect("channel");
                            let mut first = Box::pin(Task::new(channel.queue().purge("first")));
                            let mut close = Box::pin(Task::new(channel.close(200, "done")));
                            let mut next = Box::pin(Task::new(channel.queue().purge("next")));
                            assert!(TEST.poll_once(first.as_mut()).await.is_none());
                            assert!(TEST.poll_once(close.as_mut()).await.is_none());
                            let close = if cancel {
                                drop(close);
                                assert!(TEST.poll_once(next.as_mut()).await.is_none());
                                None
                            } else {
                                assert!(matches!(TEST.poll_once(next.as_mut()).await,
                                    Some(Err(error)) if matches!(error.error(), Error::Closed)));
                                Some(close)
                            };
                            first.as_mut().await.expect("first purge");
                            drop(first);
                            if let Some(mut close) = close {
                                close.as_mut().await.expect("close after purge");
                            } else {
                                next.as_mut().await.expect("purge after cancelled close");
                                drop(next);
                            }
                            conn.control().close(ready, 200, "done").await.expect("close connection");
                        })).expect("fiber");
                    });
                broker.finish().expect("broker").expect("close ordering");
            },
        ).expect("close ordering broker");
    }
}

#[test]
fn cancel_keeps_content() {
    TcpScript::with(
        |stream| {
            stream.read_wait(Some(Duration::from_secs(10)))?;
            Peer::new(stream).open(TUNE)?;
            let channel = Peer::new(stream).channel()?;
            let barrier = Peer::new(stream).channel()?;
            Method::receive(stream, channel, 50, 30)?;
            Method::receive(stream, barrier, 50, 30)?;
            stream.write_all(&returned::method(channel, "", "")?)?;
            stream.write_all(&basic::content_header(channel, 2)?)?;
            stream.write_all(&Frame::try_encode(3, channel, b"a")?)?;
            Method::write(stream, barrier, 50, 31, &[0; 4])?;
            Method::receive(stream, barrier, 50, 30)?;
            stream.write_all(&Frame::try_encode(3, channel, b"b")?)?;
            stream.write_all(&Frame::returned(channel, "", "", &[b"c"], None)?)?;
            Method::write(stream, channel, 50, 31, &[0; 4])?;
            Method::write(stream, barrier, 50, 31, &[0; 4])?;
            Method::receive(stream, channel, 50, 30)?;
            Method::write(stream, channel, 50, 31, &[0; 4])?;
            Peer::new(stream).close()
        },
        |broker| {
            let capacity = config::Capacity::default()
                .channels(2)
                .channel(config::Channel::default().methods(2).returns(2));
            Endpoint::capacity(broker.addr(), capacity)
                .expect("config")
                .check::<timing::Throughput>(Policy::CLIENT, |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let ready = conn.observe().ready().await.expect("ready");
                        let channel = conn.channels().open(1).await.expect("channel");
                        let barrier = conn.channels().open(2).await.expect("barrier channel");
                        let mut first = Box::pin(Task::new(channel.queue().purge("pending")));
                        assert!(TEST.poll_once(first.as_mut()).await.is_none());
                        barrier.queue().purge("partial").await.expect("partial content barrier");
                        {
                            let mut close = Box::pin(Task::new(channel.close(200, "done")));
                            assert!(TEST.poll_once(close.as_mut()).await.is_none());
                            let mut content = Box::pin(Task::new(barrier.queue().purge("closing")));
                            assert!(TEST.poll_once(content.as_mut()).await.is_none());
                            let message = channel.next_return().await.expect("return during unsent close")
                                .expect("completed partial return");
                            assert!(message.body().chunks().flatten().eq(b"ab"));
                            message.release();
                            content.as_mut().await.expect("closing content barrier");
                        }
                        channel.queue().purge("next").await.expect("purge after cancelled close");
                        first.as_mut().await.expect("pending purge");
                        drop(first);
                        let message = channel.next_return().await.expect("return after cancelled close")
                            .expect("retained return");
                        assert!(message.body().chunks().flatten().eq(b"c"));
                        message.release();
                        conn.control().close(ready, 200, "done").await.expect("connection close");
                    })).expect("fiber");
                });
            broker.finish().expect("broker").expect("content close");
        },
    ).expect("content close broker");
}

#[test]
fn waits_for_channel_credit() {
    const SLOTS: usize = 4;
    const CLOSING: u16 = SLOTS as u16 + 1;
    TcpScript::with(
        |stream| {
            TUNE.fill_egress::<SLOTS>(stream, CLOSING, None)?;
            Method::receive(stream, CLOSING, 20, 40)?;
            Method::write(stream, CLOSING, 20, 41, &[])
        },
        |broker| {
            let capacity = config::Capacity::default()
                .channels(usize::from(CLOSING))
                .egress(config::Egress::new(SLOTS, 2048));
            Endpoint::capacity(broker.addr(), capacity)
                .expect("config")
                .tune(config::Tune::default().channel_max(16))
                .check::<timing::Throughput>(Policy::CLIENT, |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        conn.observe().ready().await.expect("ready");
                        let channels = [
                            conn.channels().open(1).await.expect("open"),
                            conn.channels().open(2).await.expect("open"),
                            conn.channels().open(3).await.expect("open"),
                            conn.channels().open(4).await.expect("open"),
                        ];
                        let closing = conn.channels().open(CLOSING).await.expect("closing channel");
                        let mut purges = channels.each_ref()
                            .map(|channel| Box::pin(Task::new(channel.queue().purge("fill"))));
                        let mut close = Box::pin(Task::new(closing.close(200, "OK")));
                        for purge in &mut purges {
                            assert!(TEST.poll_once(purge.as_mut()).await.is_none());
                        }
                        assert!(TEST.poll_once(close.as_mut()).await.is_none(),
                            "close bypassed exhausted outbound credit");
                        for mut purge in purges {
                            purge.as_mut().await.expect("purge");
                        }
                        close.as_mut().await.expect("close after outbound credit release");
                    }))
                    .expect("fiber");
                });
            broker.finish().expect("broker").expect("channel credit");
        },
    )
    .expect("close credit broker");
}

#[test]
fn waits_for_conn_credit() {
    TcpScript::with(
        |stream| {
            TUNE.fill_egress(stream, 2, Some(["fill-1", "fill-2"]))?;
            Peer::new(stream).close()
        },
        |broker| {
            let capacity = config::Capacity::default().egress(config::Egress::new(2, 2048));
            Endpoint::capacity(broker.addr(), capacity)
                .expect("config")
                .check::<timing::Throughput>(Policy::CLIENT, |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let ready = conn.observe().ready().await.expect("ready");
                        let first = conn.channels().open(1).await.expect("first channel");
                        let second = conn.channels().open(2).await.expect("second channel");
                        let mut purges = [
                            Box::pin(Task::new(first.queue().purge("fill-1"))),
                            Box::pin(Task::new(second.queue().purge("fill-2"))),
                        ];
                        let mut close = Task::new(conn.control().close(ready, 200, "done"));
                        for purge in &mut purges {
                            assert!(TEST.poll_once(purge.as_mut()).await.is_none());
                        }
                        assert!(TEST.poll_once(Pin::new(&mut close)).await.is_none(),
                            "connection close bypassed exhausted outbound credit");
                        for mut purge in purges {
                            purge.as_mut().await.expect("purge");
                        }
                        Pin::new(&mut close).await.expect("close after outbound credit release");
                    }))
                    .expect("fiber");
                });
            broker.finish().expect("broker").expect("connection credit");
        },
    )
    .expect("connection close credit broker");
}

#[test]
fn server_is_terminal() {
    TcpScript::with(
        |stream| {
            Peer::new(stream).open(TUNE).expect("handshake");
            Peer::new(stream).open_channel(1).expect("open");
            Method::receive(stream, 1, 50, 30).expect("purge");
            stream.write_all(&Frame::close(1, 404, "closed", 50, 30).expect("close frame"))
                .expect("server channel close");
            Method::receive(stream, 1, 20, 41).expect("close ok");
            let mut byte = [0_u8; 1];
            assert_eq!(stream.read(&mut byte).expect("transport retirement"), 0,
                "Channel.CloseOk must drain before the unrecoverable transport retires");
        },
        |broker| {
            Endpoint::capacity(broker.addr(), config::Capacity::default().channels(1))
                .expect("config")
                .check::<timing::Throughput>(Policy::CLIENT, |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        conn.observe().ready().await.expect("ready");
                        let channel = conn.channels().open_auto().await.expect("open channel");
                        let error = channel.queue().purge("pending").await.err().expect("terminal purge");
                        assert!(matches!(error.error(), Error::Server { reply_code: 404, .. }));
                        let reopen = conn.channels().open_auto().await.err().expect("terminal reopen");
                        assert!(matches!(reopen.error(), Error::Server { reply_code: 404, .. }));
                    })).expect("fiber");
                });
            broker.finish().expect("broker");
        },
    )
    .expect("server channel close broker");
}
