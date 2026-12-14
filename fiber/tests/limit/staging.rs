use crate::common::Probe as _;
use crate::common::amqp::Error;
use crate::common::amqp::app::{Endpoint, Policy};
use crate::common::basic::returned;
use dope::manifold::timing;
use dope_amqp091::{
    config,
    message::{field::view, property::Properties},
};
use dope_fiber::task::Join;
use dope_fiber::task::Task;
use dope_test::harness::peer::TcpScript;
use dope_test::turn::TEST;

static STAGING_HELD: [u8; 96 * 1024] = [0x5a; 96 * 1024];
static STAGING_NEXT: [u8; 96 * 1024] = [0xa5; 96 * 1024];
static STAGING_BOUNDARY: [u8; 131_072 - 22] = [0x69; 131_072 - 22];
use crate::common::amqp::Peer;
use crate::common::amqp::wire::{Frame, Method};
use crate::common::client::TUNE;

#[test]
fn retains_staged_frames() {
    TcpScript::with(
        |stream| {
            Peer::new(stream).open(TUNE)?;
            let channel = Peer::new(stream).channel()?;
            let frames =
                returned::frames(channel, "", "", &[&STAGING_HELD, &STAGING_NEXT], 0, &[])?;
            stream.write_all(&frames).map_err(Error::Io)?;
            Peer::new(stream).close()
        },
        |broker| {
            let capacity = config::Capacity::new(
                1,
                config::Channel::new(1, 0, 0, 0, 1),
                config::Body::default().buffer(256 * 1024),
                config::Egress::new(4, 4096),
            );
            Endpoint::capacity(broker.addr(), capacity).expect("config").check::<timing::Throughput>(
                Policy::CLIENT,
                |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let ready = conn.observe().ready().await.expect("ready");
                        let channel = conn.channels().open(1).await.expect("channel");
                        let message = channel.next_return().await.expect("message").expect("complete message");
                        assert!(message.body().chunks().eq([&STAGING_HELD[..], &STAGING_NEXT[..]]));
                        message.release();
                        conn.control().close(ready, 200, "OK").await.expect("close");
                    }))
                    .expect("fiber");
                },
            );
            broker
                .finish()
                .expect("broker completion")
                .expect("broker I/O");
        },
    )
    .expect("scripted broker");
}

#[test]
fn reclaims_body_staging() {
    for (first, second, early) in [(98304, 98304, false), (58566, 93818, true)] {
        let first = &STAGING_HELD[..first];
        let second = &STAGING_NEXT[..second];
        TcpScript::with(
        move |stream| {
            Peer::new(stream).open(TUNE)?;
            Peer::new(stream).open_channel(1)?;
            let initial = returned::frames(1, "", "", &[first], 0, &[])?;
            let cut = initial.len() - first.len();
            stream.write_all(&initial[..cut])?;
            Method::receive(stream, 1, 50, 30)?;
            stream.write_all(&initial[cut..])?;
            drop(initial);
            Method::write(stream, 1, 50, 31, &[0; 4])?;
            Method::receive(stream, 1, 50, 30)?;
            let frames = returned::frames(1, "", "", &[second], 0, &[])?;
            let split = frames.len() - second.len();
            let mut prefix = Method::try_encode(1, 50, 31, &[0; 4])?;
            prefix.extend_from_slice(&frames[..split]);
            stream.write_all(&prefix)?;
            Method::receive(stream, 1, 50, 30)?;
            stream.write_all(&frames[split..])?;
            Method::write(stream, 1, 50, 31, &[0; 4])?;
            Peer::new(stream).close()
        },
        move |broker| {
            let capacity = config::Capacity::default()
                .channels(1)
                .channel(config::Channel::new(1, 0, 1, 4, 2))
                .body(config::Body::default().buffer(first.len() + second.len()).retention(0, usize::MAX));
            Endpoint::capacity(broker.addr(), capacity).expect("config").check::<timing::Throughput>(
                Policy::CLIENT, |rt| {
                let conn = rt.connection();
                rt.block_on(dope_fiber::fiber!('_ => async move {
                    let ready = conn.observe().ready().await.expect("ready");
                    let channel = conn.channels().open(1).await.expect("channel");
                    let mut held = Box::pin(Task::new(channel.next_return()));
                    assert!(TEST.poll_once(held.as_mut()).await.is_none());
                    let (first_barrier, result) = Join::new(channel.queue().purge("first"), held.as_mut()).await;
                    drop(held);
                    first_barrier.expect("first barrier");
                    let held = result.expect("held operation").expect("held return");
                    assert!(held.body() == first[..]);
                    let held = (!early).then_some(held);
                    let mut next = Box::pin(Task::new(channel.next_return()));
                    assert!(TEST.poll_once(next.as_mut()).await.is_none());
                    channel.queue().purge("next").await.expect("prefix barrier");
                    assert!(TEST.poll_once(next.as_mut()).await.is_none(), "staging pressure must preserve the generation");
                    if let Some(held) = held { held.release(); }
                    let (released, result) = Join::new(channel.queue().purge("release"), next.as_mut()).await;
                    drop(next);
                    released.expect("release barrier");
                    let next = result.expect("resumed operation").expect("resumed return");
                    assert!(next.body() == second[..]);
                    next.release();
                    conn.control().close(ready, 200, "OK").await.expect("close");
                })).expect("fiber");
            },
            );
            broker.finish().expect("broker completion").expect("broker I/O");
        },
    ).expect("scripted broker");
    }
}

#[test]
fn reclaims_header_staging() {
    for early in [false, true] {
        TcpScript::with(
            move |stream| {
                Peer::new(stream).open(TUNE)?;
                let channel = Peer::new(stream).channel()?;
                stream.write_all(&returned::frames(channel, "", "", &[&STAGING_BOUNDARY], 0, &[])?)?;
                Method::receive(stream, channel, 50, 30)?;
                let bytes = u32::try_from(STAGING_BOUNDARY.len()).map_err(Error::Length)?;
                let header = Frame::table(channel, 0, bytes)?;
                let mut prefix = Method::try_encode(channel, 50, 31, &[0; 4])?;
                prefix.extend_from_slice(&returned::method(channel, "", "")?);
                prefix.extend_from_slice(&header[..3]);
                stream.write_all(&prefix)?;
                stream.write_all(&header[3..7])?;
                Peer::new(stream).publish(channel, "header", &[])?;
                stream.write_all(&header[7..])?;
                Peer::new(stream).close()
            },
            |broker| {
                let bytes = STAGING_BOUNDARY.len() + if early { 0 } else { 8 };
                let share = if early { (usize::MAX, 0) } else { (0, usize::MAX) };
                let capacity = config::Capacity::default()
                    .channels(1)
                    .channel(config::Channel::new(1, 0, 1, 4, 2))
                    .body(config::Body::default().buffer(bytes).retention(share.0, share.1));
                Endpoint::capacity(broker.addr(), capacity).expect("config").check::<timing::Throughput>(
                    Policy::CLIENT, |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let ready = conn.observe().ready().await.expect("ready");
                        let channel = conn.channels().open(1).await.expect("channel");
                        let held = channel.next_return().await.expect("first operation").expect("first return");
                        assert!(held.body() == STAGING_BOUNDARY[..]);
                        let held = (!early).then_some(held);
                        let mut next = Box::pin(Task::new(channel.next_return()));
                        assert!(TEST.poll_once(next.as_mut()).await.is_none());
                        channel.queue().purge("prefix").await.expect("prefix reply");
                        channel.basic().publish(Endpoint::request("", "header", &Properties::default(), &[]))
                            .await.expect("header publication");
                        if let Some(held) = held {
                            assert!(TEST.poll_once(next.as_mut()).await.is_none());
                            held.release();
                        }
                        let next = { let output = next.as_mut().await; drop(next); output }.expect("header operation").expect("header return");
                        assert!(next.body().is_empty());
                        let properties = next.properties();
                        let mut headers = properties.headers().expect("headers").iter();
                        let Some(("x", view::Value::String(value))) = headers.next() else { panic!("header value") };
                        assert_eq!(value.len(), STAGING_BOUNDARY.len() - 11);
                        assert!(value.iter().all(|byte| *byte == b'x'));
                        assert!(headers.next().is_none());
                        next.release();
                        conn.control().close(ready, 200, "OK").await.expect("close");
                    })).expect("fiber");
                },
                );
                broker
                    .finish()
                    .expect("broker completion")
                    .unwrap_or_else(|error| panic!("broker I/O, release_early={early}: {error:?}"));
            },
        ).expect("scripted broker");
    }
}
