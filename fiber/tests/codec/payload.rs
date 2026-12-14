use crate::common::Probe as _;
use crate::common::amqp::Peer;
use crate::common::amqp::app::{Endpoint, Policy};
use crate::common::amqp::wire::Method;
use dope::manifold::timing;

use dope_fiber::task::Task;
use dope_test::turn::TEST;

use crate::common::basic::returned;
use crate::common::client::TUNE;
use dope_amqp091::config;
use dope_test::alloc::Tracker;
use dope_test::harness::peer::TcpScript;

#[test]
fn preserves_owners() {
    TcpScript::with(
        |stream| {
            Peer::new(stream).open(TUNE)?;
            Peer::new(stream).open_channel(1)?;
            for (index, chunks) in [
                &[b"ab".as_slice(), b"cd".as_slice()][..],
                &[b"ef".as_slice(), b"gh".as_slice(), b"ij".as_slice()][..],
                &[b"kl".as_slice()][..],
            ].into_iter().enumerate() {
                Method::receive(stream, 1, 50, 30)?;
                Method::write(stream, 1, 50, 31, &[0; 4])?;
                stream.write_all(&returned::frames(1, "", "", chunks, 0, &[])?)?;
                if index == 0 {
                    Method::receive(stream, 1, 50, 30)?;
                    Method::write(stream, 1, 50, 31, &[0; 4])?;
                }
            }
            Peer::new(stream).close()
        },
        |broker| {
            let cap = config::Capacity::default()
                .channels(1)
                .channel(config::Channel::new(1, 0, 0, 0, 2))
                .body(config::Body::new(10, 16, 2));
            Endpoint::capacity(broker.addr(), cap).expect("config").check::<timing::Throughput>(
                Policy::CLIENT,
                |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                    let ready = conn.observe().ready().await.expect("ready");
                    let chan = conn.channels().open(1).await.expect("channel");
                    {
                        let mut first = Box::pin(Task::new(chan.next_return()));
                        assert!(TEST.poll_once(first.as_mut()).await.is_none());
                        chan.queue().purge("first").await.expect("first barrier");
                        chan.queue().purge("processed").await.expect("return processed before cancellation");
                    }
                    let first = chan.next_return().await.expect("replacement receiver").expect("first body");
                    assert_eq!(first.body().as_slice(), Some(b"abcd".as_slice()));
                    assert!(first.body().chunks().eq([b"abcd".as_slice()]));
                    assert!(first.body() == b"abcd"[..]);
                    let mut second = Box::pin(Task::new(chan.next_return()));
                    assert!(TEST.poll_once(second.as_mut()).await.is_none());
                    chan.queue().purge("second").await.expect("second barrier");
                    let second = { let output = second.as_mut().await; drop(second); output }.expect("second receive").expect("second body");
                    assert_eq!(second.body().len(), 6);
                    assert_eq!(second.body().as_slice(), None);
                    assert!(second.body().chunks().eq([b"ef", b"gh", b"ij"]));
                    assert!(second.body() == b"efghij"[..]);
                    assert!(second.body() != b"efgh"[..]);
                    assert!(second.body() != b"efghXj"[..]);
                    assert_eq!(second.body().try_to_vec().expect("copy body"), b"efghij");
                    assert_eq!(first.body().as_slice(), Some(b"abcd".as_slice()));
                    let ((), count) = Tracker::usage(|| { second.release(); first.release(); });
                    assert_eq!(count, (0, 0));
                    let mut third = Box::pin(Task::new(chan.next_return()));
                    assert!(TEST.poll_once(third.as_mut()).await.is_none());
                    chan.queue().purge("reuse").await.expect("release barrier");
                    let third = { let output = third.as_mut().await; drop(third); output }.expect("third receive").expect("reused storage");
                    assert_eq!(third.body().as_slice(), Some(b"kl".as_slice()));
                    third.release();
                    conn.control().close(ready, 200, "done").await.expect("close");
                })).expect("fiber");
                },
            );
            broker.finish().expect("broker completion").expect("broker I/O");
        },
    ).expect("broker");
}

#[test]
fn empty_needs_no_credit() {
    TcpScript::with(
        |stream| {
            Peer::new(stream).open(TUNE)?;
            Peer::new(stream).open_channel(1)?;
            Method::receive(stream, 1, 50, 30)?;
            Method::write(stream, 1, 50, 31, &[0; 4])?;
            stream.write_all(&returned::frames(
                1,
                "",
                "",
                &[],
                (1 << 12) | (1 << 11) | (1 << 6),
                &[2, 9, 0, 0, 0, 0, 0, 0, 0, 42],
            )?)?;
            Peer::new(stream).close()
        },
        |broker| {
            let cap = config::Capacity::default()
                .channels(1)
                .channel(config::Channel::new(1, 0, 0, 0, 1))
                .body(config::Body::new(0, 0, 0));
            Endpoint::capacity(broker.addr(), cap).expect("config").check::<timing::Throughput>(
                Policy::CLIENT,
                |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let ready = conn.observe().ready().await.expect("ready");
                        let chan = conn.channels().open(1).await.expect("channel");
                        let mut body = Box::pin(Task::new(chan.next_return()));
                        assert!(TEST.poll_once(body.as_mut()).await.is_none());
                        chan.queue().purge("empty").await.expect("barrier");
                        let body = { let output = body.as_mut().await; drop(body); output }.expect("receive").expect("empty body");
                        assert!(body.body().is_empty());
                        assert_eq!(body.body().as_slice(), Some([].as_slice()));
                        assert_eq!(body.body().chunks().next(), None);
                        assert!(body.body() == b""[..]);
                        assert!(body.body().try_to_vec().expect("copy empty body").is_empty());
                        assert_eq!(body.properties().delivery(), Some(2));
                        assert_eq!(body.properties().priority(), Some(9));
                        assert_eq!(body.properties().timestamp, Some(42));
                        let ((), count) = Tracker::usage(|| body.release());
                        assert_eq!(count, (0, 0));
                        conn.control().close(ready, 200, "done").await.expect("close");
                    }))
                    .expect("fiber");
                },
            );
            broker.finish().expect("broker completion").expect("broker I/O");
        },
    )
    .expect("broker");
}
