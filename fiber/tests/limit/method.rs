use std::time::Duration;

use dope::core::driver::schedule::ready::wake::queue;
use dope::manifold::timing;
use dope_amqp091::message::property::Properties;
use dope_amqp091::{adapter, config, failure};
use dope_fiber::task::Task;
use dope_test::harness::peer::{self, AcceptScript, TcpScript};
use dope_test::turn::TEST;

use crate::common;

use common::Probe as _;
use common::amqp::app::{Endpoint, Policy};
use common::amqp::wire::Method;
use common::amqp::{Error, Peer};
use common::client::{Redial, TUNE};

static STREAMED_BODY: [u8; 64 * 1024] = [0; 64 * 1024];

#[test]
fn drop_releases_capacity() {
    TcpScript::with(
        |stream| {
            Peer::new(stream).open(TUNE)?;
            Peer::new(stream).open_channel(1)?;
            for name in ["first", "third"] {
                Peer::new(stream).purge(1, name)?;
                Method::write(stream, 1, 50, 31, &[0; 4])?;
            }
            Ok::<_, Error>(())
        },
        |broker| {
            let cap = config::Capacity::default().channel(config::Channel::default().methods(2));
            Endpoint::capacity(broker.addr(), cap)
                .expect("config")
                .check::<timing::Throughput>(Policy::CLIENT, |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        conn.observe().ready().await.expect("ready");
                        let channel = conn.channels().open(1).await.expect("open channel");
                        let mut first = Box::pin(Task::new(channel.queue().purge("first")));
                        assert!(TEST.poll_once(first.as_mut()).await.is_none());
                        let mut second = Box::pin(Task::new(channel.queue().purge("second")));
                        assert!(TEST.poll_once(second.as_mut()).await.is_none());
                        let result = channel.queue().purge("overflow").await;
                        assert!(matches!(result, Err(ref error) if matches!(
                            error.error(), failure::Error::Capacity(failure::wire::Capacity::Method)
                        )));
                        drop(second);
                        let mut third = Box::pin(Task::new(channel.queue().purge("third")));
                        assert!(TEST.poll_once(third.as_mut()).await.is_none());
                        first.as_mut().await.expect("first purge");
                        drop(first);
                        third.as_mut().await.expect("third purge");
                    }))
                    .expect("fiber");
                });
            broker.finish().expect("broker").expect("purge sequence");
        },
    )
    .expect("spawn method-capacity broker");
}

#[test]
fn queues_after_stream() {
    TcpScript::with(
        |stream| {
            Peer::new(stream).open(TUNE)?;
            Peer::new(stream).open_channel(1)?;
            Peer::new(stream).publish(1, "streamed", &STREAMED_BODY)?;
            Peer::new(stream).purge(1, "after-stream")?;
            Method::write(stream, 1, 50, 31, &[0; 4])?;
            Peer::new(stream).publish(1, "small", b"x")?;
            Peer::new(stream).publish(1, "empty", b"")?;
            Peer::new(stream).close()
        },
        |broker| {
            let cap = config::Capacity::default().egress(config::Egress::new(1, 1024));
            Endpoint::capacity(broker.addr(), cap).expect("config").check::<timing::Throughput>(
                Policy::CLIENT,
                |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let ready = conn.observe().ready().await.expect("ready");
                        let channel = conn.channels().open(1).await.expect("open channel");
                        let properties = Properties::default();
                        let request = Endpoint::request("", "streamed", &properties, &STREAMED_BODY);
                        let mut streamed = Box::pin(Task::new(channel.basic().publish(request)));
                        assert!(TEST.poll_once(streamed.as_mut()).await.is_none());
                        let mut queued = Box::pin(Task::new(channel.queue().purge("after-stream")));
                        assert!(TEST.poll_once(queued.as_mut()).await.is_none());
                        streamed.as_mut().await.expect("streamed publish");
                        drop(streamed);
                        queued.as_mut().await.expect("serialized purge");
                        drop(queued);
                        for (key, body) in [("small", b"x".as_slice()), ("empty", b"")] {
                            let request = Endpoint::request("", key, &properties, body);
                            channel.basic().publish(request).await.expect("publish");
                        }
                        conn.control().close(ready, 200, "OK").await.expect("close");
                    })).expect("fiber");
                },
            );
            broker.finish().expect("broker").expect("publish sequence");
        },
    )
    .expect("spawn outbound-capacity broker");
}

#[test]
fn drop_quarantines_borrow() {
    AcceptScript::with(
        |acceptor| {
            let mut first = TUNE.accept(acceptor, 10)?;
            Peer::new(&mut first).open_channel(1)?;
            Method::receive(&mut first, 1, 60, 40)?;
            Method::write(&mut first, 0, 10, 60, b"\x04sent")?;
            let mut bytes = [0; 4096];
            loop {
                match first.read(&mut bytes) {
                    Ok(0) => break,
                    Ok(_) => {}
                    Err(peer::Error::Syscall(error)) if error.is_reset() => break,
                    Err(error) => return Err(Error::Io(error)),
                }
            }
            drop(first);
            let mut second = TUNE.accept(acceptor, 10)?;
            Peer::new(&mut second).open_channel(1)?;
            assert_eq!(second.read(&mut [0])?, 0);
            Ok(())
        },
        |broker| {
            let cap = config::Capacity::default().egress(config::Egress::new(2, 1024));
            Endpoint::capacity(broker.addr(), cap).expect("config").check::<timing::Throughput>(
                Policy::CLIENT,
                |rt| {
                    let conn = rt.connection();
                    let observe = adapter::Adapter::new(rt.port()).connection().observe();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let ready = conn.observe().ready().await.expect("ready");
                        let channel = conn.channels().open(1).await.expect("open channel");
                        let properties = Properties::default();
                        let mut body = [7; 2048];
                        let request = Endpoint::request("", "cancelled", &properties, &body);
                        let mut publishing = Box::pin(Task::new(channel.basic().publish(request)));
                        assert!(TEST.poll_once(publishing.as_mut()).await.is_none());
                        common::wake::Blocked(observe).await;
                        drop(publishing);
                        body.fill(0);

                        conn.observe().retired(ready.epoch()).await.expect("cancelled publish retirement");
                        conn.observe().ready().await.expect("reconnected ready");
                        common::wake::CancelExit(observe).await;
                    })).expect("fiber");
                },
            );
            broker.finish().expect("broker").expect("publish cancellation");
        },
    )
    .expect("spawn publish-cancellation broker");
}

#[test]
fn abort_discards_partial() {
    AcceptScript::with(
        |acceptor| {
            let mut stream = TUNE.accept(acceptor, 10)?;
            Peer::new(&mut stream).open_channel(1)?;
            match stream.read(&mut [0]) {
                Ok(read) => assert_eq!(read, 0, "aborted publication reached the wire"),
                Err(peer::Error::Syscall(error)) if error.is_reset() => {}
                Err(error) => return Err(Error::Io(error)),
            }
            drop(stream);
            assert_eq!(Redial::observe(acceptor)?, Redial::Elapsed);
            Ok(())
        },
        |broker| {
            let cap = config::Capacity::default().egress(config::Egress::new(1, 1024));
            Endpoint::capacity(broker.addr(), cap)
                .expect("config")
                .shutdown(broker.completion())
                .check::<timing::Throughput>(Policy::new(1, 0, Duration::from_secs(10)), |rt| {
                    let conn = rt.connection();
                    let observe = adapter::Adapter::new(rt.port()).connection().observe();
                    rt.shutdown(dope_fiber::fiber!('_ => async move {
                        common::wake::Live(observe).await;
                        let ready = conn.observe().ready().await.expect("ready");
                        let channel = conn.channels().open_in(ready, 1).await.expect("channel");
                        let properties = Properties::default();
                        let request = Endpoint::request("", "aborted", &properties, b"body");
                        let result = channel.basic().publish(request).await;
                        assert!(matches!(result, Err(failure::Runtime::Local(
                            failure::Error::Queue(queue::Error::Full { .. })
                        ))));
                        common::wake::Failed(observe).await;
                        let error = conn.observe().ready().await.err().expect("permanent abort");
                        let failure::Runtime::Terminal(cause) = error else {
                            panic!("missing terminal cause");
                        };
                        assert_eq!(cause.generation(), 1);
                        assert!(matches!(cause.error(), failure::Error::Disconnected(
                            failure::Reason::Protocol
                        )));
                    }))
                    .expect("broker completion")
                    .expect("AMQP fiber must complete");
                });
            broker.finish().expect("broker").expect("publish abort");
        },
    )
    .expect("spawn publish-abort broker");
}
