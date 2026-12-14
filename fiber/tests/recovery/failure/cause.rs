use crate::common::amqp::app::{Endpoint, Policy};
use crate::common::amqp::wire::Method;
use crate::common::amqp::{Error, Greeting, Peer};
use crate::common::recovery::TUNE;
use dope::manifold::timing;
use dope_amqp091::{config, failure};
use dope_fiber::task::PollFn;
use dope_test::harness::peer::{AcceptScript, TcpScript};
use std::task::Poll;
use std::time::Duration;

#[test]
fn keeps_close_at_capacity() {
    TcpScript::with(
        |stream| -> Result<(), Error> {
            stream.read_wait(Some(Duration::from_secs(10)))?;
            Peer::new(stream)
                .preface()?
                .start(Greeting::PLAIN)?
                .recv()?;
            let mut batch = Method::try_encode(0, 10, 20, &[0; 4])?;
            batch.extend_from_within(..);
            batch.extend_from_slice(&Method::try_encode(0, 10, 50, &[1, 147, 0, 0, 10, 0, 40])?);
            stream.write_all(&batch)?;
            assert_eq!(stream.read(&mut [0])?, 0, "full egress must be discarded");
            Ok(())
        },
        |broker| {
            let capacity = config::Capacity::default().egress(config::Egress::new(2, 4096));
            Endpoint::capacity(broker.addr(), capacity)
                .expect("capacity")
                .check::<timing::Throughput>(Policy::recovery(16), |rt| {
                    let conn = rt.connection();
                    let error = rt
                        .block_on(conn.observe().ready())
                        .expect("ready observation")
                        .err()
                        .expect("broker refused opening");
                    std::assert_matches!(
                        error.error(),
                        failure::Error::Server {
                            reply_code: 403,
                            class_id: 10,
                            method_id: 40,
                            ..
                        }
                    );
                });
            broker.finish().expect("join").expect("broker");
        },
    )
    .expect("full egress broker");
}

#[test]
fn retains_disconnect_cause() {
    const CODE: u16 = 320;
    const TEXT: &str = "scenario rollover";
    AcceptScript::with(
        |acceptor| -> Result<(), Error> {
            let mut first = TUNE.accept(acceptor, 10)?;
            Method::receive(&mut first, 1, 20, 10)?;
            let size = u8::try_from(TEXT.len()).expect("short text");
            Method::write_parts(
                &mut first,
                0,
                10,
                50,
                &[&CODE.to_be_bytes(), &[size], TEXT.as_bytes(), &[0; 4]],
            )?;
            Method::receive(&mut first, 0, 10, 51)?;
            drop(first);

            let second = TUNE.accept(acceptor, 10)?;
            while second.read(&mut [0; 256])? != 0 {}
            Ok(())
        },
        |broker| {
            Endpoint::guest(broker.addr())
                .expect("endpoint")
                .check::<timing::Throughput>(Policy::recovery(16), |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let ready = conn.observe().ready().await.expect("first ready");
                        assert!(conn.channels().open_in(ready, 1).await.is_err());
                        conn.observe().ready().await.expect("reconnected ready");
                        PollFn::new(|context| {
                            let view = conn.observe().read(context.region_token());
                            assert_eq!(view.generation(), 2);
                            let cause = view.last_exit().expect("disconnect cause");
                            assert_eq!(cause.generation(), 1);
                            std::assert_matches!(cause.error(), failure::Error::Server {
                                reply_code: CODE, reply_text, class_id: 0, method_id: 0,
                            } if reply_text.as_ref() == TEXT);
                            Poll::Ready(())
                        }).await;
                    }))
                    .expect("disconnect observation");
                });
            broker.finish().expect("join").expect("broker");
        },
    )
    .expect("scripted broker");
}
