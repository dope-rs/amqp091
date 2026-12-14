use crate::common;

use common::Probe as _;
use common::amqp::{
    self, Peer, Tune,
    app::{Endpoint, Policy},
    wire::Method,
};
use common::recovery::fault::Violation;
use dope::manifold::timing;
use dope_amqp091::{
    adapter, config,
    failure::{Error, Runtime},
    protocol::wire::frame,
};
use dope_fiber::task::Task;
use dope_test::{harness::peer::AcceptScript, turn::TEST};

#[test]
fn reports_close_code() {
    let mut large = [1, 0, 0, 0, 0, 0, 0];
    large[3..].copy_from_slice(&5000_u32.to_be_bytes());
    let unknown = Method::try_encode(0, 10, 999, &[]).expect("unknown method");
    let short = Method::try_encode(0, 10, 60, &[2, b'x']).expect("truncated text");
    let flow = Method::try_encode(7, 20, 20, &[1]).expect("flow");
    for (trigger, max, code) in [
        (large.as_slice(), 4096, 501),
        (&[8, 0, 1, 0, 0, 0, 0], 4096, 503),
        (&[8, 0, 0, 0, 0, 0, 1], 4096, 501),
        (&[2, 0, 0, 0, 0, 0, 0], 4096, 504),
        (&unknown, 131_072, 503),
        (&short, 131_072, 502),
        (&flow, 131_072, 504),
    ] {
        AcceptScript::with(
            move |peer| Violation::Reply { trigger, max, code }.serve(peer),
            |broker| {
                Endpoint::guest(broker.addr())
                    .expect("guest")
                    .check::<timing::Throughput>(Policy::recovery(16), |rt| {
                        let conn = rt.connection();
                        rt.block_on(dope_fiber::fiber!('_ => async move {
                            let ready = conn.observe().ready().await.expect("ready");
                            assert!(conn.channels().open_in(ready, 1).await.is_err());
                            conn.observe().retired(ready.epoch()).await.expect("retired");
                        }))
                        .expect("fiber");
                    });
                broker.finish().expect("broker").expect("protocol");
            },
        )
        .expect("script");
    }
}

#[test]
fn close_stops_replay() {
    AcceptScript::with(
        |peer| -> Result<(), amqp::Error> {
            let tune = Tune::new(16, 131_072, 1);
            let mut first = Violation::open(peer, tune)?;
            for id in 1..=2 {
                assert_eq!(Peer::new(&mut first).channel()?, id);
            }
            Method::read(&mut first)?.check(1, 50, 30)?;
            drop(first);

            let mut second = Violation::open(peer, tune)?;
            let open = Method::read(&mut second)?;
            let id = open.channel();
            assert!(matches!(id, 1 | 2));
            open.check(id, 20, 10)?;
            let mut reply = Method::try_encode(id, 20, 11, &[0; 4])?;
            reply.extend_from_slice(&Method::try_encode(0, 10, 999, &[])?);
            second.write_all(&reply)?;
            let mut close = Method::read(&mut second)?;
            if close.channel() != 0 {
                close.check(3 - id, 20, 10)?;
                close = Method::read(&mut second)?;
            }
            close.check(0, 10, 50)?;
            assert_eq!(second.read(&mut [0])?, 0);
            Ok(())
        },
        |broker| {
            Endpoint::guest(broker.addr())
                .expect("guest")
                .tune(config::Tune::default().heartbeat(1))
                .shutdown(broker.completion())
                .check::<timing::Throughput>(Policy::recovery(16), |rt| {
                    let conn = rt.connection();
                    let observe = adapter::Adapter::new(rt.port()).connection().observe();
                    rt.shutdown(dope_fiber::fiber!('_ => async move {
                        let first = conn.channels().open(1).await.expect("first channel");
                        conn.channels().open(2).await.expect("second channel");
                        assert!(first.queue().purge("retained").await.is_err());
                        let error = conn.observe().ready().await.err().expect("failed replay");
                        std::assert_matches!(error.error(), Error::UnknownMethod {
                            class_id: 10, method_id: 999,
                        });
                        common::wake::ReplayFailed(observe).await;
                    }))
                    .expect("broker shutdown")
                    .expect("fiber");
                });
            broker.finish().expect("broker").expect("protocol");
        },
    )
    .expect("script");
}

#[test]
fn stops_without_redial() {
    for (case, fault) in [
        (Violation::InvalidEnd, frame::Violation::InvalidEnd(0)),
        (
            Violation::UndefinedType(99),
            frame::Violation::UndefinedType(99),
        ),
    ] {
        AcceptScript::with(
            move |peer| case.serve(peer),
            move |broker| {
                Endpoint::guest(broker.addr()).expect("guest")
                    .shutdown(broker.completion())
                    .check::<timing::Throughput>(Policy::recovery(16), move |rt| {
                        let conn = rt.connection();
                        let early = matches!(case, Violation::UndefinedType(_));
                        let result = rt.shutdown(dope_fiber::fiber!('_ => async move {
                            let ready = conn.observe().ready().await.expect("epoch");
                            if early {
                                let mut wait = Box::pin(Task::new(conn.observe().retired(ready.epoch())));
                                assert!(TEST.poll_once(wait.as_mut()).await.is_none());
                                assert!(conn.channels().open_in(ready, 1).await.is_err());
                                wait.as_mut().await.expect("early retirement");
                            } else {
                                assert!(conn.channels().open_in(ready, 1).await.is_err());
                                conn.observe().retired(ready.epoch()).await.expect("late retirement");
                            }
                            conn.observe().epoch().await
                        })).expect("broker completion").expect("fiber");
                        let error = result.err().expect("fatal violation");
                        if early {
                            let Runtime::Terminal(cause) = &error else {
                                panic!("missing terminal cause")
                            };
                            assert_eq!(cause.generation(), 1);
                        }
                        std::assert_matches!(error.error(),
                            Error::Frame(frame::Fault::Violation(actual)) if *actual == fault
                        );
                    });
                broker.finish().expect("broker").expect("protocol");
            },
        ).expect("script");
    }
}
