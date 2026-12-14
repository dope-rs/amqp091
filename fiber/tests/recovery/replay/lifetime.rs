use crate::common::amqp::app::{Endpoint, Policy};
use crate::common::amqp::{Error, Greeting, Peer};
use crate::common::recovery::{Profile, TUNE};
use dope_fiber::task::time::clock;
use dope_test::harness::peer::AcceptScript;
use o3::base::time::Positive;
use std::{thread, time::Duration};

#[test]
fn owns_deadline() {
    const AGE: Positive = Positive::from_secs::<2>();
    const DELAY: Duration = Duration::from_millis(500);

    AcceptScript::with(
        |broker| -> Result<(), Error> {
            let mut first = broker.accept()?;
            let wait = Some(Duration::from_secs(10));
            first.read_wait(wait)?;
            first.write_wait(wait)?;
            let preface = Peer::new(&mut first).preface()?;
            thread::sleep(DELAY);
            preface.start(Greeting::PLAIN)?.recv()?.tune(TUNE)?.recv()?.recv()?.send()?;
            while first.read(&mut [0; 256])? != 0 {}
            drop(first);

            let second = TUNE.accept(broker, 10)?;
            while second.read(&mut [0; 256])? != 0 {}
            Ok(())
        },
        |broker| {
            Endpoint::guest(broker.addr()).expect("endpoint")
                .check::<Profile>(Policy::recovery(16).retire_after(AGE), |rt| {
                    let observe = rt.connection().observe();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let ready = observe.ready().await.expect("first ready");
                        let first = observe.lease(ready).await.expect("generation 1").expect("first lease");
                        let left = first.expires_at().try_left(clock::Clock::now().await)
                            .unwrap_or(Duration::ZERO);
                        assert_eq!(first.ready(), ready);
                        assert_eq!(first.epoch(), ready.epoch());
                        assert_eq!(first.generation(), 1);
                        assert!(left <= AGE.get().saturating_sub(DELAY),
                            "handshake time was added back: {left:?}");

                        observe.retired(first.epoch()).await.expect("first retirement");
                        let ready = observe.ready().await.expect("second ready");
                        let second = observe.lease(ready).await.expect("generation 2").expect("second lease");
                        assert_eq!(second.ready(), ready);
                        assert_ne!(second.epoch(), first.epoch());
                        assert_eq!(second.generation(), 2);
                        assert!(second.expires_at() > first.expires_at(),
                            "each physical generation owns a fresh absolute deadline");
                    })).expect("lease drive");
                });
            broker.finish().expect("join").expect("broker");
        },
    )
    .expect("scripted broker");
}
