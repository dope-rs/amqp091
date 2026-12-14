use crate::common::amqp::Error;
use crate::common::amqp::app::{Endpoint, Policy};
use crate::common::amqp::wire::Method;
use crate::common::recovery::TUNE;
use dope::manifold::timing;
use dope_amqp091::{config, failure};
use dope_test::harness::peer::{self, AcceptScript};
use std::time::Duration;

#[test]
fn rejects_reconnect() {
    AcceptScript::with(
        |broker| -> Result<(), Error> {
            let mut first = TUNE.accept(broker, 5)?;
            Method::receive(&mut first, 1, 20, 10)?;
            drop(first);

            let rejected = broker.accept()?;
            rejected.read_wait(Some(Duration::from_secs(5)))?;
            match rejected.read(&mut [0]) {
                Ok(n) => assert_eq!(n, 0, "rejected transport emitted a protocol byte"),
                Err(peer::Error::Syscall(error)) if error.is_reset() || error.is_aborted() => {}
                Err(error) => return Err(error.into()),
            }
            Ok(())
        },
        |broker| {
            Endpoint::capacity(broker.addr(), config::Capacity::default().causes(1))
                .expect("capacity")
                .shutdown(broker.completion())
                .check::<timing::Throughput>(Policy::recovery(16), |rt| {
                    let conn = rt.connection();
                    let result = rt
                        .shutdown(dope_fiber::fiber!('_ => async move {
                            let target = conn.observe().ready().await.expect("initial epoch");
                            assert!(conn.channels().open_in(target, 1).await.is_err());
                            conn.observe().retired(target.epoch()).await.expect("retired epoch");
                            conn.observe().epoch().await
                        }))
                        .expect("peer shutdown")
                        .expect("reconnect drive");
                    std::assert_matches!(
                        result,
                        Err(failure::Runtime::Local(failure::Error::Capacity(
                            failure::wire::Capacity::TerminalCause
                        )))
                    );
                });
            broker.finish().expect("join").expect("broker");
        },
    )
    .expect("scripted broker");
}
