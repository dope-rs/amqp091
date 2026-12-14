use std::time;

use dope::core::driver::route::KeyTag;
use dope::core::driver::settings;
use dope::manifold::network::client::topology::plan;
use dope::manifold::network::client::topology::plan::Spec;
use dope::manifold::timing::Throughput;
use dope::net::link::egress;
use dope_amqp091::service::{Port, app::Plan};
use dope_amqp091::{config, failure, service};
use dope_test::harness::Executor;
use dope_test::reclaim::Events;
use o3::base::time::Positive;

use crate::common::check;
use crate::common::settings::Driver;

#[test]
fn stages_without_owners() {
    use dope::core::driver::route::table::conn::Capacity;
    use dope::manifold::client::session::codec::staging::Storage;
    use dope::manifold::client::session::ingress::{Admit, Plan};
    use dope_amqp091::protocol::wire::frame::Codec;
    use o3::base::cell::region::Seed;
    use o3::buffer::resident::Domain;
    use o3::depot::capacity::Count;

    const WARM: usize = 16_384;
    let mut domains = (Domain::new(), ((), Domain::new()));
    Seed::scope(&mut domains, |seed, (content, staging)| {
        let (_, routes) = seed.split().1.split();
        let (origin, leaf) = routes.split().1.rank::<0>().split();
        let budget = content.try_budget(WARM, origin).expect("content budget");
        let charge = budget.any().try_charge(WARM).expect("exact charge");
        let limits = Plan::external(Admit::new(budget), Count::EMPTY);
        let _storage = Storage::try_new::<KeyTag<0>, _, _, _>(
            &Codec::new(131_072),
            limits,
            Capacity::fixed::<1>(),
            (),
            leaf,
            staging,
        )
        .expect("AMQP staging without shared owners");
        assert_eq!(budget.resident(), WARM);
        drop(charge);
        assert_eq!(budget.resident(), 0);
    });
}

#[test]
fn binds_connector_policy() -> Result<(), failure::Error> {
    let config = Driver::config(config::Capacity::default())?;
    let store = service::Spec::<0>::try_new(config, 1, 4)?;
    let max = time::Duration::from_secs(1);
    let slow = time::Duration::from_secs(2);
    assert!(matches!(
        Plan::try_for(&store, slow, max),
        Err(service::app::Error::Backoff(
            dope::manifold::service::health::Error::Order { base, maximum }
        )) if base == slow && maximum == max
    ));

    let base = time::Duration::from_millis(1);
    let age = Positive::from_secs::<60>();
    let actual = Plan::try_for(&store.with_age(age), base, max).expect("AMQP connector plan");
    let expected = plan::Plan::<KeyTag<0>, 1, plan::Standard, plan::External>::new(
        1,
        Spec::new(base, max)
            .expect("valid retry bounds")
            .with_ttl(age)
            .with_egress(egress::Config::shared(egress::Credit::new(
                egress::Entries::new(4),
                egress::Resident::new(16_384),
            ))),
    )
    .expect("valid connector plan");

    assert!(actual.into_inner() == expected);
    Ok(())
}

#[test]
fn bounds_channel_stores() -> Result<(), failure::Error> {
    let capacity = config::Capacity::default()
        .channels(usize::MAX)
        .channel(config::Channel::new(1, 1, 1, 1, 1));
    let config = Driver::config(capacity)?.tune(config::Tune::default().channel_max(1));
    let plan = service::Spec::<0>::try_new(config, 1, 4)?;
    let driver = Executor((), settings::Config::for_profile::<Throughput>());
    let mut reports = Events::default();
    let result = driver.try_run(&mut reports, |core, domains, seed| {
        let (seed, routes) = seed.split();
        let (origin, _) = routes.split().1.rank::<0>().split();
        let (_, topology) = seed.split();
        Port::try_with(plan, core, origin, topology, domains, (), check::capacity)
    });
    reports.assert_empty();
    std::assert_matches!(result, Ok(Ok(1)));
    Ok(())
}
