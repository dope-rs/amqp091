use dope::core::driver::life::Core;
use dope_amqp091::service::{Build, Domains, Port, Spec};
use dope_amqp091::{config, failure};
use dope_test::alloc::{Activity, Tracker};
use dope_test::reclaim::Events;
use o3::base::cell::region;

type Count = (Result<usize, Build>, usize);

pub(crate) fn capacity<'d>(
    port: &Port<'_, '_, '_, 'd>,
    _: &mut Core<'_, 'd, (), Events>,
    (): (),
) -> usize {
    port.capacity().count().get()
}

fn config() -> Result<config::Config, failure::Error> {
    Ok(config::Config::new("guest", "guest")?
        .tune(config::Tune::default().channel_max(2))
        .capacity(config::Capacity::new(
            2,
            config::Channel::new(1, 1, 1, 1, 1),
            config::Body::new(4096, 4096, 2),
            config::Egress::new(1, 4096),
        )))
}

pub(super) fn measure<'d>(
    fail: Option<usize>,
    core: &mut Core<'_, 'd, (), Events>,
    domains: &'d mut Domains,
    seed: region::Seed<'d, ((), ())>,
) -> (Result<Count, failure::Error>, Activity) {
    let (seed, routes) = seed.split();
    let (origin, _) = routes.split().1.rank::<0>().split();
    let (_, topology) = seed.split();
    Tracker::activity(|| {
        let spec = Spec::<0>::try_new(config()?, 1, 1)?;
        let run = || Port::try_with(spec, core, origin, topology, domains, (), capacity);
        Ok(Tracker::count(|| match fail {
            Some(index) => Tracker::fail_after(index, run),
            None => run(),
        }))
    })
}
