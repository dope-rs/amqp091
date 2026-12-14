use dope::core::driver::settings;
use dope_amqp091::service::{Build, Spec};
use dope_amqp091::{config, failure};
use dope_test::alloc::Activity;
use dope_test::harness::Executor;
use dope_test::reclaim::Events;

use crate::common::check;

type Sample = ((Result<usize, Build>, usize), Activity);

pub struct Driver;

impl settings::Profile for Driver {
    const QUEUES: settings::QueueLayout = settings::QueueLayout::fixed::<64, 128>();
    const SCHEDULER: settings::Schedule = settings::Schedule::fixed::<64, 0>();
    const FILES: settings::FileSlots = settings::FileSlots::fixed::<0, 1>();
    const RECEIVE: settings::Receive = settings::Receive::fixed::<2, 4096>();
}

impl Driver {
    pub fn plan(capacity: config::Capacity) -> Result<Spec, failure::Error> {
        let config = config::Config::new("guest", "guest")?.capacity(capacity);
        Spec::try_new(config, 1, 1)
    }

    pub fn config(capacity: config::Capacity) -> Result<config::Config, failure::Error> {
        let capacity = capacity
            .body(config::Body::default().buffer(4096).fragments(4))
            .egress(config::Egress::new(4, 4096));
        Ok(config::Config::new("guest", "guest")?.capacity(capacity))
    }

    pub fn build(fail: Option<usize>) -> Result<Sample, String> {
        let mut reports = Events::default();
        let driver = Executor((), settings::Config::for_profile::<Self>());
        let output = driver.try_run(&mut reports, |core, domains, seed| {
            check::measure(fail, core, domains, seed)
        });
        reports.assert_empty();
        let (result, activity) = output?;
        let value = result.map_err(|error| format!("port configuration: {error:?}"))?;
        Ok((value, activity))
    }
}
