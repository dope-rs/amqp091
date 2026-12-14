use std::{fmt, net, time};

use dope::core::driver::life::Core;
use dope::core::driver::settings;
use dope::core::driver::settings::claim::Needs;
use dope::core::executor;
use dope::core::executor::session::PROPAGATE;
use dope::manifold::app::env::Bundle;
use dope::manifold::network::wire::Identity;
use dope::manifold::service::{health, sync};
use dope::manifold::{service, timing};
use dope::net::tcp::Tcp;
use dope::runtime::random;
use dope_amqp091::adapter::publish;
use dope_amqp091::message::property::Properties;
use dope_amqp091::service::{Port, Spec, app};
use dope_amqp091::{config, failure};
use dope_test::harness::Executor;
use dope_test::reclaim::Events;

use crate::common::amqp::app::{Policy, Scope, Setup};
use crate::common::basic::delivery;

type Domains = <(Spec<0>, app::Plan<0>) as settings::Resource>::Domains;

/// Address and protocol configuration for one AMQP integration-test endpoint.
pub struct Endpoint<Q = ()> {
    address: net::SocketAddr,
    config: config::Config,
    shutdown: Q,
}

impl Endpoint {
    pub const fn new(address: net::SocketAddr, config: config::Config) -> Self {
        Self {
            address,
            config,
            shutdown: (),
        }
    }

    pub fn guest(address: net::SocketAddr) -> Result<Self, failure::Error> {
        Ok(Self::new(address, config::Config::new("guest", "guest")?))
    }

    pub fn capacity(
        address: net::SocketAddr,
        capacity: config::Capacity,
    ) -> Result<Self, failure::Error> {
        Ok(Self::new(
            address,
            config::Config::new("guest", "guest")?.capacity(capacity),
        ))
    }

    pub fn opening(address: net::SocketAddr, channels: usize) -> Result<Self, failure::Error> {
        Self::capacity(address, delivery::capacity(channels, 1, 0, 1, 2))
    }

    pub fn confirms(address: net::SocketAddr, confirms: usize) -> Result<Self, failure::Error> {
        let channel = config::Channel::default().confirms(confirms);
        Self::capacity(address, config::Capacity::default().channel(channel))
    }

    pub fn returns(address: net::SocketAddr) -> Result<Self, failure::Error> {
        let channel = config::Channel::default().methods(1).returns(1);
        let capacity = config::Capacity::default()
            .channels(1)
            .channel(channel)
            .egress(config::Egress::new(4, 4096));
        Self::capacity(address, capacity)
    }

    pub fn publishing(address: net::SocketAddr) -> Result<Self, failure::Error> {
        let channel = config::Channel::default().confirms(1);
        let capacity = config::Capacity::default()
            .channel(channel)
            .egress(config::Egress::new(64, 4096));
        Self::capacity(address, capacity)
    }

    pub fn request<'exchange, 'key, 'props, 'body>(
        exchange: &'exchange str,
        key: &'key str,
        props: &'props Properties,
        body: &'body [u8],
    ) -> publish::Request<'exchange, 'key, 'props, 'body> {
        publish::Request {
            exchange,
            routing_key: key,
            mandatory: false,
            properties: props,
            body,
        }
    }

    pub fn shutdown<Q>(self, source: Q) -> Endpoint<Q> {
        Endpoint {
            address: self.address,
            config: self.config,
            shutdown: source,
        }
    }
}

impl<Q: executor::Build> Endpoint<Q> {
    pub fn tune(mut self, tune: config::Tune) -> Self {
        self.config = self.config.tune(tune);
        self
    }

    pub fn check<P>(
        self,
        policy: Policy,
        run: impl for<'borrow, 'app, 'life, 'o, 'r, 'c, 'b, 'd> FnOnce(
            &mut Scope<'borrow, 'app, 'life, 'o, 'r, 'c, 'b, 'd, 0, P, Q::Shutdown>,
        ),
    ) where
        P: settings::Profile + timing::Policy,
        <Q::Shutdown as executor::Startup>::Error: fmt::Debug,
    {
        let result = self.try_run::<P, ()>(policy, run);
        assert!(result.is_ok(), "AMQP endpoint: {result:?}");
    }

    pub fn try_run<P, R: fmt::Debug>(
        self,
        policy: Policy,
        run: impl for<'borrow, 'app, 'life, 'o, 'r, 'c, 'b, 'd> FnOnce(
            &mut Scope<'borrow, 'app, 'life, 'o, 'r, 'c, 'b, 'd, 0, P, Q::Shutdown>,
        ) -> R,
    ) -> Result<R, String>
    where
        P: settings::Profile + timing::Policy,
        <Q::Shutdown as executor::Startup>::Error: fmt::Debug,
    {
        let input = (policy.deadline, run);
        let (result, reports) = self.try_open::<P, _, _>(policy, input, Self::step::<P, R, _>)?;
        let value = result?;
        reports.assert_stop();
        Ok(value)
    }

    fn step<'d, P, R: fmt::Debug, F>(
        port: &Port<'_, '_, '_, 'd>,
        core: &mut Core<'_, 'd, Q::Shutdown, Events>,
        Setup(plan, peers, (deadline, run)): Setup<'d, (time::Duration, F)>,
    ) -> Result<R, String>
    where
        P: settings::Profile + timing::Policy,
        <Q::Shutdown as executor::Startup>::Error: fmt::Debug,
        F: for<'borrow, 'app, 'life, 'o, 'r, 'c, 'b, 'id> FnOnce(
            &mut Scope<'borrow, 'app, 'life, 'o, 'r, 'c, 'b, 'id, 0, P, Q::Shutdown>,
        ) -> R,
    {
        let (limits, failure, app) = port.bind(());
        let host = plan
            .prepare::<_, _, _, sync::Preserve, _, Bundle<Tcp, Identity, P>, 1>(
                limits,
                failure,
                app,
                peers,
                core.driver(),
            )
            .map_err(|error| format!("AMQP application installation: {error:?}"))?;
        PROPAGATE
            .run(core, host, (), |app| {
                run(&mut Scope::new(app, port, deadline))
            })
            .map_err(|error| format!("AMQP session: {error:?}"))
    }

    pub(crate) fn try_open<P: settings::Profile, I, R>(
        self,
        policy: Policy,
        input: I,
        step: impl for<'env, 'd, 'o, 'r, 'c, 'b> FnOnce(
            &'o Port<'r, 'c, 'b, 'd>,
            &mut Core<'env, 'd, Q::Shutdown, Events>,
            Setup<'d, I>,
        ) -> R,
    ) -> Result<(R, Events), String> {
        let spec = Spec::try_new(self.config, policy.connections, policy.waiters)
            .map_err(|error| format!("AMQP endpoint configuration: {error:?}"))?;
        let spec = match policy.transport_max_age {
            Some(age) => spec.with_age(age),
            None => spec,
        };
        let peers = service::Snapshot::from_one(
            service::Revision::new(1),
            service::Endpoint::new(self.address, self.address),
        );
        let plan = app::Plan::try_for(&spec, policy.backoff_base, policy.backoff_maximum)
            .map_err(|error| format!("AMQP endpoint plan: {error:?}"))?;
        let inputs = (spec, plan);
        let config = Needs::from_tree(&inputs)
            .and_then(|needs| needs.resolve::<P>())
            .map_err(|error| format!("AMQP resource claims: {error:?}"))?;
        let (spec, plan) = inputs;
        let mut reports = Events::default();
        let driver = Executor(self.shutdown, config);
        let result = driver.try_run(&mut reports, |core, domains: &mut Domains, seed| {
            let (seed, routes) = seed.split();
            let (origin, leaf) = routes.split().1.rank::<0>().split();
            let (_, topology) = seed.split();
            let (content, staging) = domains;
            let backoff = random::HashState::new(core.driver(), health::Domain::DEFAULT);
            let plan = plan.into_inner().bind(Identity, backoff, leaf, staging);
            let setup = Setup(plan, peers, input);
            Port::try_with(spec, core, origin, topology, content, setup, step)
        })?;
        let value = result.map_err(|error| format!("AMQP port storage: {error:?}"))?;
        Ok((value, reports))
    }
}
