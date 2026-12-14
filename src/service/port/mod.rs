use dope::manifold::client::app::Stop;

use dope::core::dope_sys::io::reactor::event;
use dope::core::driver::schedule::clock::timer;
use dope::core::driver::schedule::ready::wake::queue;
use dope::core::{
    client,
    driver::life::Core,
    ring::{Engine, Spec},
};
use dope::manifold::client::port;
use dope::manifold::network::conn::egress::metadata::arena;
use dope::manifold::service::bindings::failures;
use dope::net::link::egress::lane;
use o3::base::cell::region;
use o3::buffer::pool;
use o3::depot;
use o3::depot::arena::slab;
use o3::depot::capacity::Count;
use o3::depot::queue::resident::fifo;

use crate::failure::terminal;
use crate::protocol::topology::store;
use crate::protocol::wire::frame;
use crate::protocol::wire::text::resident;
use crate::service::runtime::Heartbeat;
use crate::service::{self, cancel, content};
use crate::state::channel::consumer::delivery;
use crate::state::channel::{self, returns};
use crate::state::shared;
use crate::{adapter, config, permits};

mod coord;
mod domain;

pub(crate) use coord::Coord;
pub(crate) use domain::{Domain, EpochAccess, Waiters};

/// Borrowed storage root for one AMQP route.
/// Runtime clients receive a one-pointer capability, never this root.
pub struct Port<'r, 'c, 'b, 'd, const ID: u8 = 0> {
    pub(in crate::service) domain: Domain<'r, 'c, 'b, 'd, ID>,
}

impl<'r, 'c, 'b, 'd, const ID: u8> Port<'r, 'c, 'b, 'd, ID> {
    /// Binds protocol state to this exact AMQP storage owner.
    pub fn bind<'o, F>(
        &'o self,
        failure: F,
    ) -> (
        service::Ingress<'d, ID>,
        failures::External<F>,
        service::Logic<'o, 'r, 'c, 'b, 'd, ID>,
    )
    where
        'r: 'o,
        'c: 'r,
        'b: 'c,
        'd: 'b,
    {
        let ingress = self.domain.content.ingress();
        let config = self.config();
        let app = service::Logic {
            root: self,
            config,
            codec: frame::Codec::new(config.tune.frame.get()),
            heartbeat: Heartbeat::new(),
        };
        (ingress, failures::External(failure), app)
    }

    /// Runs the consumer while each borrowed AMQP storage owner remains alive.
    pub fn try_with<'env: 'd, Q, Report, R, P, N, I>(
        spec: service::Spec<ID>,
        state: &mut Core<'env, 'd, Q, Report>,
        origin: region::Seed<'d, service::Path<ID>, ((),)>,
        leaf: region::Seed<'d, P, N>,
        domains: &'d mut service::Domains,
        input: I,
        run: impl for<'o, 'e, 'f, 'g> FnOnce(
            &'o Port<'e, 'f, 'g, 'd, ID>,
            &mut Core<'env, 'd, Q, Report>,
            I,
        ) -> R,
    ) -> Result<R, service::Build>
    where
        Report: event::Report<Event = <Engine as Spec>::Reported>,
    {
        use content::pool::Pool;
        use content::wait::queue::Queue;

        let service::Spec { config, plan, .. } = spec;
        let staging = plan.transport.staging;
        let backing = arena::Store::try_lanes(staging.retained(), staging.capacity())
            .map_err(service::Build::Allocation)?;
        let compact =
            pool::Pool::try_from(plan.content.compact).map_err(service::Build::Compact)?;
        let parts = depot::raw::Arena::try_new(plan.content.owners.fragments.get())
            .map_err(service::Build::Allocation)?;
        let ids = resident::Pool::try_new(plan.identities).map_err(service::Build::Allocation)?;
        let owner = state.driver().driver_ref();
        let budget = domains
            .content
            .try_budget(plan.content.bytes, origin)
            .map_err(service::Build::Resident)?;
        let topology = domains
            .topology
            .try_budget(config.capacity.topology.bytes, leaf)
            .map_err(service::Build::Resident)?
            .any();
        let wait = Queue::try_new(
            staging.capacity(),
            plan.content.owners.fragments,
            budget,
            owner,
        )
        .map_err(service::Build::WaitEntries)?;
        let mut owners = (&compact, &parts, &wait, &ids);
        region::Seed::scope(&mut owners, |deliver, &mut (compact, parts, wait, ids)| {
            let content = Pool::try_new(plan.content.owners, compact, parts, wait.wake())
                .map_err(service::Build::Allocation)?;
            let causes = terminal::Pool::try_new(plan.transport.causes)
                .map_err(service::Build::Allocation)?;
            let queues = slab::Store::try_new(plan.channels.topology().queues())
                .map_err(service::Build::Allocation)?;
            let waiters = Waiters::try_new(owner, plan.coordination.waiter_capacity)?;
            let receipts = {
                use o3::depot::arena::pool;
                pool::raw::Pairs::try_new(Count::new(plan.egress.regular.slots()))
                    .map_err(service::Build::Allocation)?
            };
            let cancel = cancel::Registry::try_new(plan.coordination.cancellations)
                .map_err(service::Build::Allocation)?;
            let regular =
                pool::Pool::try_from(plan.egress.regular).map_err(service::Build::Regular)?;
            let control =
                pool::Pool::try_from(plan.egress.control).map_err(service::Build::Control)?;
            let (capacity, lanes) = plan.coordination.admissions.limits();
            let mut source = (owner, &content, wait, ids, &causes, &queues);
            region::Seed::scope(
                &mut source,
                |seed, &mut (owner, content, wait, ids, causes, queues)| {
                    let (seed, named) = seed.split();
                    let (seed, bound) = seed.split();
                    let (seed, linked) = seed.split();
                    let (seed, returned) = seed.split();
                    let queue =
                        queue::Queue::try_new(owner, capacity, fifo::Scope::new(lanes, seed))?;
                    let routes = delivery::Store::try_new(plan.content.delivery_routes, deliver)
                        .map_err(service::Build::Allocation)?;
                    let returns = returns::Store::try_new(
                        plan.content.return_routes,
                        &queue,
                        returned.rank(),
                    )?;
                    let admit = permits::Registry::new(queue);
                    let context = state.driver().storage();
                    let link = port::Port::try_new(backing, context.region())
                        .map_err(service::Build::Allocation)?;
                    let session = shared::Session::try_new(
                        plan.channels,
                        queues,
                        owner,
                        &admit,
                        store::Leaves {
                            named,
                            bound,
                            linked,
                        },
                    )?;
                    let session = context.region().bind(session);
                    let port = Port {
                        domain: Domain {
                            transport: link,
                            session,
                            coordination: service::Coord {
                                receipts,
                                waiters,
                                cancellations: cancel,
                            },
                            admissions: admit,
                            frames: domain::Frames::new(regular, control),
                            content: content::Store {
                                pool: content,
                                wait,
                                routes: channel::Stores::new(&routes, &returns),
                            },
                            storage: domain::Storage {
                                budget: topology,
                                identities: ids,
                                causes,
                            },
                            settings: domain::Settings {
                                timer: owner.timer(),
                                config,
                            },
                        },
                    };
                    Ok(run(&port, state, input))
                },
            )
        })
    }

    pub(crate) const fn domain(&self) -> &Domain<'r, 'c, 'b, 'd, ID> {
        &self.domain
    }

    pub fn capacity(&self) -> lane::Capacity {
        self.domain.transport.capacity()
    }

    pub fn timer(&self) -> timer::Timer<'d> {
        self.domain.settings.timer()
    }

    pub fn config(&self) -> &config::Config {
        self.domain.config()
    }
}

impl<'o, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, const ID: u8> client::Provider<'d>
    for &'o Port<'r, 'c, 'b, 'd, ID>
{
    type Client<'app>
        = adapter::Handle<'app, 'o, 'r, 'c, 'b, 'd, Self, ID>
    where
        Self: 'app,
        'd: 'app;

    fn provide<'app>(context: client::Context<'_, 'app, 'd, Self>) -> Self::Client<'app>
    where
        Self: 'app,
        'd: 'app,
    {
        let (provider, bound) = context.into_parts();
        adapter::Handle::new(adapter::Adapter::new(*provider.get_ref()), bound)
    }
}

/// The route root includes three waiter drain epochs and six cancellation groups.
const _: [(); 150 * size_of::<usize>()] = [(); size_of::<Port<'_, '_, '_, '_>>()];
const _: [(); align_of::<usize>()] = [(); align_of::<Port<'_, '_, '_, '_>>()];

impl<const ID: u8> Stop for &Port<'_, '_, '_, '_, ID> {
    fn stop(self) {
        self.domain.wake_all();
    }
}
