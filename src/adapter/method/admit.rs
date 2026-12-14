use o3::base::cell::region;
use o3::buffer::resident::Budget;

use crate::adapter::channel::route;
use crate::failure;
use crate::protocol::topology::need;
use crate::protocol::topology::records::queue;
use crate::protocol::wire::{frame, outputs};
use crate::protocol::{method, topology, wire};
use crate::state::work::{self, requests};

pub(crate) trait Admit<'d, M, const ID: u8>
where
    M: requests::Source<'d>,
{
    type Proof;

    fn encode<'o, 'r: 'o, 'c: 'r, 'b: 'c>(
        method: &M,
        route: route::Route<'o, 'r, 'c, 'b, 'd, ID>,
        access: &mut region::Token<region::Identity<'d>>,
        output: &mut wire::Writer,
    ) -> Self::Proof;

    fn prepare<'c, 'b>(
        method: &M,
        proof: Self::Proof,
        bytes: &[u8],
        budget: &Budget<'d>,
        topology: &mut topology::State<'_, 'c, 'b, 'd, ID>,
    ) -> Result<work::Admit<'c, 'b, 'd, ID>, failure::Error>;
}

impl<'d, M, const ID: u8> Admit<'d, M, ID> for requests::Plain
where
    M: requests::Source<'d, Policy<ID> = Self>,
{
    type Proof = ();

    fn encode<'o, 'r: 'o, 'c: 'r, 'b: 'c>(
        method: &M,
        route: route::Route<'o, 'r, 'c, 'b, 'd, ID>,
        _: &mut region::Token<region::Identity<'d>>,
        output: &mut wire::Writer,
    ) {
        method::Encode::write(method, output, route.lease().id());
    }

    fn prepare<'c, 'b>(
        _: &M,
        (): (),
        _: &[u8],
        _: &Budget<'d>,
        _: &mut topology::State<'_, 'c, 'b, 'd, ID>,
    ) -> Result<work::Admit<'c, 'b, 'd, ID>, failure::Error> {
        Ok(work::Admit::Direct(need::IdentityPlan::None))
    }
}

impl<'d, M, const ID: u8> Admit<'d, M, ID> for requests::Keep
where
    M: requests::Source<'d, Policy<ID> = Self> + requests::Prepare<'d, ID>,
{
    type Proof = ();

    fn encode<'o, 'r: 'o, 'c: 'r, 'b: 'c>(
        method: &M,
        route: route::Route<'o, 'r, 'c, 'b, 'd, ID>,
        _: &mut region::Token<region::Identity<'d>>,
        output: &mut wire::Writer,
    ) {
        method::Encode::write(method, output, route.lease().id());
    }

    fn prepare<'c, 'b>(
        method: &M,
        (): (),
        _: &[u8],
        _: &Budget<'d>,
        topology: &mut topology::State<'_, 'c, 'b, 'd, ID>,
    ) -> Result<work::Admit<'c, 'b, 'd, ID>, failure::Error> {
        requests::Prepare::prepare(method, topology)
    }
}

impl<'d, M, const ID: u8> Admit<'d, M, ID> for requests::Tracked
where
    M: requests::Source<'d, Policy<ID> = Self>
        + requests::Capture<'d, ID>
        + method::Record<<M as requests::Capture<'d, ID>>::Schema>,
{
    type Proof = outputs::Detached<<M as requests::Capture<'d, ID>>::Schema>;

    fn encode<'o, 'r: 'o, 'c: 'r, 'b: 'c>(
        method: &M,
        route: route::Route<'o, 'r, 'c, 'b, 'd, ID>,
        access: &mut region::Token<region::Identity<'d>>,
        output: &mut wire::Writer,
    ) -> Self::Proof {
        let current =
            <M as requests::Capture<'d, ID>>::reference(method).is_some_and(|name| name.is_empty());
        let frame = frame::Encoder::method(output, M::ID);
        let fields = outputs::Fields::<<M as requests::Capture<'d, ID>>::Schema>::new(frame.out);
        let fields = 'record: {
            if !current {
                break 'record method::Record::record(method, fields);
            }
            let state = access.borrow_mut(&route.core().session);
            if state.connection.lifecycle.status().ready() != Some(route.epoch().raw()) {
                break 'record method::Record::record(method, fields);
            }
            let Some(view) = state.routes.project(route.lease().raw()) else {
                break 'record method::Record::record(method, fields);
            };
            let graph = view.topology.graph();
            match graph.selection() {
                queue::Current::Named { name, live: false } => {
                    <M as requests::Capture<'d, ID>>::record(method, fields, name.name())
                }
                _ => method::Record::record(method, fields),
            }
        };
        let proof = fields.finish();
        frame.finish(frame::Type::METHOD, route.lease().id());
        proof
    }

    fn prepare<'c, 'b>(
        method: &M,
        proof: Self::Proof,
        bytes: &[u8],
        budget: &Budget<'d>,
        topology: &mut topology::State<'_, 'c, 'b, 'd, ID>,
    ) -> Result<work::Admit<'c, 'b, 'd, ID>, failure::Error> {
        let view = proof.attach(bytes).map_err(failure::Error::Protocol)?;
        <M as requests::Capture<'d, ID>>::capture(method, view, budget, topology)
    }
}
