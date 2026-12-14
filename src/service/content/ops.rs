use dope::manifold::client::close;
use o3::base::cell::region;
use o3::buffer::{View, hold, resident};

use crate::RouteId;
use crate::failure::recovery;
use crate::failure::wire::Fault;
use crate::protocol;
use crate::protocol::wire::{content::Draft, frame};
use crate::service::content::pending;
use crate::state::channel::{consumer, methods};
use crate::state::channels;
use crate::state::conn::{Owner, status};
use crate::{failure, service};

#[must_use = "terminal reply commit must govern exact transport retirement"]
pub(in crate::service) enum FailureOwner<'d, const ID: u8> {
    Immediate(RouteId<'d, ID>),
    Reply(RouteId<'d, ID>),
}

impl<'d, const ID: u8> FailureOwner<'d, ID> {
    const fn epoch(&self) -> RouteId<'d, ID> {
        match self {
            Self::Immediate(epoch) | Self::Reply(epoch) => *epoch,
        }
    }

    fn directive(self, retire: status::Retirement, reason: close::Reason) -> close::Directive {
        match self {
            Self::Immediate(_) => retire.abort(reason),
            Self::Reply(_) => retire.drain(reason),
        }
    }

    pub(in crate::service) fn reply(
        epoch: RouteId<'d, ID>,
        queued: Result<(), failure::Error>,
    ) -> Self {
        match queued {
            Ok(()) => Self::Reply(epoch),
            Err(_) => Self::Immediate(epoch),
        }
    }

    pub(in crate::service) fn fail<'b, P: recovery::Policy>(
        self,
        logic: &service::Logic<'_, '_, '_, 'b, 'd, ID>,
        close: &impl close::Request,
        failure: recovery::Fault<'b, 'd, P>,
        region: &mut region::Token<region::Identity<'d>>,
    ) {
        let source = self.epoch();
        let causes = logic.port().causes();
        let stores = logic.port().content.stores();
        let change = logic
            .shared(region)
            .fail::<_, true>(source, failure, causes, stores);
        let change = match change {
            None => {
                close.request(self.directive(
                    status::Retirement::Permanent,
                    close::Reason::Local(close::LocalOrigin::Superseded),
                ));
                return;
            }
            Some(retire) => retire,
        };
        close.request(self.directive(
            change,
            close::Reason::Local(close::LocalOrigin::ResourceFailure),
        ));
        logic.port().wake_all();
    }
}

pub(in crate::service) fn apply_next<'b, 'd, const ID: u8>(
    port: &service::Domain<'_, '_, 'b, 'd, ID>,
    lease: channels::Lease<'d, ID>,
    next: methods::Next<'b, 'd>,
    epoch: RouteId<'d, ID>,
    region: &mut region::Token<region::Identity<'d>>,
) -> Result<(), failure::Error> {
    match next {
        methods::Next::Idle { freed } => port.content.wake_route(epoch, freed)?,
        methods::Next::Resume { next, freed } => {
            port.content.wake_route(epoch, freed)?;
            let _ = port.send_control(region, epoch, lease, next)?;
        }
        methods::Next::Replay { freed } => {
            port.content.wake_route(epoch, freed)?;
            region.borrow_mut(&port.session).recovery.resume(lease)?;
            port.coordination.waiters().wake_flow();
        }
        methods::Next::Close { freed } => {
            use crate::adapter::channel::Lease;

            port.content.wake_route(epoch, freed)?;
            port.close(region, Lease::from_raw(lease));
        }
        methods::Next::Cancel { cancel, freed } => {
            port.content.wake_route(epoch, freed)?;
            port.cancel::<false>(region, lease.id(), cancel);
        }
        methods::Next::ReplayCancel { cancel, freed } => {
            port.content.wake_route(epoch, freed)?;
            port.cancel::<true>(region, lease.id(), consumer::Cancel::Orphan(cancel));
        }
    }
    Ok(())
}

pub(in crate::service) fn content<
    'd,
    V: hold::raw::Retain<'d>,
    const ID: u8,
    const HEADER: bool,
>(
    logic: &service::Logic<'_, '_, '_, '_, 'd, ID>,
    epoch: RouteId<'d, ID>,
    owner: &Owner<'d, ID>,
    channel: frame::Channel,
    payload: View<'_, V>,
    budget: &resident::Budget<'d, V::Payer>,
    region: &mut region::Token<region::Identity<'d>>,
) -> Result<(), pending::Error> {
    let channel = channel.get();
    let &Owner::Channel { lease, .. } = owner else {
        if HEADER {
            Draft::parse(payload.as_slice(), &budget.any())?;
        }
        return Err(failure::Error::Protocol(Fault::ChannelUnknown { channel }).into());
    };
    let store = &logic.port().content;
    let stores = store.stores();
    let mut view = logic
        .shared(region)
        .routes
        .project(lease)
        .ok_or_else(|| failure::Error::Protocol(Fault::ChannelUnknown { channel }))?;
    let policy = logic.config.capacity.body.retention;
    if let Some(message) = view
        .channel
        .content(stores)
        .receive::<_, HEADER>(payload, budget, policy, store)?
    {
        let index = view.lane;
        let (next, _) = view
            .channel
            .method_turn(stores)
            .complete(&mut view.topology, protocol::Response::Get(Some(message)))?;
        apply_next(logic.port(), lease, next, epoch, region)?;
        logic.port().admission().wake_channel(index);
    }
    Ok(())
}
