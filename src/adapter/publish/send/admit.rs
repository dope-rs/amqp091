use std::task::Poll;

use dope_fiber::task::context::Context;
use o3::depot::queue::resident::fifo;

use crate::adapter::publish::send::{Tickets, mode::Mode};
use crate::adapter::{Wait, channel::route::Route};
use crate::failure::{
    self,
    wire::{Allocation, Resident},
};
use crate::protocol::wire::text::resident::Short;
use crate::service::EpochAccess;
use crate::state::channel::{cancel::lanes, publish::confirms};
use crate::state::{conn::core::Core, shared::Session};

type Error<'b, 'd> = failure::Error<Short<'b, 'd>>;

pub(super) enum Admission<'c, T> {
    Started(T),
    Wait(fifo::Index<'c>),
}

pub(super) fn confirm_input<'o, 'c, 'b, 'd, const ID: u8>(
    route: Route<'o, '_, 'c, 'b, 'd, ID>,
    context: &mut Context<'_, 'd>,
    credit: &mut Wait<'o, 'c, 'd>,
) -> Result<Poll<()>, failure::Runtime<'c, 'b, 'd, ID>> {
    let state = match route.gate.with(context.region_token()) {
        EpochAccess::Live(state) => state,
        EpochAccess::Terminal(cause) => return Err(cause.branded()),
        EpochAccess::Unknown => return Err(failure::Error::Closed.into()),
    };
    let view = state
        .routes
        .project(route.lease().raw())
        .ok_or(failure::Error::Closed)?;
    if state.connection.input.is_ready() {
        return Ok(Poll::Ready(()));
    }
    unblocked(&state.connection).map_err(failure::Runtime::Local)?;
    if view.channel.is_retiring() {
        return Err(failure::Error::Closed.into());
    }
    let core = route.core();
    credit.input(
        core.admission(),
        core.coordination.waiters(),
        &context.completion(),
    )?;
    Ok(Poll::Pending)
}

pub(super) fn begin<'o, 'r, 'c, 'b, 'd, const ID: u8, M: Mode<'o, 'd, ID>>(
    route: Route<'o, 'r, 'c, 'b, 'd, ID>,
    state: &mut Session<'r, 'c, 'b, 'd, ID>,
    bytes: usize,
) -> Result<Admission<'c, Tickets<'o, 'd, ID, M::Ticket>>, Error<'b, 'd>> {
    if state.connection.lifecycle.status().ready() != Some(route.epoch().raw()) {
        return Err(Error::Closed);
    }
    state.connection.try_frame::<Short>(bytes)?;
    let view = state
        .routes
        .project(route.lease().raw())
        .ok_or(Error::Closed)?;
    unblocked(&state.connection)?;
    if view.channel.is_retiring() {
        return Err(Error::Closed);
    }
    if M::SENT.is_continue() {
        let registry = &route.core().coordination.cancellations;
        let source = registry
            .lane(view.index, lanes::Kind::Confirm)
            .map_err(Error::Cancellation)?;
        if let Some(held) = source.front()
            && held.lease == route.lease().raw()
            && matches!(
                view.channel.confirm().reap(held.identity),
                confirms::Reap::Applied
            )
        {
            let _ = source.pop_front();
        }
    }
    let channel = view.channel.publish();
    if !channel.control.is_flow() {
        return Err(Error::ChannelFlowPaused);
    }
    if !channel.is_waiting()
        && let Some(tickets) = M::begin(
            channel,
            &route.core().coordination,
            view.index,
            route.lease().raw(),
        )?
    {
        return Ok(Admission::Started(tickets));
    }
    Ok(Admission::Wait(view.lane))
}

fn unblocked<'b, 'd, const ID: u8>(conn: &Core<'_, 'b, 'd, ID>) -> Result<(), Error<'b, 'd>> {
    let blocked = conn.try_cause().map_err(|error| Error::Resident {
        target: Allocation::Short,
        error: Resident::Retain(error),
    })?;
    match blocked {
        Some(reason) => Err(Error::ConnectionBlocked(reason.into())),
        None => Ok(()),
    }
}
