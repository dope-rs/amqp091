use std::{convert::Infallible, ops::ControlFlow};

use crate::adapter::publish::send::Tickets;
use crate::failure;
use crate::failure::wire::Fault;
use crate::protocol::Confirmation;
use crate::service::{Coord, cancel};
use crate::state::channel::cancel::lanes;
use crate::state::channel::facets;
use crate::state::channel::publish::streams::Reply;
use crate::state::channels;

pub(in crate::adapter::publish) trait Mode<'o, 'd: 'o, const ID: u8>:
    Sized
{
    type Ticket: Reply<'o, 'd, ID>;
    type Waiting;
    const SENT: ControlFlow<Self, Self::Waiting>;

    fn output(waiting: &Self::Waiting, reply: Confirmation) -> Self;

    fn begin(
        state: facets::Publish<'_, '_, '_, 'd, ID>,
        owner: &'o Coord<'d, ID>,
        index: channels::Index<'_, ID>,
        lease: channels::Lease<'d, ID>,
    ) -> Result<Option<Tickets<'o, 'd, ID, Self::Ticket>>, failure::Error>;
}

impl<'o, 'd: 'o, const ID: u8> Mode<'o, 'd, ID> for () {
    type Ticket = ();
    type Waiting = Infallible;
    const SENT: ControlFlow<Self, Self::Waiting> = ControlFlow::Break(());

    fn output(waiting: &Infallible, _: Confirmation) -> Self {
        match *waiting {}
    }

    fn begin(
        state: facets::Publish<'_, '_, '_, 'd, ID>,
        owner: &'o Coord<'d, ID>,
        index: channels::Index<'_, ID>,
        lease: channels::Lease<'d, ID>,
    ) -> Result<Option<Tickets<'o, 'd, ID, Self::Ticket>>, failure::Error> {
        if state.control.has_confirms() {
            return Err(failure::Error::Protocol(Fault::ConfirmPublishRequired));
        }
        let Some(idle) = state.publishing.idle() else {
            return Ok(None);
        };
        let ticket = idle.try_start(owner, index, lease, &())?;
        Ok(Some((ticket, ())))
    }
}

impl<'o, 'd: 'o, const ID: u8> Mode<'o, 'd, ID> for Confirmation {
    type Ticket = cancel::Ticket<'o, 'd, lanes::Confirm, ID>;
    type Waiting = ();
    const SENT: ControlFlow<Self, Self::Waiting> = ControlFlow::Continue(());

    fn output(_: &(), reply: Confirmation) -> Self {
        reply
    }

    fn begin(
        state: facets::Publish<'_, '_, '_, 'd, ID>,
        owner: &'o Coord<'d, ID>,
        index: channels::Index<'_, ID>,
        lease: channels::Lease<'d, ID>,
    ) -> Result<Option<Tickets<'o, 'd, ID, Self::Ticket>>, failure::Error> {
        let Some(idle) = state.publishing.idle() else {
            return Ok(None);
        };
        if !state.control.has_confirms() {
            return Err(failure::Error::Protocol(Fault::ConfirmPublishDisabled));
        }
        let vacancy = state.confirm.vacancy()?;
        Ok(Some(vacancy.try_publish(idle, owner, index, lease)?))
    }
}
