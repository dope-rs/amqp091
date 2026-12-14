use std::{mem::MaybeUninit, task::Poll};

use dope::manifold::client::port::{Slot, error::Write};
use dope::net::link::egress::Rejection;
use o3::base::cell::region;
use o3::buffer::pool;
use o3::mem::slot;

use crate::RouteId;
use crate::failure::{self, wire};
use crate::protocol::method::{Encode, basic, channel};
use crate::protocol::wire::text::short;
use crate::service::Domain;
use crate::service::port::domain::frames::Frames;
use crate::state::channel::methods::send;
use crate::state::channel::{Freed, Stores, consumer, facets};
use crate::state::channels::Lease;

pub(super) fn encode<const ID: u8>(
    frames: &Frames,
    method: &mut facets::Method<'_, '_, '_, '_, ID>,
    ready: bool,
    channel: u16,
    next: &send::Next,
) -> Result<Option<pool::Cursor>, failure::Error> {
    if !ready {
        return Ok(None);
    }
    let Some(command) = method
        .preview(channel, next)
        .map_err(failure::Error::Protocol)?
    else {
        return Ok(None);
    };
    let Some(mut frame) = frames.control() else {
        return Ok(None);
    };
    match command {
        send::Command::Cancel(tag) => {
            basic::CancelRef { consumer_tag: tag }.write(&mut frame, channel)
        }
        send::Command::Close => channel::CloseRef {
            reply_code: 200,
            reply_text: crate::short_literal!(short::Short::try_new("open future dropped")),
            class_id: 0,
            method_id: 0,
        }
        .write(&mut frame, channel),
    }
    frame
        .try_finish()
        .map(Some)
        .map_err(|error| failure::Error::Capacity(wire::Capacity::Outbound(error)))
}

pub(super) fn publish<'d, const ID: u8>(
    domain: &Domain<'_, '_, '_, 'd, ID>,
    access: &mut region::Token<region::Identity<'d>>,
    target: RouteId<'d, ID>,
    lease: Lease<'d, ID>,
    next: send::Next,
    frame: Option<pool::Cursor>,
) -> Result<Option<Poll<()>>, failure::Error> {
    let key = next.key();
    'pending: {
        let Some(frame) = frame else { break 'pending };
        let mut storage = MaybeUninit::uninit();
        let hold = match Slot::try_new(
            &domain.transport,
            &mut *access,
            target,
            crate::service::Frame::new(frame, None),
            Some(lease),
            slot::Vacant::new(&mut storage),
        ) {
            Ok(hold) => hold,
            Err(rejected) => {
                let (_frame, error) = rejected.into_parts();
                match error {
                    Write::Unknown | Write::Inactive => return Ok(None),
                    Write::Rejected(Rejection::Capacity { .. }) => break 'pending,
                    Write::Rejected(cause) => {
                        return Err(failure::Error::Egress(cause));
                    }
                }
            }
        };
        let mut slot = match hold {
            Ok(permit) => permit,
            Err(_frame) => break 'pending,
        };
        let state = slot.get_mut().token().borrow_mut(&domain.session);
        state
            .routes
            .try_commit(lease, next, domain.content.stores())?;
        Slot::publish(slot);
        return Ok(Some(Poll::Ready(())));
    }
    let state = access.borrow_mut(&domain.session);
    let Some(view) = state.routes.project(lease) else {
        return Ok(None);
    };
    domain
        .coordination
        .cancellations
        .retry(view.index, lease, key)
        .map_err(failure::Error::Cancellation)?;
    Ok(Some(Poll::Pending))
}

pub(super) fn detach<'r, 'c, 'b, 'd, const ID: u8>(
    domain: &Domain<'r, 'c, 'b, 'd, ID>,
    access: &mut region::Token<region::Identity<'d>>,
    lease: Lease<'d, ID>,
    key: consumer::Key,
    stores: Stores<'r, 'c, 'b, 'd>,
) -> Freed {
    match access.borrow_mut(&domain.session).routes.project(lease) {
        Some(view) => view.channel.method_state().detach(key, stores),
        None => Freed::Available,
    }
}
