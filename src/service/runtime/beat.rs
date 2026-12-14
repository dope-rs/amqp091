use std::{mem::MaybeUninit, num, ops::ControlFlow, time};

use dope::core::driver::schedule::{self, app, clock};
use dope::manifold::client::port::{Slot, error::Write};
use dope::net::link::egress::Rejection;
use o3::base::cell::region;
use o3::mem::slot;

use crate::RouteId;
use crate::failure::{self, wire};
use crate::protocol::wire::frame;
use crate::service::port;

pub(in crate::service) struct Heartbeat<'d, const ID: u8> {
    deadline: Option<Deadline<'d, ID>>,
}

#[derive(Clone, Copy)]
struct Deadline<'d, const ID: u8> {
    target: RouteId<'d, ID>,
    at: clock::Deadline<'d>,
}

impl<'d, const ID: u8> Heartbeat<'d, ID> {
    pub(in crate::service) const fn new() -> Self {
        Self { deadline: None }
    }

    fn beat(
        port: &port::Domain<'_, '_, '_, 'd, ID>,
        region: &region::Token<region::Identity<'d>>,
    ) -> Option<(RouteId<'d, ID>, num::NonZero<u16>)> {
        let shared = region.borrow(&port.session);
        let target = shared.connection.lifecycle.status().epoch()?;
        let secs = num::NonZero::new(shared.connection.negotiated().heartbeat)?;
        Some((target, secs))
    }

    pub(in crate::service) fn emit(
        &mut self,
        port: &port::Domain<'_, '_, '_, 'd, ID>,
        work: app::Work<'_, 'd>,
        region: &mut region::Token<region::Identity<'d>>,
    ) {
        let Some((target, secs)) = Self::beat(port, region) else {
            self.deadline = None;
            return;
        };
        let now = work.clock().now();
        let next = || {
            let period = time::Duration::from_millis(u64::from(secs.get()) * 500);
            Some(Deadline {
                target,
                at: now.clamp_add(period),
            })
        };
        let Some(due) = self.deadline.filter(|due| due.target == target) else {
            self.deadline = next();
            return;
        };
        if due.at > now {
            return;
        }
        let Some(_turn) = work.permit() else {
            return;
        };
        self.deadline = next();
        let error = 'send: {
            let Some(mut output) = port.acquire() else {
                return;
            };
            frame::heartbeat(&mut output);
            let frame = match output.try_finish() {
                Ok(frame) => frame,
                Err(error) => {
                    break 'send failure::Error::Capacity(wire::Capacity::Outbound(error));
                }
            };
            let mut storage = MaybeUninit::uninit();
            let hold = match Slot::try_new(
                &port.transport,
                region,
                target,
                crate::service::Frame::new(frame, None),
                None,
                slot::Vacant::new(&mut storage),
            ) {
                Ok(hold) => hold,
                Err(rejected) => {
                    let (frame, cause) = rejected.into_parts();
                    drop(frame);
                    match cause {
                        Write::Unknown
                        | Write::Inactive
                        | Write::Rejected(Rejection::Capacity { .. }) => {
                            port.sync();
                            return;
                        }
                        Write::Rejected(cause) => break 'send failure::Error::Egress(cause),
                    }
                }
            };
            let mut slot = match hold {
                Ok(permit) => permit,
                Err(frame) => {
                    drop(frame);
                    port.sync();
                    return;
                }
            };
            let (frame, token) = slot.get_mut().parts();
            match token
                .borrow_mut(&port.session)
                .connection
                .try_frame(frame.as_ref().len())
            {
                Ok(()) => {
                    Slot::publish(slot);
                    return;
                }
                Err(error) => {
                    drop(slot);
                    break 'send error;
                }
            }
        };
        port.sync();
        port.fail(region, target, error);
    }

    pub(in crate::service) fn progress(
        &self,
        port: &port::Domain<'_, '_, '_, 'd, ID>,
        region: &region::Token<region::Identity<'d>>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        let Some((target, _)) = Self::beat(port, region) else {
            return ControlFlow::Continue(());
        };
        let Some(due) = self.deadline.filter(|due| due.target == target) else {
            return ControlFlow::Break(());
        };
        if let Some(waits) = state {
            waits.until(due.at);
        }
        ControlFlow::Continue(())
    }
}
