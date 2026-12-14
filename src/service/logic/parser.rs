use std::{convert::Infallible, ops::ControlFlow};

use dope::core::driver::schedule::app::Work;
use dope::core::driver::{self, route::KeyTag};
use dope::core::io::transfer;
use dope::manifold::app::receive;
use dope::manifold::client::Destination;
use dope::manifold::client::close::{self, Request as _};
use dope::manifold::client::conn::{Closing, Id};
use dope::manifold::client::session::response::{Pending, work};
use dope::manifold::client::session::{Connection, Parser};
use dope::manifold::network::{conn::egress, wire};
use o3::base::cell::region;
use o3::buffer;
use o3::buffer::write::consume::scope;

use crate::failure::{self, recovery};
use crate::protocol::wire::frame;
use crate::service::content::ops::{self, FailureOwner};
use crate::service::content::pending;
use crate::service::content::wait::Attempt;
use crate::service::logic::session;
use crate::service::{Budget, Logic, method};
use crate::state::conn::{self, phase::Phase, status};

impl<'w, 'd: 'w, W, const ID: u8> Parser<'w, 'd, W, KeyTag<ID>> for Logic<'_, '_, '_, '_, 'd, ID>
where
    W: wire::Spec + 'd,
{
    fn received<const FRESH: bool>(
        &mut self,
        receipt: Phase,
        prefix: bool,
        id: Id<'d, KeyTag<ID>>,
        state: &mut Self::ConnState,
        _: &Closing,
        region: &mut region::Token<region::Identity<'d>>,
    ) {
        if receipt == Phase::Ready {
            return;
        }
        state.received = receipt;
        if !prefix {
            let shared = self.shared(region);
            if let conn::Input::Unbound(_, phase) = &mut shared.connection.input
                && shared
                    .connection
                    .lifecycle
                    .status()
                    .can_accept(id, status::Input::Frame)
            {
                *phase = receipt;
            }
        }
    }

    fn clear_send(
        &mut self,
        id: Id<'d, KeyTag<ID>>,
        _: &Self::ConnState,
        _: close::Reason,
        work: Work<'_, 'd>,
        driver: &mut driver::Local<'d>,
    ) -> egress::Cleared {
        self.port()
            .transport
            .discard(id, work, driver.region_token())
    }

    fn quarantine(
        &self,
        id: Id<'d, KeyTag<ID>>,
        _: &mut Self::ConnState,
        reason: close::Reason,
        regions: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        self.shared(&mut regions.0).retire(id, reason.into());
    }

    type Observation = conn::Transport;
    type Codec = frame::Codec;
    type Pending = Infallible;

    fn codec(&self) -> &Self::Codec {
        &self.codec
    }

    fn decode<A: work::Admission>(
        &mut self,
        conn: &mut Connection<'w, 'd, KeyTag<ID>, Self, W>,
        output: Destination<'_, 'd, Self::Send, KeyTag<ID>>,
        budget: &Budget<'d, ID>,
        work: &mut A,
        close: &Closing,
        driver: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        let id = output.id();
        let cause = 'staging: {
            match conn.next(work, false) {
                Ok(true) => {}
                Ok(false) => return Ok(false),
                Err(cause) => break 'staging cause,
            }
            let (source, _, state, pending) = conn.parts();
            let bytes = source.as_ref();
            let shared = self.shared(driver.region_token());
            let status = shared.connection.lifecycle.status();
            let closing = status.is_closing();
            let owner = if status.can_accept(id, status::Input::Frame) {
                shared.connection.input.bind(
                    bytes,
                    &mut shared.routes,
                    state.received,
                    closing,
                    &self.port().coordination.waiters().renewal,
                )
            } else {
                None
            };
            let (count, kind) = match self.codec.read(bytes) {
                ControlFlow::Break(required) => {
                    *pending = Pending::default();
                    match conn.wait(Some(required)) {
                        Ok(again) => return Ok(again),
                        Err(cause) => break 'staging cause,
                    }
                }
                ControlFlow::Continue(frame) => frame,
            };
            let cause = 'input: {
                let input = match buffer::raw::Input::from(source)
                    .try_prefix::<{ transfer::MAX_BYTES as u32 }>(0, count)
                {
                    Ok(input) => input,
                    Err(error) => break 'input error,
                };
                let result = match (owner, kind) {
                    (None, _) => {
                        close.request(
                            status::Retirement::Permanent
                                .abort(close::Reason::Local(close::LocalOrigin::Superseded)),
                        );
                        Ok(())
                    }
                    (_, Ok(None)) => Ok(()),
                    (_, Ok(Some(frame::Kind::Header(_) | frame::Kind::Body(_)))) if closing => {
                        Ok(())
                    }
                    (_, Err(fault)) => Err(failure::Error::Frame(fault).into()),
                    (Some(owner), Ok(Some(kind))) => {
                        let payload = match input.view().try_get(frame::HEADER_LEN..count.get() - 1)
                        {
                            Ok(payload) => payload,
                            Err(error) => break 'input scope::Error::Range(error),
                        };
                        match kind {
                            frame::Kind::Method(_) => method::recv(
                                self,
                                owner,
                                payload.as_slice(),
                                (state, closing),
                                close,
                                &output,
                                driver,
                            ),
                            frame::Kind::Header(channel) => ops::content::<_, ID, true>(
                                self,
                                id,
                                &owner,
                                channel,
                                payload,
                                budget,
                                driver.region_token(),
                            ),
                            frame::Kind::Body(channel) => ops::content::<_, ID, false>(
                                self,
                                id,
                                &owner,
                                channel,
                                payload,
                                budget,
                                driver.region_token(),
                            ),
                        }
                    }
                };
                let token = driver.region_token();
                match result {
                    Err(pending::Error::Retry(resource)) => {
                        let blocked = Attempt::new(id, output.ready).block(resource);
                        if blocked.suspend(self, close, token).is_break() {
                            *pending = Pending::InputBlocked;
                            return Ok(false);
                        }
                    }
                    Ok(()) => {}
                    Err(pending::Error::Failure(error)) => {
                        if state.is_ready()
                            && let Some(reply) = error.close_reply()
                        {
                            session::start_close(
                                self,
                                close,
                                id,
                                error.into(),
                                reply,
                                &mut output.queue(),
                                token,
                            );
                        } else {
                            FailureOwner::Immediate(id).fail(
                                self,
                                close,
                                recovery::Fault::session(error),
                                token,
                            );
                        }
                    }
                }
                let shared = self.shared(token);
                if shared
                    .connection
                    .lifecycle
                    .status()
                    .can_accept(id, status::Input::Frame)
                {
                    shared.connection.input =
                        conn::Input::Unbound(shared.routes.generation(), state.received);
                }
                input.commit();
                *conn.direct() = Pending::default();
                return Ok(true);
            };
            FailureOwner::Immediate(id).fail(
                self,
                close,
                recovery::Fault::session(failure::Error::Input(cause)),
                driver.region_token(),
            );
            *pending = Pending::default();
            return Ok(false);
        };
        if let receive::Failure::Staging(error) = &cause
            && let Some(resource) = self.port().content.retry(error)
        {
            let attempt = Attempt::new(id, output.ready);
            if attempt
                .block(resource)
                .suspend(self, close, driver.region_token())
                .is_break()
            {
                *conn.parts().3 = Pending::InputBlocked;
                return Ok(false);
            }
        }
        Err(cause)
    }

    fn decode_eof<A: work::Admission>(
        &mut self,
        conn: &mut Connection<'w, 'd, KeyTag<ID>, Self, W>,
        _: Destination<'_, 'd, Self::Send, KeyTag<ID>>,
        _: &Budget<'d, ID>,
        work: &mut A,
        _: &impl close::Request,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if conn.admit(work).is_pending() {
            return Ok(false);
        }
        *conn.clear(&self.codec) = Pending::default();
        Ok(true)
    }
}
