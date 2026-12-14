use dope::manifold::app::{Maintain, Park};
use dope::manifold::client::app::SendEvents;
use dope::manifold::client::port::Pause;
use dope::manifold::network::conn::egress::metadata::Queue;
use std::{ops::ControlFlow, pin};

use dope::core::Errno;
use dope::core::driver::schedule::clock;
use dope::core::driver::{self, route::KeyTag, schedule};
use dope::core::topology::lending;
use dope::manifold::client::app::{self, connect, failure::Controlled, request, resume};
use dope::manifold::client::conn::open::Exhaustion;
use dope::manifold::client::conn::{Activation, Closing, Id, Retired, Transmit};
use dope::manifold::client::session::Connection;
use dope::manifold::client::{attempt, close, port};
use dope::manifold::network::{conn::egress, wire};
use o3::base::cell::region;
use o3::mem::slot;

use crate::config;
use crate::failure::{self, recovery};
use crate::protocol::wire::frame;
use crate::service::content::ops::FailureOwner;
use crate::service::{self, Frame, Port, runtime};
use crate::state::conn::{self, status};
use crate::state::{channel, shared};

mod drain;
mod parser;
mod replay;
pub(in crate::service) mod session;

#[doc(hidden)]
pub struct Logic<'o, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, const ID: u8> {
    pub(in crate::service) root: &'o Port<'r, 'c, 'b, 'd, ID>,
    pub(in crate::service) codec: frame::Codec,
    pub(in crate::service) config: &'o config::Config,
    pub(in crate::service) heartbeat: runtime::Heartbeat<'d, ID>,
}

impl<'o, 'r, 'c, 'b, 'd, const ID: u8> Logic<'o, 'r, 'c, 'b, 'd, ID> {
    pub(in crate::service) fn port(&self) -> &'o service::Domain<'r, 'c, 'b, 'd, ID> {
        self.root.domain()
    }

    pub(in crate::service) fn shared<'a>(
        &self,
        region: &'a mut region::Token<region::Identity<'d>>,
    ) -> &'a mut shared::Session<'r, 'c, 'b, 'd, ID>
    where
        'o: 'a,
    {
        region.borrow_mut(&self.port().session)
    }
}

impl<'o, 'r, 'c, 'b, 'd, const ID: u8> lending::Root<'d> for Logic<'o, 'r, 'c, 'b, 'd, ID> {
    type Provider = &'o Port<'r, 'c, 'b, 'd, ID>;

    fn provider(self: pin::Pin<&Self>) -> pin::Pin<&Self::Provider> {
        pin::Pin::new(&self.get_ref().root)
    }
}

impl<'d, const ID: u8> SendEvents<'d, Frame, KeyTag<ID>> for &mut Logic<'_, '_, '_, '_, 'd, ID> {
    fn sent(
        self,
        _: Id<'d, KeyTag<ID>>,
        _: egress::Pending,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        self.port().sync();
        self.port().coordination.waiters().wake_flow();
    }

    fn cancel(
        self,
        mut payload: slot::Occupied<'_, Frame>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        if let Some(receipt) = payload.get_mut().tag() {
            receipt.set(true);
            self.port().coordination.waiters().wake_flow();
        }
        drop(payload);
        self.port().sync();
    }
}

impl<'d, const ID: u8> Maintain<'d> for &mut Logic<'_, '_, '_, '_, 'd, ID> {
    fn park(self, Park { work, regions }: Park<'_, '_, 'd>) {
        self.port().coordination.waiters().flush(work);
        self.port().admission().flush(work);
        drain::run(self, work, &mut regions.0);
        replay::run(self, work, &mut regions.0);
        let port = self.port();
        self.heartbeat.emit(port, work, &mut regions.0);
    }
}

impl<'d, const ID: u8> app::Prepare<'d, conn::Transport, Frame, KeyTag<ID>>
    for &mut Logic<'_, '_, '_, '_, 'd, ID>
{
    fn prepare(self, out: app::Output<'_, 'd, conn::Transport, Frame, KeyTag<ID>>) {
        let shared = self.shared(out.driver.region_token());
        if shared
            .connection
            .lifecycle
            .status()
            .can_accept(out.id, status::Input::Frame)
        {
            let source = &mut shared.connection.input;
            let held = !source.is_ready();
            source.settle(out.input, shared.routes.generation(), out.state.received);
            if held && source.is_ready() {
                self.port().admission().wake_credit();
                self.port().coordination.waiters().wake_flow();
            }
        }
        self.port().sync();
    }
}

impl<'w, 'd: 'w, W, const ID: u8> app::Application<'w, 'd, W, KeyTag<ID>>
    for Logic<'_, '_, '_, '_, 'd, ID>
where
    W: wire::Spec + 'd,
{
    type ConnState = conn::Transport;
    type Continuation = resume::Retained;
    type Connect = connect::Full;
    type Failure = Controlled;
    type Send = Frame;
    type Requests = request::Enabled;

    fn send_events(&mut self) -> Option<impl SendEvents<'d, Self::Send, KeyTag<ID>>> {
        Some(self)
    }

    fn output(&mut self) -> Option<impl app::Prepare<'d, Self::ConnState, Self::Send, KeyTag<ID>>> {
        Some(self)
    }

    fn take_close(&self, id: Id<'d, KeyTag<ID>>) -> Option<close::Directive> {
        self.port().transport.take_close(id)
    }

    fn send_failed(
        &self,
        id: Id<'d, KeyTag<ID>>,
        failure: Transmit,
        regions: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) -> Option<Transmit> {
        let stores = self.port().content.stores();
        let change = self.shared(&mut regions.0).fail::<_, false>(
            id,
            recovery::Fault::session(failure::Error::Transmit(failure)),
            self.port().causes(),
            stores,
        );
        match change {
            None => Some(failure),
            Some(_) => {
                self.port().wake_all();
                None
            }
        }
    }

    fn io_fail(
        &mut self,
        errno: Errno,
        id: Id<'d, KeyTag<ID>>,
        _: &mut Self::ConnState,
        close: &impl close::Request,
        driver: &mut driver::Local<'d>,
    ) {
        FailureOwner::Immediate(id).fail(
            self,
            close,
            recovery::Fault::session(failure::Error::Receive { errno }),
            driver.region_token(),
        );
    }

    fn policy(
        &self,
        id: Id<'d, KeyTag<ID>>,
        _: &Self::ConnState,
        _: close::Reason,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> close::Policy {
        self.shared(region)
            .connection
            .lifecycle
            .status()
            .retirement(id)
            .policy()
    }

    fn disconnect(
        &mut self,
        proof: Retired<'d, KeyTag<ID>, Self>,
        _: slot::Occupied<'_, impl AsMut<Self::ConnState>>,
        reason: &close::Reason,
        _: &mut Option<Transmit>,
        driver: &mut driver::Local<'d>,
    ) {
        session::disconnect(self, proof.connection(), *reason, driver.region_token());
    }

    fn maintenance(&mut self) -> Option<impl Maintain<'d>> {
        Some(self)
    }

    fn stopping(&mut self) -> Option<impl app::Stop> {
        Some(self.root)
    }

    fn progress(
        &self,
        region: &region::Token<region::Identity<'d>>,
        _: clock::Clock<'_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        let coord = &self.port().coordination;
        if coord.waiters().has_pending()
            || self.port().admission().has_pending()
            || coord.cancellations.has_pending()
        {
            return ControlFlow::Break(());
        }
        let shared = region.borrow(&self.port().session);
        if shared.recovery.runnable().is_some()
            && shared.connection.input.is_ready()
            && self.port().frames.is_ready()
        {
            return ControlFlow::Break(());
        }
        self.heartbeat.progress(self.port(), region, state)
    }
}

impl<'w, 'd: 'w, W, const ID: u8> app::Connected<'w, 'd, W, KeyTag<ID>>
    for Logic<'_, '_, '_, '_, 'd, ID>
where
    W: wire::Spec + 'd,
{
    fn register(&self, active: &Activation<'_, 'd, KeyTag<ID>>) -> app::Admission {
        use port::error::Open;
        match self.port().transport.try_activate(active) {
            Ok(()) => app::Admission::Attached,
            Err(Open::Unknown | Open::Exhausted) => app::Admission::Rejected(
                close::Directive::cut_final(close::Reason::Capacity(close::Capacity::Transport)),
            ),
            Err(Open::Occupied) => app::Admission::Rejected(close::Directive::cut_final(
                close::Reason::Local(close::LocalOrigin::ResourceFailure),
            )),
        }
    }

    fn connect(
        &mut self,
        active: Activation<'_, 'd, KeyTag<ID>>,
        state: &mut Self::ConnState,
        close: &Closing,
        mut queue: Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Local<'d>,
    ) {
        let (_, _, lifetime, _) = active.into_parts();
        session::connect(
            self,
            lifetime.connection(),
            state,
            close,
            &mut queue,
            lifetime.expires_at(),
            driver.region_token(),
        );
    }
}

impl<'w, 'd: 'w, W, const ID: u8> app::Exhausted<'w, 'd, W, KeyTag<ID>>
    for Logic<'_, '_, '_, '_, 'd, ID>
where
    W: wire::Spec + 'd,
{
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<ID>>,
        cause: Exhaustion,
        driver: &mut driver::Local<'d>,
    ) {
        if self.shared(driver.region_token()).reject(Some(cause)) == conn::Change::Applied {
            self.port().wake_all();
        }
    }
}

impl<'w, 'd: 'w, W, const ID: u8> app::Requests<'w, 'd, W, KeyTag<ID>>
    for Logic<'_, '_, '_, '_, 'd, ID>
where
    W: wire::Spec + 'd,
{
    fn drain(
        &self,
        _: &mut Connection<'w, 'd, KeyTag<ID>, Self, W>,
        requests: &mut request::Requests<'_, '_, 'd, Self::Send, KeyTag<ID>>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        if let Some(mut pause) = Pause::try_new(&self.port().transport, requests) {
            while let Some((tag, mut head)) = pause.head() {
                let accepted = match tag {
                    None => true,
                    Some(lease) => head
                        .region()
                        .borrow_mut(&self.port().session)
                        .routes
                        .project(lease)
                        .is_some_and(|route| {
                            matches!(
                                route.channel.control().phase,
                                channel::Phase::Opening
                                    | channel::Phase::Open
                                    | channel::Phase::Closing
                            )
                        }),
                };
                if (if accepted {
                    head.advance()
                } else {
                    head.discard()
                })
                .is_break()
                {
                    break;
                }
            }
        }
        self.port().sync();
    }
}
