use dope::core::Errno;
use dope::core::driver::route::KeyTag;
use dope::core::driver::{self};
use o3::buffer::pool;
use o3::buffer::write::consume::scope;
mod drain;
mod replay;
pub(in crate::service) mod session;

use std::{ops::ControlFlow, time};

use bindings::endpoint::State;
use dope::core::driver::schedule;
use dope::core::driver::schedule::app::Work;
use dope::core::driver::schedule::clock;
use dope::core::io::{socket, transfer};
use dope::manifold::client::app::admit::Registered;
use dope::manifold::client::app::connect::Full;
use dope::manifold::client::app::failure::Controlled;
use dope::manifold::client::app::{self, request};
use dope::manifold::client::conn::{Activation, Id, Transmit};
use dope::manifold::client::open as opening;
use dope::manifold::client::session::app::drain::Ready;
use dope::manifold::client::session::codec::{self, staging};
use dope::manifold::client::session::{policy, protocol, response, turns};
use dope::manifold::client::{attempt, close, port};
use dope::manifold::network::connection::egress;
use dope::manifold::service::bindings;
use o3::base::cell::{local, region};
use o3::base::time::Positive;
use o3::buffer::{self, hold, resident};
use policy::admit;
use port::error;

use crate::config;
use crate::failure::{self, recovery};
use crate::protocol::wire::frame;
use crate::service::content::ops::{FailureOwner, Input, Ops as _};
use crate::service::content::wait::Blocked;
use crate::service::logic::session::SessionOps as _;
use crate::service::method::Ops as _;
use crate::service::{self, Port, runtime};
use crate::state::{channel, conn, shared};
use dope::manifold::client::session::Blocking;

#[doc(hidden)]
pub struct Logic<'o, 'd, const ID: u8> {
    pub(in crate::service) codec: frame::Codec,
    pub(in crate::service) config: &'o config::Config,
    heartbeat: runtime::Heartbeat<'d, ID>,
}

impl<'o, 'd, const ID: u8> Logic<'o, 'd, ID> {
    pub(in crate::service) fn new<'r, 'c, 'b>(port: &'o Port<'r, 'c, 'b, 'd, ID>) -> Self {
        let config = port.config();
        Self {
            codec: frame::Codec::new(config.tune.frame.get()),
            config,
            heartbeat: runtime::Heartbeat::new(),
        }
    }
}

impl<'o, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, const ID: u8>
    protocol::Spec<'o, 'd, Port<'r, 'c, 'b, 'd, ID>, KeyTag<ID>, 1> for Logic<'o, 'd, ID>
{
    type Codec = frame::Codec;
    type Connect = Full;
    type ConnState = conn::Transport;
    type Failure = Controlled;
    type Requests = request::Enabled;
    type Response = response::Immediate;
    type Receipt = conn::phase::Phase;
    type Send = pool::Cursor;

    fn codec<'a>(
        owner: &'a State<'o, 'd, Port<'r, 'c, 'b, 'd, ID>, Self, KeyTag<ID>, 1>,
    ) -> &'a Self::Codec {
        &owner.logic().codec
    }

    fn receipt(
        _: &State<'o, 'd, Port<'r, 'c, 'b, 'd, ID>, Self, KeyTag<ID>, 1>,
        _: Id<'d, KeyTag<ID>>,
        state: &Self::ConnState,
        _: &region::Token<region::Identity<'d>>,
    ) -> Self::Receipt {
        state.phase
    }

    fn received(
        owner: &mut State<'o, 'd, Port<'r, 'c, 'b, 'd, ID>, Self, KeyTag<ID>, 1>,
        receipt: Self::Receipt,
        has_prefix: bool,
        context: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send, KeyTag<ID>>,
    ) {
        if receipt == conn::phase::Phase::Ready {
            return;
        }
        context.state.received = receipt;
        if !has_prefix {
            let epoch = context.conn_id;
            owner.with_shared(context.region(), |shared| {
                if let conn::Input::Unbound(_, phase) = &mut shared.connection.input
                    && shared
                        .connection
                        .lifecycle
                        .status()
                        .can_accept(epoch, conn::status::Input::Frame)
                {
                    *phase = receipt;
                }
            });
        }
    }

    fn stalled(
        owner: &mut State<'o, 'd, Port<'r, 'c, 'b, 'd, ID>, Self, KeyTag<ID>, 1>,
        cause: &dope::manifold::app::receive::Failure,
        context: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send, KeyTag<ID>>,
    ) -> dope::manifold::client::session::Blocking {
        use dope::manifold::app::receive::Failure;
        let resource = match cause {
            Failure::Staging(error) => owner.port().content.retry_staging(error),
            _ => None,
        };
        let resource = match resource {
            Some(resource) => resource,
            _ => return Blocking::Unsupported,
        };
        let attempt = owner
            .port()
            .content
            .attempt(context.conn_id, context.wake_target());
        block(owner, attempt.block(resource), context)
    }

    fn decode<R>(
        owner: &mut State<'o, 'd, Port<'r, 'c, 'b, 'd, ID>, Self, KeyTag<ID>, 1>,
        _: Id<'d, KeyTag<ID>>,
        storage: &mut R,
        _: &mut (),
        budget: &resident::Budget<'d>,
        limit: staging::Limit,
        context: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send, KeyTag<ID>>,
    ) -> codec::Step<response::Direct>
    where
        R: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        let bytes = storage.as_ref();
        let epoch = context.conn_id;
        let parts = context.parts();
        owner.with_shared(parts.driver.region_token(), |shared| {
            let status = shared.connection.lifecycle.status();
            if !status.can_accept(epoch, conn::status::Input::Frame) {
                return;
            }
            let bound = match shared.connection.input {
                conn::Input::Held(_) => return,
                conn::Input::Partial(bound) => bound,
                input => {
                    let generation = match input {
                        conn::Input::Unbound(generation, _) => generation,
                        _ => shared.routes.generation(),
                    };
                    let phase = match &shared.connection.input {
                        conn::Input::Unbound(_, phase) => phase,
                        _ => &parts.state.received,
                    };
                    let Some([tag, high, low]) = bytes.first_chunk::<3>().copied() else {
                        shared.connection.input = conn::Input::Unbound(generation, *phase);
                        return;
                    };
                    let channel = u16::from_be_bytes([high, low]);
                    if channel == 0 {
                        conn::Owner::Connection {
                            phase: *phase,
                            closing: status.is_closing(),
                        }
                    } else {
                        let lease = shared.routes.lease(channel).filter(|lease| {
                            generation.is_some_and(|generation| generation.admits(*lease))
                        });
                        match lease {
                            Some(lease) => {
                                let (sent, published) = if tag == frame::Type::METHOD {
                                    shared
                                        .routes
                                        .project(lease, |view| {
                                            let sent = view.channel.method_state().methods.sent();
                                            (sent, view.channel.publish().published())
                                        })
                                        .unwrap_or((None, 0))
                                } else {
                                    (None, 0)
                                };
                                conn::Owner::Channel {
                                    lease,
                                    sent,
                                    published,
                                }
                            }
                            None => conn::Owner::Unknown,
                        }
                    }
                }
            };
            shared.connection.input = conn::Input::Held(bound);
        });
        drop(parts);
        let (count, kind) = match owner.logic().codec.read(bytes) {
            ControlFlow::Break(required) => {
                return codec::Step::wait(storage, limit, Some(required));
            }
            ControlFlow::Continue(frame) => frame,
        };
        let input = match buffer::Input::from(storage)
            .try_prefix::<{ transfer::MAX_BYTES as u32 }>(0, count)
        {
            Ok(input) => input,
            Err(cause) => return reject(owner, cause, context),
        };
        let conn = context.conn_id;
        let attempt = owner.port().content.attempt(conn, context.wake_target());
        let received = {
            let mut parts = context.parts();
            let (valid, closing) = owner.with_shared(parts.driver.region_token(), |shared| {
                let state = shared.connection.lifecycle.status();
                (
                    state.can_accept(conn, conn::status::Input::Frame),
                    state.is_closing(),
                )
            });
            let result = if !valid {
                parts.close.request(
                    conn::status::Retirement::Permanent
                        .abort(close::Reason::Local(close::LocalOrigin::Superseded)),
                );
                Ok(Input::Committed)
            } else {
                match kind {
                    Ok(Some(frame::Kind::Header(_) | frame::Kind::Body(_))) if closing => {
                        Ok(Input::Committed)
                    }
                    Ok(Some(kind)) => {
                        let payload =
                            match input.try_plan(budget, frame::HEADER_LEN..count.get() - 1) {
                                Ok(payload) => payload,
                                Err(cause) => {
                                    drop(parts);
                                    return reject(owner, scope::Error::Range(cause), context);
                                }
                            };
                        match kind {
                            frame::Kind::Method(channel) => {
                                owner.recv(channel, payload, closing, attempt, &mut parts)
                            }
                            frame::Kind::Header(channel) => {
                                owner.header(channel, payload, attempt, parts.driver.region_token())
                            }
                            frame::Kind::Body(channel) => {
                                owner.body(channel, payload, attempt, parts.driver.region_token())
                            }
                        }
                    }
                    Ok(None) => Ok(Input::Committed),
                    Err(fault) => Err(failure::Error::Frame(fault)),
                }
            };
            match result {
                Ok(received) => received,
                Err(error) => {
                    let mut close = |next| parts.close.request(next);
                    let region = parts.driver.region_token();
                    if parts.state.phase == conn::phase::Phase::Ready
                        && let Some(reply) = error.close_reply()
                    {
                        owner.start_close(
                            &mut close,
                            conn,
                            error.into(),
                            reply,
                            &mut parts.sink,
                            region,
                        );
                    } else {
                        owner.fail_session(
                            &mut close,
                            FailureOwner::Immediate(conn),
                            recovery::Fault::session(error),
                            region,
                        );
                    }
                    Input::Committed
                }
            }
        };
        let delivery = match received {
            Input::Committed => response::Direct::Committed,
            Input::Blocked(blocked) => match block(owner, blocked, context) {
                Blocking::Registered => response::Direct::RetryInput,
                Blocking::Unsupported => response::Direct::Committed,
            },
        };
        if delivery == response::Direct::Committed {
            let received = context.state.received;
            owner.with_shared(context.region(), |shared| {
                if shared
                    .connection
                    .lifecycle
                    .status()
                    .can_accept(conn, conn::status::Input::Frame)
                {
                    shared.connection.input =
                        conn::Input::Unbound(shared.routes.generation(), received);
                }
            });
        }
        codec::Step::item(input, delivery)
    }

    fn decode_eof<R>(
        _: &mut State<'o, 'd, Port<'r, 'c, 'b, 'd, ID>, Self, KeyTag<ID>, 1>,
        _: &mut (R, ()),
        _: &resident::Budget<'d>,
        _: staging::Limit,
        _: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send, KeyTag<ID>>,
    ) -> Result<codec::Finish<response::Direct>, response::Direct>
    where
        R: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        Ok(codec::Finish::Empty)
    }
}

fn reject<'o, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, const ID: u8>(
    owner: &mut State<'o, 'd, Port<'r, 'c, 'b, 'd, ID>, Logic<'o, 'd, ID>, KeyTag<ID>, 1>,
    cause: scope::Error,
    context: &mut turns::Context<'_, 'd, conn::Transport, pool::Cursor, KeyTag<ID>>,
) -> codec::Step<response::Direct> {
    let mut parts = context.parts();
    let epoch = parts.conn_id;
    let mut close = |plan| parts.close.request(plan);
    owner.fail_session(
        &mut close,
        FailureOwner::Immediate(epoch),
        recovery::Fault::session(failure::Error::Input(cause)),
        parts.driver.region_token(),
    );
    codec::Step::rejected(response::Direct::Committed)
}

fn block<'o, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, const ID: u8>(
    owner: &mut State<'o, 'd, Port<'r, 'c, 'b, 'd, ID>, Logic<'o, 'd, ID>, KeyTag<ID>, 1>,
    blocked: Blocked<'d, ID>,
    context: &mut turns::Context<'_, 'd, conn::Transport, pool::Cursor, KeyTag<ID>>,
) -> Blocking {
    match owner.port().content.register(blocked) {
        Ok(()) => Blocking::Registered,
        Err(error) => {
            let mut parts = context.parts();
            let mut close = |plan| parts.close.request(plan);
            owner.fail_session(
                &mut close,
                FailureOwner::Immediate(parts.conn_id),
                recovery::Fault::terminal(error.into()),
                parts.driver.region_token(),
            );
            Blocking::Unsupported
        }
    }
}

impl<'o, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, const ID: u8>
    admit::Register<'o, 'd, Port<'r, 'c, 'b, 'd, ID>, KeyTag<ID>, 1> for Logic<'o, 'd, ID>
{
    fn register(
        owner: &State<'o, 'd, Port<'r, 'c, 'b, 'd, ID>, Self, KeyTag<ID>, 1>,
        active: &Activation<'_, 'd, KeyTag<ID>>,
    ) -> app::Admission {
        match owner.root().domain().transport.try_activate(active) {
            Ok(()) => app::Admission::Attached,
            Err(error::Open::Unknown | error::Open::Exhausted) => app::Admission::Rejected(
                close::Directive::cut_final(close::Reason::Capacity(close::Capacity::Transport)),
            ),
            Err(error::Open::Occupied) => app::Admission::Rejected(close::Directive::cut_final(
                close::Reason::Local(close::LocalOrigin::ResourceFailure),
            )),
        }
    }
}

impl<'o, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, const ID: u8>
    policy::Output<'o, 'd, Port<'r, 'c, 'b, 'd, ID>, KeyTag<ID>, 1> for Logic<'o, 'd, ID>
{
    fn sent(
        owner: &mut State<'o, 'd, Port<'r, 'c, 'b, 'd, ID>, Self, KeyTag<ID>, 1>,
        _: Id<'d, KeyTag<ID>>,
        _: egress::Pending,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        service::Admission::new(owner.root().domain()).sync();
    }

    fn flush<'w, W: dope::manifold::network::wire::Spec + 'w>(
        owner: &mut State<'o, 'd, Port<'r, 'c, 'b, 'd, ID>, Self, KeyTag<ID>, 1>,
        context: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send, KeyTag<ID>>,
        input: dope::manifold::client::session::Input,
        _: &W::Connection<'w, KeyTag<ID>>,
    ) {
        let epoch = context.conn_id;
        let received = context.state.received;
        let ready = owner.with_shared(context.region(), |shared| {
            if !shared
                .connection
                .lifecycle
                .status()
                .can_accept(epoch, conn::status::Input::Frame)
            {
                return false;
            }
            shared
                .connection
                .input
                .settle(input, shared.routes.generation(), received)
        });
        if ready {
            owner.port().admission().wake_credit();
            owner.port().coordination().waiters().wake_flow();
        }
        service::Admission::new(owner.root().domain()).sync();
    }

    fn cancel(
        owner: &State<'o, 'd, Port<'r, 'c, 'b, 'd, ID>, Self, KeyTag<ID>, 1>,
        payload: o3::mem::slot::Occupied<'_, Self::Send>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        drop(payload);
        service::Admission::new(owner.root().domain()).sync();
    }
}

impl<'o, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, const ID: u8>
    policy::Connected<'o, 'd, Port<'r, 'c, 'b, 'd, ID>, KeyTag<ID>, 1> for Logic<'o, 'd, ID>
{
    type Activation = Registered;

    fn connect(
        owner: &mut State<'o, 'd, Port<'r, 'c, 'b, 'd, ID>, Self, KeyTag<ID>, 1>,
        _: attempt::Completion<'_, 'd, KeyTag<ID>>,
        _: socket::Addr,
        mut ctx: turns::Startup<'_, 'd, Self::ConnState, Self::Send, KeyTag<ID>>,
    ) {
        let epoch = ctx.connection();
        let until = ctx.lifetime.expires_at();
        let mut close = |plan| ctx.close.request(plan);
        owner.connect(
            epoch,
            ctx.state,
            &mut close,
            &mut ctx.sink,
            until,
            ctx.driver.region_token(),
        );
    }
}

impl<'o, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, const ID: u8>
    policy::Exhausted<'o, 'd, Port<'r, 'c, 'b, 'd, ID>, KeyTag<ID>, 1> for Logic<'o, 'd, ID>
{
    fn exhaust(
        owner: &mut State<'o, 'd, Port<'r, 'c, 'b, 'd, ID>, Self, KeyTag<ID>, 1>,
        _: attempt::Completion<'_, 'd, KeyTag<ID>>,
        cause: opening::Exhaustion,
        driver: &mut driver::Local<'d>,
    ) {
        let change = owner.with_shared(driver.region_token(), |shared| shared.reject(Some(cause)));
        if change == conn::Change::Applied {
            owner.port().wake_all();
        }
    }
}

impl<'o, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, const ID: u8>
    policy::Lifecycle<'o, 'd, Port<'r, 'c, 'b, 'd, ID>, KeyTag<ID>, 1> for Logic<'o, 'd, ID>
{
    type Drain = Ready;

    fn take_close(
        owner: &State<'o, 'd, Port<'r, 'c, 'b, 'd, ID>, Self, KeyTag<ID>, 1>,
        conn: Id<'d, KeyTag<ID>>,
    ) -> Option<close::Directive> {
        owner.root().domain().transport.take_close(conn)
    }

    fn transmit_failed(
        owner: &State<'o, 'd, Port<'r, 'c, 'b, 'd, ID>, Self, KeyTag<ID>, 1>,
        conn: Id<'d, KeyTag<ID>>,
        failure: Transmit,
        regions: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) -> Option<Transmit> {
        let source = conn;
        let stores = owner.port().content.stores();
        let change = owner.with_shared(&mut regions.0, |shared| {
            shared.fail(
                source,
                recovery::Fault::session(failure::Error::Transmit(failure)),
                // Preserve the generation's first cause when a later send failure is fatal.
                || None,
                stores,
            )
        });
        match change {
            shared::Failure::Ignored => Some(failure),
            shared::Failure::Applied(_) => {
                owner.port().wake_all();
                None
            }
        }
    }

    fn io_fail(
        owner: &mut State<'o, 'd, Port<'r, 'c, 'b, 'd, ID>, Self, KeyTag<ID>, 1>,
        errno: Errno,
        context: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send, KeyTag<ID>>,
    ) {
        let mut parts = context.parts();
        let epoch = parts.conn_id;
        let mut close = |plan| parts.close.request(plan);
        owner.fail_session(
            &mut close,
            FailureOwner::Immediate(epoch),
            recovery::Fault::session(failure::Error::Receive { errno }),
            parts.driver.region_token(),
        );
    }

    fn clear_send<'turn>(
        owner: &State<'o, 'd, Port<'r, 'c, 'b, 'd, ID>, Self, KeyTag<ID>, 1>,
        conn: Id<'d, KeyTag<ID>>,
        context: &mut turns::Retirement<'_, 'turn, 'd>,
    ) -> egress::Cleared {
        let (work, region) = context.parts();
        let mut drain = match owner.root().domain().transport.retire(conn, work, region) {
            ControlFlow::Break(done) => return done,
            ControlFlow::Continue(drain) => drain,
        };
        while let o3::mem::quota::Admission::Item(frame) = drain.take() {
            drop(frame);
        }
        drain.finish()
    }

    fn quarantine(
        owner: &State<'o, 'd, Port<'r, 'c, 'b, 'd, ID>, Self, KeyTag<ID>, 1>,
        conn: Id<'d, KeyTag<ID>>,
        _: &mut Self::ConnState,
        reason: close::Reason,
        regions: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        let region = &mut regions.0;
        let epoch = conn;
        owner.with_shared(region, |shared| shared.retire(epoch, reason.into()));
    }

    fn policy(
        owner: &State<'o, 'd, Port<'r, 'c, 'b, 'd, ID>, Self, KeyTag<ID>, 1>,
        conn: Id<'d, KeyTag<ID>>,
        _: &Self::ConnState,
        _: close::Reason,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> close::Policy {
        let epoch = conn;
        owner.with_shared(region, |shared| {
            shared
                .connection
                .lifecycle
                .status()
                .retirement(epoch)
                .policy()
        })
    }

    fn disconnect(
        owner: &mut State<'o, 'd, Port<'r, 'c, 'b, 'd, ID>, Self, KeyTag<ID>, 1>,
        context: turns::Retired<
            '_,
            'd,
            Self::ConnState,
            KeyTag<ID>,
            State<'o, 'd, Port<'r, 'c, 'b, 'd, ID>, Self, KeyTag<ID>, 1>,
        >,
    ) {
        let reason = *context.reason();
        let (drained, _, region) = context.into_parts();
        owner.disconnect(drained.connection(), reason, region);
    }
}

impl<'o, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, const ID: u8>
    policy::Requests<'o, 'd, Port<'r, 'c, 'b, 'd, ID>, KeyTag<ID>, 1> for Logic<'o, 'd, ID>
{
    fn drain(
        owner: &State<'o, 'd, Port<'r, 'c, 'b, 'd, ID>, Self, KeyTag<ID>, 1>,
        requests: &mut request::Requests<'_, '_, 'd, Self::Send, KeyTag<ID>>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        let endpoint = owner;
        if let Some(mut pause) = owner.root().domain().transport.pause(requests) {
            while let Some((tag, mut head)) = pause.head() {
                let accepted = match tag {
                    None => true,
                    Some(lease) => endpoint.with_shared(head.region(), |shared| {
                        matches!(
                            shared
                                .routes
                                .project(lease, |route| route.channel.control().phase),
                            Some(
                                channel::Phase::Opening
                                    | channel::Phase::Open
                                    | channel::Phase::Closing
                            )
                        )
                    }),
                };
                if !(if accepted {
                    head.advance()
                } else {
                    head.discard()
                }) {
                    break;
                }
            }
        }
        service::Admission::new(endpoint.port()).sync();
    }
}

impl<'o, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, const ID: u8>
    policy::Scheduling<'o, 'd, Port<'r, 'c, 'b, 'd, ID>, KeyTag<ID>, 1> for Logic<'o, 'd, ID>
{
    fn park<'turn>(
        owner: &mut State<'o, 'd, Port<'r, 'c, 'b, 'd, ID>, Self, KeyTag<ID>, 1>,
        work: Work<'turn, 'd>,
        region: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        let endpoint = owner;
        endpoint.port().coordination().waiters().flush(work);
        endpoint.port().admission().flush(work);
        drain::run(endpoint, work, &mut region.0);
        replay::run(endpoint, work, &mut region.0);
        let port = endpoint.port();
        endpoint
            .logic_mut()
            .heartbeat
            .emit(port, work, &mut region.0);
    }

    fn shutdown(owner: &mut State<'o, 'd, Port<'r, 'c, 'b, 'd, ID>, Self, KeyTag<ID>, 1>) {
        owner.port().wake_all();
    }

    fn progress(
        owner: &State<'o, 'd, Port<'r, 'c, 'b, 'd, ID>, Self, KeyTag<ID>, 1>,
        region: &region::Token<region::Identity<'d>>,
        _: clock::Clock<'_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        let endpoint = owner;
        let coord = endpoint.port().coordination();
        if coord.waiters().has_pending()
            || endpoint.port().admission().has_pending()
            || coord.cancellations.has_pending()
        {
            return ControlFlow::Break(());
        }
        if endpoint
            .port()
            .session
            .read(local::Read::new(region), |shared| {
                shared.recovery.runnable().is_some() && shared.connection.input.is_ready()
            })
            && endpoint.port().replay_available()
        {
            return ControlFlow::Break(());
        }
        owner.logic().heartbeat.progress(endpoint.port(), region, state)
    }

    fn inbound(
        _: &State<'o, 'd, Port<'r, 'c, 'b, 'd, ID>, Self, KeyTag<ID>, 1>,
        _: Id<'d, KeyTag<ID>>,
        state: &Self::ConnState,
        base: Positive,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> app::Inbound {
        use o3::base::time::Zero;

        use crate::state::conn::phase::Phase;

        if state.phase != Phase::Ready {
            return app::Inbound::Awaiting(base);
        }
        let seconds = u64::from(state.negotiated.heartbeat);
        match Positive::try_new(time::Duration::from_secs(seconds)) {
            Ok(window) => app::Inbound::Awaiting(window),
            Err(Zero) => app::Inbound::Quiescent,
        }
    }
}
