use std::{mem, num, ops::ControlFlow, task::Poll};

use dope::core::driver::schedule::ready::wake::queue;
use dope::manifold::client::{
    close,
    port::{Slot, error::Write},
};
use dope::net::link::egress::Rejection;
use dope_fiber::task::context::Context;
use o3::depot::queue::resident::fifo;

use crate::adapter::Wait;
use crate::adapter::channel::{Lease, receipt::Receipt, route::Route};
use crate::adapter::conn::{Observe, Scope};
use crate::adapter::publish::send::{
    admit::{self, Admission},
    mode::Mode,
};
use crate::adapter::publish::{Request, limit::Limit, request::Checked};
use crate::failure::{self, terminal};
use crate::message::property::Properties;
use crate::protocol::method::{Encode, basic};
use crate::protocol::wire::frame;
use crate::service::{Domain, EpochAccess, cancel::Ticket};
use crate::state::channel::{cancel::lanes, publish::streams::Reply};
use crate::state::conn::status::Retirement;

enum Frame<M, C> {
    Method(M),
    Content(C),
}

pub(in crate::adapter::publish) enum Content<'properties, 'body> {
    Header(&'properties Properties, &'body [u8]),
    Body(frame::Body<'body>),
}

pub(in crate::adapter::publish) enum Publication<
    'properties,
    'body,
    'o,
    'r,
    'c,
    'b,
    'd,
    const ID: u8,
    W,
> {
    Content {
        route: Route<'o, 'r, 'c, 'b, 'd, ID>,
        publish: Ticket<'o, 'd, lanes::Publish, ID>,
        maximum: num::NonZero<u32>,
        content: Content<'properties, 'body>,
        credit: queue::Registration<'o, 'd, fifo::Scope<'c>>,
    },
    Wait(Receipt<'o, 'r, 'c, 'b, 'd, ID>, W),
}

pub(in crate::adapter::publish) enum Phase<
    'exchange,
    'key,
    'properties,
    'body,
    'o,
    'r: 'o,
    'c: 'r,
    'b: 'c,
    'd: 'b,
    const ID: u8,
    M: Mode<'o, 'd, ID>,
    A: Scope<'d, ID>,
> {
    Start {
        core: &'o Domain<'r, 'c, 'b, 'd, ID>,
        scope: A,
        wait: A::Wait<'o>,
        lease: Lease<'c, 'd, ID>,
        draft: Request<'exchange, 'key, 'properties, 'body>,
    },
    Method {
        route: Route<'o, 'r, 'c, 'b, 'd, ID>,
        input: Checked<'exchange, 'key, 'properties, 'body>,
        credit: Wait<'o, 'c, 'd>,
    },
    Published {
        confirm: M::Ticket,
        state: Publication<'properties, 'body, 'o, 'r, 'c, 'b, 'd, ID, M::Waiting>,
    },
    Done,
}

impl<
    'exchange,
    'key,
    'properties,
    'body,
    'o,
    'r,
    'c,
    'b,
    'd,
    const ID: u8,
    M: Mode<'o, 'd, ID>,
    A: Scope<'d, ID>,
> Phase<'exchange, 'key, 'properties, 'body, 'o, 'r, 'c, 'b, 'd, ID, M, A>
{
    pub(in crate::adapter::publish) fn new(
        core: &'o Domain<'r, 'c, 'b, 'd, ID>,
        scope: A,
        lease: Lease<'c, 'd, ID>,
        draft: Request<'exchange, 'key, 'properties, 'body>,
    ) -> Self {
        Self::Start {
            core,
            scope,
            wait: A::Wait::default(),
            lease,
            draft,
        }
    }

    pub(in crate::adapter::publish) fn cancel(&mut self) {
        match self {
            Self::Method { route, credit, .. } => credit.cancel(route.core().admission()),
            Self::Published { state, confirm } => {
                if let Publication::Content { publish, .. } = state {
                    publish.cancel();
                }
                if let Some(ticket) = confirm.ticket() {
                    ticket.cancel();
                }
            }
            Self::Start { .. } | Self::Done => {}
        }
    }

    pub(in crate::adapter::publish) fn poll(
        &mut self,
        context: &mut Context<'_, 'd>,
    ) -> Poll<Result<M, failure::Runtime<'c, 'b, 'd, ID>>> {
        let error = 'send: loop {
            let (route, writing) = match self {
                Self::Start {
                    core,
                    scope,
                    wait,
                    lease,
                    draft,
                } => {
                    let wake = context.completion();
                    let ready =
                        match scope.poll(Observe { core }, wait, context.region_token(), wake) {
                            Poll::Pending => return Poll::Pending,
                            Poll::Ready(Ok(ready)) => ready,
                            Poll::Ready(Err(error)) => break error,
                        };
                    let route = Route::new(core, ready, *lease);
                    let limit = match Limit::read(route, context.region_token()) {
                        Ok(limit) => limit,
                        Err(error) => break error,
                    };
                    let input = match draft.check(limit) {
                        Ok(input) => input,
                        Err(error) => break error.into(),
                    };
                    *self = Self::Method {
                        route,
                        input,
                        credit: Wait::new(),
                    };
                    continue;
                }
                Self::Method {
                    route,
                    input,
                    credit,
                } => {
                    if M::SENT.is_continue() {
                        match admit::confirm_input(*route, context, credit) {
                            Ok(Poll::Ready(())) => {}
                            Ok(Poll::Pending) => return Poll::Pending,
                            Err(error) => break error,
                        }
                    }
                    (*route, Frame::Method((input, credit)))
                }
                Self::Published {
                    state:
                        Publication::Content {
                            route,
                            publish,
                            content,
                            maximum,
                            credit,
                        },
                    ..
                } => (*route, Frame::Content((publish, content, *maximum, credit))),
                Self::Published {
                    state: Publication::Wait(receipt, waiting),
                    confirm: ticket,
                } => {
                    let Some(ticket) = ticket.ticket() else {
                        unreachable!("confirm");
                    };
                    let receipt = *receipt;
                    let wake = context.completion();
                    let state = context.region_token().borrow_mut(&receipt.core().session);
                    let reply = state
                        .routes
                        .project(receipt.lease().raw())
                        .and_then(|view| view.channel.confirm().poll(ticket.identity(), wake));
                    let result = match reply {
                        Some(Ok(Some(output))) => Ok(M::output(waiting, output)),
                        Some(Ok(None)) => return Poll::Pending,
                        Some(Err(cause)) => Err(cause.branded()),
                        None => Err(
                            match state
                                .connection
                                .lifecycle
                                .status()
                                .terminal(receipt.ready.epoch().raw())
                            {
                                Some(cause) => terminal::Outcome::retain(cause).branded(),
                                None => failure::Error::Closed.into(),
                            },
                        ),
                    };
                    ticket.complete();
                    *self = Self::Done;
                    receipt.collect(context.region_token());
                    return Poll::Ready(result);
                }
                Self::Done => {
                    return Poll::Ready(Err(failure::Error::Polled.into()));
                }
            };
            let core = route.core();
            let target = route.epoch().raw();
            let lease = route.lease();
            'credit: {
                let Some(mut output) = core.acquire() else {
                    break 'credit;
                };
                let tail = match &writing {
                    Frame::Method((input, _)) => {
                        basic::Publish {
                            exchange: input.exchange.into(),
                            routing_key: input.key,
                            mandatory: input.mandatory,
                            immediate: false,
                        }
                        .write(&mut output, lease.id());
                        None
                    }
                    Frame::Content((_, content, maximum, _)) => match **content {
                        Content::Header(props, body) => {
                            let frame = frame::Encoder::new(&mut output);
                            props.encode(frame.out, body.len() as u64);
                            frame.finish(frame::Type::HEADER, lease.id());
                            frame::Body::new(body)
                        }
                        Content::Body(rest) => {
                            let (body, tail) = rest.split(*maximum);
                            frame::body(&mut output, lease.id(), body);
                            tail
                        }
                    },
                };
                let frame = match core.encode(output, None) {
                    Ok(frame) => frame,
                    Err(error) => {
                        break 'send route.gate.error(context.region_token(), error.into());
                    }
                };
                let refusal = 'reserve: {
                    let mut storage = mem::MaybeUninit::uninit();
                    let mut slot = match core.reserve(
                        context.region_token(),
                        target,
                        frame,
                        Some(lease.raw()),
                        &mut storage,
                    ) {
                        Ok(slot) => slot,
                        Err(error) => break 'reserve error,
                    };
                    let error = 'reserved: {
                        let (bytes, token) = slot.get_mut().parts();
                        let state = token.borrow_mut(&core.session);
                        match writing {
                            Frame::Method((input, credit)) => {
                                let (publish, confirm) =
                                    match admit::begin::<ID, M>(route, state, bytes.as_ref().len())
                                    {
                                        Ok(Admission::Started(tickets)) => tickets,
                                        Ok(Admission::Wait(lane)) => {
                                            drop(slot);
                                            core.sync();
                                            if let Err(error) = core.admission().wait_channel(
                                                lane,
                                                credit.credit(),
                                                &context.completion(),
                                            ) {
                                                break 'send error.into();
                                            }
                                            return Poll::Pending;
                                        }
                                        Err(error) => break 'reserved error,
                                    };
                                Slot::publish(slot);
                                *self = Self::Published {
                                    confirm,
                                    state: Publication::Content {
                                        route,
                                        publish,
                                        maximum: input.max(),
                                        content: Content::Header(input.properties, input.body),
                                        credit: queue::Registration::new(),
                                    },
                                };
                                continue 'send;
                            }
                            Frame::Content((publish, content, _, credit)) => {
                                let view = match state.try_content(
                                    target,
                                    lease.raw(),
                                    bytes.as_ref().len(),
                                ) {
                                    Ok(view) => view,
                                    Err(error) => break 'reserved error.into(),
                                };
                                let channel = view.channel.publish();
                                let Some(active) = channel.publishing.get(publish.identity())
                                else {
                                    break 'reserved failure::Error::Closed;
                                };
                                if let Some(rest) = tail {
                                    Slot::publish(slot);
                                    credit.clear();
                                    *content = Content::Body(rest);
                                    continue 'send;
                                }
                                let next = channel.methods.next::<false>().1;
                                active.finish();
                                let reply = channel.control.reply.take();
                                let lane = view.lane;
                                Slot::publish(slot);
                                publish.complete();
                                let done = match M::SENT {
                                    ControlFlow::Break(output) => {
                                        *self = Self::Done;
                                        Some(output)
                                    }
                                    ControlFlow::Continue(waiting) => {
                                        let Self::Published { state, .. } = self else {
                                            unreachable!("publish")
                                        };
                                        *state = Publication::Wait(route.receipt(), waiting);
                                        None
                                    }
                                };
                                if let Some(reply) = reply
                                    && let Err(error) = core.reply(
                                        context.region_token(),
                                        target,
                                        lease.raw(),
                                        reply,
                                    )
                                {
                                    core.fail(context.region_token(), target, error);
                                }
                                if let Some(next) = next
                                    && let Err(error) = core.send_control(
                                        context.region_token(),
                                        target,
                                        lease.raw(),
                                        next,
                                    )
                                {
                                    core.fail(context.region_token(), target, error);
                                }
                                core.admission().wake_channel(lane);
                                if let Some(output) = done {
                                    return Poll::Ready(Ok(output));
                                }
                                continue 'send;
                            }
                        }
                    };
                    drop(slot);
                    core.sync();
                    break 'send route.gate.error(context.region_token(), error);
                };
                let error = match refusal {
                    Write::Rejected(Rejection::Capacity { .. }) => break 'credit,
                    Write::Unknown | Write::Inactive => failure::Error::Closed,
                    Write::Rejected(cause) => failure::Error::Egress(cause),
                };
                break 'send route.gate.error(context.region_token(), error);
            }
            let wake = context.completion();
            let state = match route.gate.read(context.region_token()) {
                EpochAccess::Live(state) => state,
                EpochAccess::Terminal(cause) => break cause.branded(),
                EpochAccess::Unknown => break failure::Error::Closed.into(),
            };
            let credit = match writing {
                Frame::Method((_, credit)) => credit.credit(),
                Frame::Content((_, _, _, credit)) => credit,
            };
            if let Err(error) = core.admission().wait_credit(credit, &wake) {
                break error.into();
            }
            if state.routes.lease(lease.id()) != Some(lease.raw()) {
                credit.clear();
                break failure::Error::Closed.into();
            }
            return Poll::Pending;
        };
        if let Self::Published {
            state: Publication::Content { route, publish, .. },
            confirm,
        } = self
        {
            let core = route.core();
            let mut close = false;
            if let EpochAccess::Live(state) = route.gate.with(context.region_token())
                && let Some(view) = state.routes.project(route.lease().raw())
                && let Some(active) = view.channel.publish().publishing.get(publish.identity())
            {
                active.finish();
                close = true;
            }
            publish.cancel();
            if let Some(ticket) = confirm.ticket() {
                ticket.cancel();
            }
            if close {
                core.transport.close(
                    route.epoch().raw(),
                    Retirement::Permanent.abort(close::Reason::Protocol),
                );
                core.coordination.waiters().wake_all();
            }
        } else {
            self.cancel();
        }
        *self = Self::Done;
        Poll::Ready(Err(error))
    }
}
