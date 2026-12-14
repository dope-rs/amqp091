use std::{mem, task};

use dope::core::driver::schedule::ready::wake;
use dope::manifold::client::port::{Slot, error::Write};
use dope::net::link::egress::Rejection;
use o3::base::cell::region;

use crate::adapter::channel::route;
use crate::adapter::method::{Call, admit::Admit, call::sealed::Stage};
use crate::adapter::{Wait, conn, consumer};
use crate::failure::{self, terminal};
use crate::protocol::method::{self, Reply};
use crate::service::{self, cancel};
use crate::state::channel::cancel::lanes;
use crate::state::channel::methods::DetachAction;
use crate::state::work::requests;

impl<'d, const ID: u8, M: requests::Source<'d>> method::Op<'d, ID> for M
where
    M::Policy<ID>: Admit<'d, M, ID>,
{
    fn poll<'o, 'r: 'o, 'c: 'r, 'b: 'c, A: conn::Scope<'d, ID>>(
        call: &mut Call<'o, 'r, 'c, 'b, 'd, ID, Self, A>,
        access: &mut region::Token<region::Identity<'d>>,
        wake: wake::Address<'d>,
    ) -> task::Poll<Result<Self::Output<'o, 'r, 'c, 'b, ID>, failure::Runtime<'c, 'b, 'd, ID>>>
    where
        'd: 'b,
    {
        let error = 'failed: loop {
            match &mut call.stage {
                Stage::Start {
                    core,
                    scope,
                    wait,
                    lease,
                    ..
                } => {
                    let core = *core;
                    let lease = *lease;
                    let target = match scope.poll(conn::Observe { core }, wait, access, wake) {
                        task::Poll::Pending => return task::Poll::Pending,
                        task::Poll::Ready(Ok(target)) => target,
                        task::Poll::Ready(Err(error)) => break 'failed error,
                    };
                    let route = route::Route::new(core, target, lease);
                    let expect = M::Response::KIND;
                    let (lane, ticket, action, next) = {
                        let state = match route.gate.with(access) {
                            service::EpochAccess::Live(state) => state,
                            service::EpochAccess::Terminal(cause) => break 'failed cause.branded(),
                            service::EpochAccess::Unknown => {
                                break 'failed failure::Error::Closed.into();
                            }
                        };
                        let Some(view) = state.routes.project(lease.raw()) else {
                            break 'failed failure::Error::Closed.into();
                        };
                        let state = view.channel.method_state();
                        let registry = &core.coordination.cancellations;
                        let source = match registry.lane(view.index, lanes::Kind::Method) {
                            Ok(source) => source,
                            Err(cause) => break 'failed failure::Error::Cancellation(cause).into(),
                        };
                        let (action, next) = match source.front() {
                            Some(held) if held.lease == lease.raw() => {
                                let _ = source.pop_front();
                                match state.methods.reap(
                                    state.phase,
                                    state.publishing.is_active(),
                                    held.identity,
                                ) {
                                    Ok(result) => (Some(result.action), result.control),
                                    Err(cause) => break 'failed cause.into(),
                                }
                            }
                            _ => (None, None),
                        };
                        let view = if let Some(DetachAction::RetireConsumer(key)) = action {
                            core.retire(access, lease, key);
                            let state = match route.gate.with(access) {
                                service::EpochAccess::Live(state) => state,
                                service::EpochAccess::Terminal(cause) => {
                                    break 'failed cause.branded();
                                }
                                service::EpochAccess::Unknown => {
                                    break 'failed failure::Error::Closed.into();
                                }
                            };
                            let Some(view) = state.routes.project(lease.raw()) else {
                                break 'failed failure::Error::Closed.into();
                            };
                            view
                        } else {
                            view
                        };
                        let state = view.channel.method_state();
                        let ticket = if matches!(action, Some(DetachAction::CloseAbandonedOpen)) {
                            Err(failure::Error::Closed)
                        } else {
                            state.methods.enqueue(
                                state.phase,
                                expect,
                                &core.coordination,
                                view.index,
                                lease.raw(),
                            )
                        };
                        if expect == method::Kind::CloseOk && ticket.is_ok() {
                            view.channel
                                .control()
                                .begin_close(core.coordination.waiters());
                        }
                        (view.lane, ticket, action, next)
                    };
                    if let Some(next) = next
                        && let Err(cause) =
                            core.send_control(access, route.epoch().raw(), lease.raw(), next)
                    {
                        core.fail(access, route.epoch().raw(), cause);
                    }
                    if action.is_some() || expect == method::Kind::CloseOk {
                        core.admission().wake_channel(lane);
                    }
                    if matches!(action, Some(DetachAction::CloseAbandonedOpen)) {
                        core.close(access, lease);
                    }
                    let ticket = match ticket {
                        Ok(ticket) => ticket,
                        Err(cause) => break 'failed cause.into(),
                    };
                    let Stage::Start { method, wait, .. } =
                        mem::replace(&mut call.stage, Stage::Done)
                    else {
                        unreachable!("start");
                    };
                    call.stage = Stage::Send {
                        route,
                        ticket,
                        method,
                        credit: Wait::new(),
                    };
                    drop(wait);
                    continue 'failed;
                }
                Stage::Send {
                    route,
                    ticket,
                    method,
                    credit,
                } => {
                    let route = *route;
                    let core = route.core();
                    let gate = route.gate;
                    let target = route.epoch().raw();
                    match gate.read(access) {
                        service::EpochAccess::Live(state) if state.connection.input.is_ready() => {}
                        service::EpochAccess::Live(state) => {
                            if state.routes.lease(route.lease().id()) != Some(route.lease().raw()) {
                                break 'failed failure::Runtime::from(failure::Error::Closed);
                            }
                            match credit.input(core.admission(), core.coordination.waiters(), &wake)
                            {
                                Ok(()) => return task::Poll::Pending,
                                Err(error) => break 'failed failure::Runtime::from(error),
                            }
                        }
                        service::EpochAccess::Terminal(cause) => break 'failed cause.branded(),
                        service::EpochAccess::Unknown => {
                            break 'failed failure::Runtime::from(failure::Error::Closed);
                        }
                    }
                    'credit: {
                        let Some(mut output) = core.acquire() else {
                            break 'credit;
                        };
                        let proof = M::Policy::<ID>::encode(method, route, access, &mut output);
                        let frame = match core.encode(output, None) {
                            Ok(frame) => frame,
                            Err(error) => {
                                break 'failed gate.error(access, error.into());
                            }
                        };
                        let error = 'reserve: {
                            let mut storage = mem::MaybeUninit::uninit();
                            let mut slot = match core.reserve(
                                &mut *access,
                                target,
                                frame,
                                Some(route.lease().raw()),
                                &mut storage,
                            ) {
                                Ok(slot) => slot,
                                Err(error) => break 'reserve error,
                            };
                            let result = 'commit: {
                                let (bytes, token) = slot.get_mut().parts();
                                let state = token.borrow_mut(&core.session);
                                if state.connection.lifecycle.status().ready() != Some(target) {
                                    break 'commit Err(failure::Error::Closed);
                                }
                                if let Err(error) = state.connection.try_frame(bytes.as_ref().len())
                                {
                                    break 'commit Err(error);
                                }
                                let Some(mut view) = state.routes.project(route.lease().raw())
                                else {
                                    break 'commit Err(failure::Error::Closed);
                                };
                                let permit =
                                    match view.channel.method_state().reserve(ticket.identity()) {
                                        Ok(Some(permit)) => permit,
                                        Ok(None) => break 'commit Ok(None),
                                        Err(error) => break 'commit Err(error),
                                    };
                                let plan = match M::Policy::<ID>::prepare(
                                    method,
                                    proof,
                                    bytes.as_ref(),
                                    core.budget(),
                                    &mut view.topology,
                                ) {
                                    Ok(plan) => plan,
                                    Err(error) => break 'commit Err(error),
                                };
                                if let Err(error) =
                                    permit.commit(&mut view.topology, core.identities(), plan)
                                {
                                    break 'commit Err(error);
                                }
                                if matches!(M::Response::KIND, method::Kind::CloseOk) {
                                    view.channel.close_sent(core.content.stores());
                                }
                                Ok(Some(view.lane))
                            };
                            match result {
                                Ok(Some(index)) => {
                                    Slot::publish(slot);
                                    let Stage::Send {
                                        ticket,
                                        method,
                                        credit,
                                        ..
                                    } = mem::replace(&mut call.stage, Stage::Done)
                                    else {
                                        unreachable!("send");
                                    };
                                    call.stage = Stage::Wait {
                                        receipt: route.receipt(),
                                        ticket,
                                    };
                                    drop(credit);
                                    core.admission().wake_channel(index);
                                    drop(method);
                                    continue 'failed;
                                }
                                Ok(None) => {
                                    drop(slot);
                                    core.sync();
                                    credit.clear();
                                    let state = match gate.with(access) {
                                        service::EpochAccess::Live(state) => state,
                                        service::EpochAccess::Terminal(cause) => {
                                            break 'failed cause.branded();
                                        }
                                        service::EpochAccess::Unknown => {
                                            break 'failed failure::Runtime::from(
                                                failure::Error::Closed,
                                            );
                                        }
                                    };
                                    let Some(view) = state.routes.project(route.lease().raw())
                                    else {
                                        break 'failed failure::Runtime::from(
                                            failure::Error::Closed,
                                        );
                                    };
                                    match view
                                        .channel
                                        .method_state()
                                        .methods
                                        .register(ticket.identity(), wake)
                                    {
                                        Ok(()) => return task::Poll::Pending,
                                        Err(error) => break 'failed failure::Runtime::from(error),
                                    }
                                }
                                Err(error) => {
                                    drop(slot);
                                    core.sync();
                                    break 'failed gate.error(access, error.into());
                                }
                            }
                        };
                        match error {
                            Write::Rejected(Rejection::Capacity { .. }) => {
                                break 'credit;
                            }
                            Write::Unknown | Write::Inactive => {
                                break 'failed gate.error(access, failure::Error::Closed);
                            }
                            Write::Rejected(cause) => {
                                break 'failed gate.error(access, failure::Error::Egress(cause));
                            }
                        }
                    }
                    let state = match gate.read(access) {
                        service::EpochAccess::Live(state) => state,
                        service::EpochAccess::Terminal(cause) => break 'failed cause.branded(),
                        service::EpochAccess::Unknown => {
                            break 'failed failure::Runtime::from(failure::Error::Closed);
                        }
                    };
                    if let Err(error) = core.admission().wait_credit(credit.credit(), &wake) {
                        break 'failed failure::Runtime::from(error);
                    }
                    if state.routes.lease(route.lease().id()) != Some(route.lease().raw()) {
                        credit.clear();
                        break 'failed failure::Runtime::from(failure::Error::Closed);
                    }
                    return task::Poll::Pending;
                }
                Stage::Wait { receipt, ticket } => {
                    let core = receipt.core();
                    let received = {
                        let state = access.borrow_mut(&core.session);
                        match state.routes.project(receipt.lease().raw()) {
                            Some(view) => match view
                                .channel
                                .method_state()
                                .methods
                                .poll(ticket.identity(), wake)
                            {
                                Ok(None) => return task::Poll::Pending,
                                Err(error) => Err(failure::Runtime::from(error)),
                                Ok(Some(result)) => result
                                    .map(|reply| (view.index, reply))
                                    .map_err(terminal::Outcome::branded),
                            },
                            None => state
                                .connection
                                .lifecycle
                                .status()
                                .terminal(receipt.ready.epoch().raw())
                                .map(terminal::Outcome::retain)
                                .map_or(
                                    Err(failure::Runtime::from(failure::Error::Closed)),
                                    |cause| Err(cause.branded()),
                                ),
                        }
                    };
                    let result = 'reply: {
                        let (index, reply) = match received {
                            Ok(value) => value,
                            Err(error) => break 'reply Err(error),
                        };
                        use crate::protocol::Response;
                        let reply = match reply {
                            Response::Empty(kind) => Response::Empty(kind),
                            Response::FlowOk(active) => Response::FlowOk(active),
                            Response::QueueDeclareOk(value) => Response::QueueDeclareOk(value),
                            Response::QueuePurgeOk(value) => Response::QueuePurgeOk(value),
                            Response::QueueDeleteOk(value) => Response::QueueDeleteOk(value),
                            Response::Get(message) => Response::Get(message),
                            Response::BasicConsumeReplayOk => Response::BasicConsumeReplayOk,
                            Response::BasicConsumeOk(value, raw) => {
                                let ticket = match cancel::Ticket::try_new(
                                    &core.coordination,
                                    index,
                                    receipt.lease().raw(),
                                    lanes::Slot::from(raw),
                                    raw,
                                )
                                .map_err(failure::Error::Cancellation)
                                {
                                    Ok(ticket) => ticket,
                                    Err(error) => {
                                        core.retire(access, receipt.lease(), raw);
                                        break 'reply Err(failure::Runtime::from(error));
                                    }
                                };
                                Response::BasicConsumeOk(value, consumer::Key::from_cancel(ticket))
                            }
                        };
                        let body = match M::Response::project(reply) {
                            Ok(body) => body,
                            Err(error) => break 'reply Err(failure::Runtime::from(error)),
                        };
                        Self::finish(body, *receipt).map_err(failure::Runtime::from)
                    };
                    let receipt = *receipt;
                    ticket.complete();
                    call.stage = Stage::Done;
                    receipt.collect(access);
                    return task::Poll::Ready(result);
                }
                Stage::Done => break 'failed failure::Runtime::from(failure::Error::Polled),
            }
        };
        call.stage.cancel();
        call.stage = Stage::Done;
        task::Poll::Ready(Err(error))
    }
}
