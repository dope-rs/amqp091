use std::num::NonZero;

use dope::core::driver::{self, route::KeyTag};
use dope::manifold::client::{Destination, conn::Closing};
use o3::buffer::write::consume;

use crate::failure::recovery;
use crate::failure::wire::{Capacity, Fault, Reply, Route};
use crate::protocol::method::{self, Kind, basic, channel, confirm, conn, pulls, queue};
use crate::protocol::wire::text::fields;
use crate::service::content::{ops, pending, wait::resource};
use crate::service::logic::session;
use crate::state::channel::Reply::{Cancel, Flow};
use crate::state::channel::consumer::access;
use crate::state::channel::methods::{self, flight};
use crate::state::channel::{Freed, Phase, change};
use crate::state::conn::{Owner, Transport, phase};
use crate::{failure, protocol, service};

mod gates;

pub(in crate::service) fn recv<'d, const ID: u8>(
    logic: &mut service::Logic<'_, '_, '_, '_, 'd, ID>,
    owner: Owner<'d, ID>,
    payload: &[u8],
    (state, closing): (&mut Transport, bool),
    close: &Closing,
    output: &Destination<'_, 'd, service::Frame, KeyTag<ID>>,
    driver: &mut driver::Local<'d>,
) -> Result<(), pending::Error> {
    let epoch = output.id();
    let out = &mut output.queue();
    let budget = logic.port().budget();
    let (bytes, args) = payload
        .split_first_chunk::<{ method::Id::SIZE }>()
        .ok_or_else(|| {
            failure::Error::Protocol(Fault::MethodSize(consume::Error::new(
                NonZero::<usize>::MIN.saturating_add(method::Id::SIZE - 1),
                payload.len(),
            )))
        })?;
    let id = method::Id::from_bytes(*bytes);
    let (lease, expected, last) = match owner {
        Owner::Connection {
            phase: receipt,
            closing: at_close,
            renewing,
        } => {
            if !id.is_conn() {
                return Err(failure::Error::Protocol(Fault::ChannelZero).into());
            }
            let kind = conn::Kind::identify(id.method())?;
            if closing && !matches!(kind, conn::Kind::Close | conn::Kind::CloseOk) {
                return Ok(());
            }
            gates::connection(kind, state.phase, receipt, at_close, renewing)?;
            let event = conn::Event::decode(args, kind, budget)?;
            session::receive(
                logic,
                event,
                epoch,
                state,
                close,
                out,
                driver.region_token(),
            )?;
            return Ok(());
        }
        Owner::Channel {
            lease,
            sent,
            published: last,
        } => (lease, sent, last),
        Owner::Unknown(channel) => {
            let channel = channel.get();
            method::Kind::identify(id, channel)?;
            if closing {
                return Ok(());
            }
            if state.phase != phase::Phase::Ready {
                return Err(failure::Error::Protocol(Fault::ChannelNotReady {
                    channel,
                    phase: gates::connection_phase(state.phase),
                    closing: false,
                })
                .into());
            }
            return Err(failure::Error::Protocol(Fault::ChannelUnknown { channel }).into());
        }
    };
    let channel = lease.id();
    let kind = method::Kind::identify(id, channel);
    if closing {
        kind?;
        return Ok(());
    }
    let region = driver.region_token();
    if state.phase != phase::Phase::Ready {
        kind?;
        return Err(failure::Error::Protocol(Fault::ChannelNotReady {
            channel,
            phase: gates::connection_phase(state.phase),
            closing: false,
        })
        .into());
    }
    let shared = logic.shared(region);
    let Some(mut route) = shared.routes.project(lease) else {
        kind?;
        return Err(failure::Error::Protocol(Fault::ChannelUnknown { channel }).into());
    };
    let protocol = route.channel.protocol();
    let phase = protocol.phase;
    let idle = protocol.inbound_idle;
    let closing = phase == Phase::Closing;
    let is_close = matches!(&kind, Ok(Kind::Close | Kind::CloseOk));
    if closing
        && !is_close
        && !matches!(&kind, Ok(kind) if expected.is_some_and(|(_, sent)| kind.is_reply(sent)))
    {
        return Ok(());
    }
    if !idle && !(closing && is_close) {
        kind?;
        return Err(failure::Error::Protocol(Fault::ContentInterrupted).into());
    }
    let kind = kind?;
    let gate = gates::Gate {
        kind,
        phase,
        pending: expected,
        methods: route.channel.method_state().methods,
        channel,
    };
    let open = phase == Phase::Open;
    let active = open || closing;
    let input = fields::Args::new(args);
    let store = &logic.port().content;
    let stores = store.stores();
    let blocked = |route| {
        let limits = &logic.config.capacity.channel;
        let cause = match route {
            Route::Delivery if limits.deliveries == 0 => Capacity::Delivery,
            Route::Returned if limits.returns == 0 => Capacity::Return,
            Route::Delivery | Route::Returned => {
                return pending::Error::from(resource::Slot::Route);
            }
        };
        failure::Error::Capacity(cause).into()
    };
    let done = match kind {
        Kind::Open => {
            gate.reply(phase == Phase::Opening)?;
            let ok = input.decode(channel::OpenOk::read)?;
            let freed = route
                .channel
                .change(&mut route.topology, stores, change::Event::Reopened);
            store.wake_route(epoch, freed)?;
            protocol::Response::from(ok)
        }
        Kind::Flow => {
            gate.require(open)?;
            let flow = input.decode(channel::Flow::read)?;
            if let Some(reply) = route.channel.publish().reply(Flow(flow.active))? {
                logic.port().reply(region, epoch, lease, reply)?;
            }
            if flow.active {
                logic.port().coordination.waiters().wake_flow();
            }
            return Ok(());
        }
        Kind::FlowOk => {
            gate.reply(active)?;
            protocol::Response::FlowOk(input.decode(channel::Flow::read)?.active)
        }
        Kind::Close => {
            gate.require(active || phase == Phase::Opening)?;
            let remote = channel::Close::retain(args, budget)?;
            let err = failure::Error::Server {
                reply_code: remote.reply_code,
                reply_text: remote.reply_text.into(),
                class_id: remote.class_id,
                method_id: remote.method_id,
            };
            let replay = route.channel.has_replay(&route.topology);
            let owner = ops::FailureOwner::reply(
                epoch,
                session::send(logic.port(), out, region, channel, &channel::CloseOk),
            );
            if replay {
                owner.fail(logic, close, recovery::Fault::channel(err), region);
            } else {
                owner.fail(logic, close, recovery::Fault::terminal(err), region);
            }
            return Ok(());
        }
        Kind::CloseOk => {
            gate.reply(closing)?;
            input.empty()?;
            let done = route.channel.method_turn(stores).complete(
                &mut route.topology,
                protocol::Response::from(channel::CloseOk),
            );
            let replay = matches!(&done, Ok((methods::Next::Replay { .. }, _)));
            let freed = if replay {
                route.channel.control().phase = Phase::Closed;
                Freed::Available
            } else {
                route
                    .channel
                    .change(&mut route.topology, stores, change::Event::ChannelClosed)
            };
            store.wake_route(epoch, freed)?;
            let (done, _) = done?;
            ops::apply_next(logic.port(), lease, done, epoch, region)?;
            if !replay {
                let routes = &mut logic.shared(region).routes;
                routes
                    .project(lease)
                    .ok_or_else(|| failure::Error::Protocol(Fault::ChannelUnknown { channel }))?
                    .topology
                    .clear();
                routes.collect(lease);
            }
            return Ok(());
        }
        Kind::ExchangeDeclare
        | Kind::ExchangeDelete
        | Kind::ExchangeBind
        | Kind::ExchangeUnbind
        | Kind::QueueBind
        | Kind::QueueUnbind
        | Kind::Qos
        | Kind::Recover
        | Kind::TxSelect
        | Kind::TxCommit
        | Kind::TxRollback => {
            gate.reply(active)?;
            input.empty()?;
            protocol::Response::Empty(kind)
        }
        Kind::QueueDeclare => {
            gate.reply(active)?;
            let view = queue::View::read(args)?;
            let name = view.try_queue()?;
            match route
                .channel
                .method_turn(stores)
                .retain_queue(&mut route.topology, name)
            {
                Ok(queue) => protocol::Response::from(view.retain(queue)),
                Err(flight::Fault::Mismatch(expected)) => {
                    let error = failure::Error::QueueName {
                        expected,
                        actual: view.try_name(budget)?,
                    };
                    session::start_close(logic, close, epoch, error, Reply::Channel, out, region);
                    return Ok(());
                }
                Err(flight::Fault::Protocol(error)) => {
                    return Err(failure::Error::Protocol(error).into());
                }
                Err(flight::Fault::Retain(error)) => {
                    return Err(failure::Error::Retain(error).into());
                }
            }
        }
        Kind::QueuePurge => {
            gate.reply(active)?;
            protocol::Response::from(input.decode(queue::PurgeOk::read)?)
        }
        Kind::QueueDelete => {
            gate.reply(active)?;
            protocol::Response::from(input.decode(queue::DeleteOk::read)?)
        }
        Kind::Consume => {
            gate.reply(active)?;
            let view = basic::View::read(args)?;
            let index = route.lane;
            let next = match route.channel.method_turn(stores).consume(view.tag()) {
                Ok(next) => next,
                Err(access::Fault::Mismatch(mismatch)) => {
                    let error = mismatch.error(view.try_retain(budget)?);
                    session::start_close(logic, close, epoch, error, Reply::Channel, out, region);
                    return Ok(());
                }
                Err(access::Fault::Protocol(error)) => {
                    return Err(failure::Error::Protocol(error).into());
                }
                Err(access::Fault::Retain(error)) => {
                    return Err(failure::Error::Retain(error).into());
                }
            };
            ops::apply_next(logic.port(), lease, next, epoch, region)?;
            logic.port().admission().wake_channel(index);
            logic.port().coordination.waiters().wake_flow();
            return Ok(());
        }
        Kind::CancelOk => {
            gate.reply(active)?;
            let ok = basic::CancelOk::read(args, budget)?;
            let index = route.lane;
            match route.channel.method_turn(stores).cancel(ok) {
                Ok(next) => {
                    ops::apply_next(logic.port(), lease, next, epoch, region)?;
                    logic.port().admission().wake_channel(index);
                }
                Err(error) => {
                    session::start_close(logic, close, epoch, error, Reply::Channel, out, region)
                }
            }
            return Ok(());
        }
        Kind::Cancel => {
            gate.require(open)?;
            let cancel = input.decode(basic::Cancel::read)?;
            let tag = cancel.consumer_tag();
            route.channel.consumers().cancel(tag.value());
            if !cancel.no_wait {
                let ok = basic::CancelOk { consumer_tag: tag };
                let frame = logic.port().frames.reply(channel, ok)?;
                if let Some(reply) = route.channel.publish().reply(Cancel(frame))? {
                    logic.port().reply(region, epoch, lease, reply)?;
                }
            }
            return Ok(());
        }
        Kind::Ack => {
            gate.require(open)?;
            let ack = input.decode(basic::Ack::read)?;
            route.channel.confirm().complete(
                last,
                ack.delivery_tag,
                ack.multiple,
                protocol::Confirmation::Ack,
            )?;
            return Ok(());
        }
        Kind::Nack => {
            gate.require(open)?;
            let nack = input.decode(basic::Nack::read)?;
            route.channel.confirm().complete(
                last,
                nack.delivery_tag,
                nack.multiple,
                protocol::Confirmation::Nack {
                    requeue: nack.requeue,
                },
            )?;
            return Ok(());
        }
        Kind::Deliver => {
            gate.require(open)?;
            let (delivery, again) = basic::Deliver::read(args)?;
            let mut content = route.channel.content(stores);
            let route = content.delivery(delivery.consumer_tag()).map_err(blocked)?;
            let entry = store.pool().deliver(delivery, again, route)?;
            return content.begin(entry).map_err(Into::into);
        }
        Kind::Return => {
            gate.require(open)?;
            let returned = basic::Return::read(args)?;
            let mut content = route.channel.content(stores);
            let route = content.reserve().map_err(blocked)?;
            let entry = store.pool().accept(returned, route)?;
            return content.begin(entry).map_err(Into::into);
        }
        Kind::Get => {
            gate.reply(open)?;
            let (message, again, count) = basic::Deliver::get(args)?;
            let entry = store.pool().get(message, again, count)?;
            return route
                .channel
                .content(stores)
                .begin(entry)
                .map_err(Into::into);
        }
        Kind::GetEmpty => {
            gate.reply(open)?;
            input.decode(pulls::Reply::empty)?;
            protocol::Response::Get(None)
        }
        Kind::Confirm => {
            gate.reply(active)?;
            input.empty()?;
            route.channel.confirm().enable();
            protocol::Response::from(confirm::SelectOk)
        }
    };
    let index = route.lane;
    let (next, deletion) = route
        .channel
        .method_turn(stores)
        .complete(&mut route.topology, done)?;
    if let Some(deletion) = deletion {
        shared.routes.deleted(&deletion);
    } else if kind == Kind::TxCommit
        && let Some(reply) = route.channel.control().reply.take()
    {
        logic.port().reply(region, epoch, lease, reply)?;
    }
    ops::apply_next(logic.port(), lease, next, epoch, region)?;
    logic.port().admission().wake_channel(index);
    Ok(())
}
