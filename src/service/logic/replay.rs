use std::{mem::MaybeUninit, num};

use dope::core::driver::schedule::app;
use dope::manifold::client::port::{Slot, error::Write};
use dope::net::link::egress::Rejection;
use o3::base::cell::region;
use o3::mem::slot;

use crate::RouteId;
use crate::failure::{self, wire};
use crate::protocol::replays::Step;
use crate::protocol::topology::records::queue;
use crate::service::{self, port};
use crate::state::channel::consumer;
use crate::state::conn::recovery::{Node, Status};
use crate::state::{channels, shared};

pub(super) fn run<'d, const ID: u8>(
    endpoint: &mut service::Logic<'_, '_, '_, '_, 'd, ID>,
    work: app::Work<'_, 'd>,
    region: &mut region::Token<region::Identity<'d>>,
) {
    let Some(target) = endpoint.shared(region).recovery.runnable() else {
        return;
    };
    let Some(_turn) = work.permit() else {
        work.defer();
        return;
    };
    let port = endpoint.port();
    if let Err(error) = emit(port, target, region) {
        port.sync();
        port.fail(region, target, error);
    }
}

fn missing<const ID: u8>(stage: wire::Replay, lease: channels::Lease<'_, ID>) -> failure::Error {
    failure::Error::Protocol(wire::Fault::ReplayRoute {
        stage,
        channel: lease.id(),
        identity: num::NonZero::from(lease),
    })
}

fn encode<'b, 'd, const ID: u8>(
    port: &port::Domain<'_, '_, 'b, 'd, ID>,
    ready: bool,
    lease: channels::Lease<'d, ID>,
    step: &Step<'_, 'b, 'd, consumer::Key, ID>,
) -> Result<Option<service::Frame>, failure::Error> {
    if !ready {
        return Ok(None);
    }
    let Some(mut output) = port.acquire() else {
        return Ok(None);
    };
    step.write(&mut output, lease.id());
    port.encode(output, None).map(Some)
}

fn preference<const ID: u8>(current: &queue::Current<'_, ID>) -> u8 {
    match current {
        queue::Current::None => 0,
        queue::Current::Named { .. } => 1,
        queue::Current::Tracked(_) => 2,
    }
}

fn emit<'d, const ID: u8>(
    port: &port::Domain<'_, '_, '_, 'd, ID>,
    target: RouteId<'d, ID>,
    region: &mut region::Token<region::Identity<'d>>,
) -> Result<(), failure::Error> {
    let (frame, lease, next, intent) = {
        let shared::Session {
            connection: conn,
            recovery,
            routes,
        } = region.borrow_mut(&port.session);
        let ready = conn.input.is_ready();
        let node = match &mut recovery.status {
            Status::Runnable { node, .. } => node,
            Status::Idle | Status::Waiting { .. } => return Ok(()),
        };
        'plan: loop {
            match *node {
                Node::Open { after, root } => {
                    let Some((cursor, lease)) = routes.next_tracked(after) else {
                        *node = match root {
                            Some(root) => Node::Exchange { index: 0, root },
                            None => Node::Done,
                        };
                        continue;
                    };
                    conn.try_channel(lease.id())?;
                    let rank = {
                        let view = routes
                            .project(lease)
                            .ok_or_else(|| missing(wire::Replay::Current, lease))?;
                        preference(view.topology.graph().selection())
                    };
                    let root = match (root, rank) {
                        (None, _) | (_, 2) => lease,
                        (Some(root), 0) => root,
                        (Some(root), _) => {
                            let view = routes
                                .project(root)
                                .ok_or_else(|| missing(wire::Replay::Current, root))?;
                            let current = preference(view.topology.graph().selection());
                            if current == 0 { lease } else { root }
                        }
                    };
                    let step = Step::Open;
                    let intent = step.intent();
                    let Some(frame) = encode(port, ready, lease, &step)? else {
                        return Ok(());
                    };
                    break 'plan (
                        frame,
                        lease,
                        Node::Open {
                            after: Some(cursor),
                            root: Some(root),
                        },
                        intent,
                    );
                }
                Node::Select { after, lease, root } => {
                    let head = {
                        let view = routes
                            .project(lease)
                            .ok_or_else(|| missing(wire::Replay::Select, lease))?;
                        view.topology.graph().head()
                    };
                    let Some(mode) = head.0 else {
                        *node = Node::Qos { after, lease, root };
                        continue;
                    };
                    let step = Step::Select(mode);
                    let intent = step.intent();
                    let Some(frame) = encode(port, ready, lease, &step)? else {
                        return Ok(());
                    };
                    break 'plan (frame, lease, Node::Qos { after, lease, root }, intent);
                }
                Node::Qos { after, lease, root } => {
                    let qos = {
                        let view = routes
                            .project(lease)
                            .ok_or_else(|| missing(wire::Replay::Qos, lease))?;
                        view.topology.graph().head().1
                    };
                    let next = Node::QueueCurrent { after, lease, root };
                    let Some(qos) = qos else {
                        *node = next;
                        continue;
                    };
                    let step = Step::Qos(qos);
                    let intent = step.intent();
                    let Some(frame) = encode(port, ready, lease, &step)? else {
                        return Ok(());
                    };
                    break 'plan (frame, lease, next, intent);
                }
                Node::Exchange { index, root } => {
                    let view = routes
                        .project(root)
                        .ok_or_else(|| missing(wire::Replay::Exchange, root))?;
                    let graph = view.topology.graph();
                    if let Some((next, record)) = graph.exchange(index) {
                        let step = Step::Exchange(record);
                        let intent = step.intent();
                        let Some(frame) = encode(port, ready, root, &step)? else {
                            return Ok(());
                        };
                        break 'plan (frame, root, Node::Exchange { index: next, root }, intent);
                    }
                    *node = Node::Queue { after: None, root };
                }
                Node::Queue { after, root } => {
                    let view = routes
                        .project(root)
                        .ok_or_else(|| missing(wire::Replay::Queue, root))?;
                    let graph = view.topology.graph();
                    if let Some((cursor, key, record)) = graph.queue(after) {
                        let step = Step::queue(record.get(), key);
                        let intent = step.intent();
                        let Some(frame) = encode(port, ready, root, &step)? else {
                            return Ok(());
                        };
                        break 'plan (
                            frame,
                            root,
                            Node::Queue {
                                after: Some(cursor),
                                root,
                            },
                            intent,
                        );
                    }
                    *node = Node::QueueBind { index: 0, root };
                }
                Node::QueueBind { index, root } => {
                    let view = routes
                        .project(root)
                        .ok_or_else(|| missing(wire::Replay::QueueBind, root))?;
                    let graph = view.topology.graph();
                    if let Some((next, spec)) = graph.queue_bind(index) {
                        let name = spec.name();
                        let entry = graph.queue_entry(spec.key(), name);
                        let queue = match &entry {
                            Some(entry) => entry.get().server_name().into(),
                            None => name,
                        };
                        let step = Step::queue_bind(spec, queue);
                        let intent = step.intent();
                        let Some(frame) = encode(port, ready, root, &step)? else {
                            return Ok(());
                        };
                        break 'plan (frame, root, Node::QueueBind { index: next, root }, intent);
                    }
                    *node = Node::ExchangeBind { index: 0, root };
                }
                Node::ExchangeBind { index, root } => {
                    let view = routes
                        .project(root)
                        .ok_or_else(|| missing(wire::Replay::ExchangeBind, root))?;
                    let graph = view.topology.graph();
                    if let Some((next, spec)) = graph.binding(index) {
                        let step = Step::ExchangeBind(spec);
                        let intent = step.intent();
                        let Some(frame) = encode(port, ready, root, &step)? else {
                            return Ok(());
                        };
                        break 'plan (
                            frame,
                            root,
                            Node::ExchangeBind { index: next, root },
                            intent,
                        );
                    }
                    *node = Node::Current { after: None, root };
                }
                Node::Current { after, root } => {
                    let Some((cursor, lease)) = routes.next_tracked(after) else {
                        *node = Node::Done;
                        continue;
                    };
                    let reset = if lease == root {
                        let view = routes
                            .project(lease)
                            .ok_or_else(|| missing(wire::Replay::Current, lease))?;
                        let graph = view.topology.graph();
                        matches!(graph.selection(), queue::Current::None) && graph.has_queues()
                    } else {
                        false
                    };
                    if reset {
                        let step = Step::Close;
                        let intent = step.intent();
                        let Some(frame) = encode(port, ready, lease, &step)? else {
                            return Ok(());
                        };
                        break 'plan (
                            frame,
                            lease,
                            Node::Reopen {
                                after: cursor,
                                root,
                            },
                            intent,
                        );
                    }
                    *node = Node::Select {
                        after: cursor,
                        lease,
                        root,
                    };
                }
                Node::Reopen { after, root } => {
                    let step = Step::Open;
                    let intent = step.intent();
                    let Some(frame) = encode(port, ready, root, &step)? else {
                        return Ok(());
                    };
                    break 'plan (
                        frame,
                        root,
                        Node::Select {
                            after,
                            lease: root,
                            root,
                        },
                        intent,
                    );
                }
                Node::QueueCurrent { after, lease, root } => {
                    let next = Node::Consumer {
                        after,
                        lease,
                        item: None,
                        root,
                    };
                    if root == lease {
                        *node = next;
                        continue;
                    }
                    let view = routes
                        .project(lease)
                        .ok_or_else(|| missing(wire::Replay::Current, lease))?;
                    let graph = view.topology.graph();
                    if let Some((key, record)) = graph.current() {
                        let step = Step::current(record.get(), key);
                        let intent = step.intent();
                        let Some(frame) = encode(port, ready, lease, &step)? else {
                            return Ok(());
                        };
                        break 'plan (frame, lease, next, intent);
                    }
                    *node = next;
                }
                Node::Consumer {
                    after,
                    lease,
                    item,
                    root,
                } => {
                    let view = routes
                        .project(lease)
                        .ok_or_else(|| missing(wire::Replay::Consumer, lease))?;
                    if view.channel.method_state().methods.next::<true>().0 {
                        recovery.status = Status::Waiting {
                            target,
                            lease,
                            node: *node,
                        };
                        return Ok(());
                    }
                    let mut item = item;
                    while let Some(replay) = view.channel.consumers().next_replay(item) {
                        let cursor = replay.cursor();
                        let spec = replay.spec();
                        let graph = view.topology.graph();
                        let key = spec.key();
                        let name = spec.name();
                        let entry = graph.queue_entry(key, name);
                        let queue = match &entry {
                            Some(entry) => entry.get().server_name().into(),
                            None => match key {
                                None => name,
                                Some(key) => {
                                    view.channel.consumers().forget_key(key);
                                    item = Some(cursor);
                                    continue;
                                }
                            },
                        };
                        let step = Step::consume(spec, queue, replay.token());
                        let intent = step.intent();
                        let Some(frame) = encode(port, ready, lease, &step)? else {
                            return Ok(());
                        };
                        break 'plan (
                            frame,
                            lease,
                            Node::Consumer {
                                after,
                                lease,
                                item: Some(cursor),
                                root,
                            },
                            intent,
                        );
                    }
                    *node = Node::Current {
                        after: Some(after),
                        root,
                    };
                }
                Node::Done => {
                    recovery.status = Status::Idle;
                    conn.lifecycle.mark_ready(target)?;
                    port.coordination.waiters().wake_state();
                    return Ok(());
                }
            }
        }
    };
    let mut storage = MaybeUninit::uninit();
    let hold = match Slot::try_new(
        &port.transport,
        region,
        target,
        frame,
        Some(lease),
        slot::Vacant::new(&mut storage),
    ) {
        Ok(hold) => hold,
        Err(rejected) => {
            let (frame, cause) = rejected.into_parts();
            drop(frame);
            return match cause {
                Write::Unknown | Write::Inactive | Write::Rejected(Rejection::Capacity { .. }) => {
                    port.sync();
                    Ok(())
                }
                Write::Rejected(cause) => Err(failure::Error::Egress(cause)),
            };
        }
    };
    let mut slot = match hold {
        Ok(permit) => permit,
        Err(frame) => {
            drop(frame);
            port.sync();
            return Ok(());
        }
    };
    let (frame, token) = slot.get_mut().parts();
    let shared = token.borrow_mut(&port.session);
    shared.connection.try_frame(frame.as_ref().len())?;
    let mut route = shared.routes.try_project(lease)?;
    route
        .channel
        .method_state()
        .replay(intent, &mut route.topology, port.identities())?;
    shared.recovery.status = Status::Waiting {
        target,
        lease,
        node: next,
    };
    Slot::publish(slot);
    Ok(())
}
