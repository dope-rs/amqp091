use std::{cell::Cell, mem::MaybeUninit, task::Poll};

use dope::core::driver::route::KeyTag;
use dope::core::driver::schedule::ready::wake;
use dope::manifold::client::{close, port};
use o3::base::cell::region;
use o3::buffer::resident;
use o3::depot::arena::pool;
use o3::mem::slot;
use port::{Slot, error::Write};

use crate::RouteId;
use crate::adapter::channel;
use crate::failure::{recovery, terminal, wire};
use crate::protocol::wire::Writer;
use crate::protocol::wire::text::resident::Pool;
use crate::service::{self, Frame, content};
use crate::state::channel::{Freed, Phase, Reply, consumer, methods, methods::send};
use crate::state::{channels, shared};
use crate::{config, failure};

mod control;
mod frames;
mod settings;
mod storage;
mod waiters;

pub(in crate::service) use frames::Frames;
pub(in crate::service) use settings::Settings;
pub(in crate::service) use storage::Storage;
pub(crate) use waiters::Waiters;

type Transport<'d, const ID: u8> =
    port::Port<'d, Frame, KeyTag<ID>, Option<channels::Lease<'d, ID>>>;

pub(crate) struct Domain<'r, 'c, 'b, 'd, const ID: u8> {
    pub(crate) transport: Transport<'d, ID>,
    pub(crate) session: region::Value<region::Identity<'d>, shared::Session<'r, 'c, 'b, 'd, ID>>,
    pub(crate) coordination: service::Coord<'d, ID>,
    pub(in crate::service) admissions: crate::permits::Registry<'c, 'd>,
    pub(in crate::service) frames: Frames,
    pub(crate) content: content::Store<'r, 'c, 'b, 'd, ID>,
    pub(in crate::service) storage: Storage<'c, 'b, 'd>,
    pub(in crate::service) settings: Settings<'d>,
}

pub(crate) enum EpochAccess<'c, 'b, 'd, R> {
    Live(R),
    Terminal(terminal::Outcome<'c, 'b, 'd>),
    Unknown,
}

impl<'c, 'b, 'd, const ID: u8> Domain<'_, 'c, 'b, 'd, ID> {
    pub(crate) fn reply(
        &self,
        access: &mut region::Token<region::Identity<'d>>,
        target: RouteId<'d, ID>,
        lease: channels::Lease<'d, ID>,
        reply: Reply,
    ) -> Result<(), failure::Error> {
        use crate::protocol::method::channel::FlowOk;

        let frame = match reply {
            Reply::Flow(active) => self.frames.reply(lease.id(), FlowOk { active })?,
            Reply::Cancel(frame) => frame,
        };
        self.transport
            .try_enqueue(access, target, Frame::new(frame, None), Some(lease))
            .map_err(|rejected| {
                let (_frame, error) = rejected.into_parts();
                match error {
                    Write::Unknown | Write::Inactive => failure::Error::Closed,
                    Write::Rejected(cause) => failure::Error::Egress(cause),
                }
            })
    }

    pub(crate) fn encode(
        &self,
        output: Writer,
        peer: Option<pool::raw::Peer<Cell<bool>>>,
    ) -> Result<Frame, failure::Error> {
        match output.try_finish() {
            Ok(frame) => Ok(Frame::new(frame, peer)),
            Err(error) => {
                self.sync();
                Err(failure::Error::Capacity(wire::Capacity::Outbound(error)))
            }
        }
    }

    pub(crate) fn reserve<'a, 'token, 'out>(
        &'a self,
        token: &'token mut region::Token<region::Identity<'d>>,
        target: RouteId<'d, ID>,
        frame: Frame,
        lease: Option<channels::Lease<'d, ID>>,
        output: &'out mut MaybeUninit<
            Slot<'a, 'token, 'd, Frame, KeyTag<ID>, Option<channels::Lease<'d, ID>>>,
        >,
    ) -> Result<
        slot::Occupied<
            'out,
            Slot<'a, 'token, 'd, Frame, KeyTag<ID>, Option<channels::Lease<'d, ID>>>,
        >,
        Write,
    > {
        let hold = match Slot::try_new(
            &self.transport,
            token,
            target,
            frame,
            lease,
            slot::Vacant::new(output),
        ) {
            Ok(hold) => hold,
            Err(rejected) => {
                let (frame, cause) = rejected.into_parts();
                drop(frame);
                self.sync();
                return Err(cause);
            }
        };
        match hold {
            Ok(slot) => Ok(slot),
            Err(frame) => {
                drop(frame);
                self.sync();
                Err(Write::Inactive)
            }
        }
    }

    pub(crate) fn sync(&self) {
        let free = self.frames.regular.available();
        for _ in self.frames.free.replace(free)..free {
            match self.admissions.wake_credit() {
                wake::Once::Woke => {}
                wake::Once::Empty => break,
            }
        }
    }

    pub(in crate::service) const fn causes(&self) -> &'c terminal::Pool<'b, 'd> {
        self.storage.causes
    }

    pub(crate) fn fail(
        &self,
        access: &mut region::Token<region::Identity<'d>>,
        target: RouteId<'d, ID>,
        error: failure::Error,
    ) {
        let stores = self.content.stores();
        let state = access.borrow_mut(&self.session);
        let Some(retire) = state.fail::<_, true>(
            target,
            recovery::Fault::terminal(error.into()),
            self.storage.causes,
            stores,
        ) else {
            return;
        };
        self.transport
            .close(target, retire.abort(close::Reason::Protocol));
        self.wake_all();
    }

    pub(crate) fn wake_all(&self) {
        self.coordination.waiters().wake_all();
        self.admission().wake_all();
    }

    pub(crate) const fn admission(&self) -> &crate::permits::Registry<'c, 'd> {
        &self.admissions
    }

    pub(crate) fn acquire(&self) -> Option<Writer> {
        let buffer = self.frames.regular.cursor()?;
        self.frames.free.set(self.frames.regular.available());
        Some(Writer::new(buffer))
    }

    pub(crate) fn config(&self) -> &config::Config {
        &self.settings.config
    }

    pub(crate) const fn budget(&self) -> &resident::Budget<'d> {
        &self.storage.budget
    }

    pub(crate) const fn identities(&self) -> &'b Pool {
        self.storage.identities
    }

    pub(crate) fn send_control(
        &self,
        access: &mut region::Token<region::Identity<'d>>,
        target: RouteId<'d, ID>,
        lease: channels::Lease<'d, ID>,
        next: send::Next,
    ) -> Result<Poll<()>, failure::Error> {
        let state = access.borrow_mut(&self.session);
        let ready = state.connection.input.is_ready();
        let Some(view) = state.routes.project(lease) else {
            return Ok(Poll::Ready(()));
        };
        let frame = control::encode(
            &self.frames,
            &mut view.channel.method_state(),
            ready,
            lease.id(),
            &next,
        )?;
        match control::publish(self, access, target, lease, next, frame)? {
            Some(state) => Ok(state),
            None => Ok(Poll::Ready(())),
        }
    }

    pub(crate) fn retire(
        &self,
        access: &mut region::Token<region::Identity<'d>>,
        lease: channel::Lease<'c, 'd, ID>,
        key: consumer::Key,
    ) {
        let stores = self.content.stores();
        let target = access
            .borrow(&self.session)
            .connection
            .lifecycle
            .status()
            .epoch();
        let Some(target) = target else {
            let _ = control::detach(self, access, lease.raw(), key, stores);
            access.borrow_mut(&self.session).routes.collect(lease.raw());
            return;
        };
        let mut freed = Freed::Available;
        let result = 'send: {
            let next;
            let frame;
            {
                let state = access.borrow_mut(&self.session);
                let ready = state.connection.input.is_ready();
                let Some(view) = state.routes.project(lease.raw()) else {
                    break 'send Ok(None);
                };
                if view.channel.protocol().phase != Phase::Open {
                    break 'send Ok(None);
                }
                let mut method = view.channel.method_state();
                let busy = method.publishing.is_active();
                let Some(released) = method.retire(key, stores) else {
                    break 'send Ok(None);
                };
                freed = released;
                let closing = *method.phase == Phase::Closing;
                let Some(selected) = method.methods.retire(key, closing, busy) else {
                    break 'send Ok(None);
                };
                let Some(selected) = selected else {
                    break 'send Ok(Some(Poll::Ready(())));
                };
                next = selected;
                frame = match control::encode(&self.frames, &mut method, ready, lease.id(), &next) {
                    Ok(frame) => frame,
                    Err(error) => break 'send Err(error),
                };
            }
            control::publish(self, access, target, lease.raw(), next, frame)
        };
        match result {
            Ok(None) => {
                freed = freed.merge(control::detach(self, access, lease.raw(), key, stores));
                access.borrow_mut(&self.session).routes.collect(lease.raw());
            }
            Ok(Some(_)) => {}
            Err(error) => {
                self.fail(access, target, error);
                return;
            }
        }
        if let Err(error) = self.content.wake_route(target, freed) {
            self.fail(access, target, error);
        }
    }

    pub(crate) fn cancel<const REPLAY: bool>(
        &self,
        access: &mut region::Token<region::Identity<'d>>,
        channel: u16,
        cancel: consumer::Cancel<'b, 'd>,
    ) {
        let stores = self.content.stores();
        let key = match &cancel {
            consumer::Cancel::Tracked(key) => Some(*key),
            consumer::Cancel::Orphan(_) => None,
        };
        let state = access.borrow(&self.session);
        let target = if REPLAY {
            state.recovery.target()
        } else {
            state.connection.lifecycle.status().ready()
        };
        let selected = match target {
            Some(target) => state.routes.lease(channel).map(|lease| (target, lease)),
            None => None,
        };
        let Some((target, lease)) = selected else {
            if let Some(key) = key
                && let Some(view) = access.borrow_mut(&self.session).routes.with_id(channel)
            {
                let _ = view.channel.method_state().detach(key, stores);
            }
            return;
        };
        let result = 'send: {
            let next;
            let frame;
            {
                let state = access.borrow_mut(&self.session);
                let ready = state.connection.input.is_ready();
                let Some(view) = state.routes.project(lease) else {
                    break 'send Ok(None);
                };
                if view.channel.protocol().phase != Phase::Open {
                    break 'send Ok(None);
                }
                let mut method = view.channel.method_state();
                let busy = method.publishing.is_active();
                let selected = match cancel {
                    consumer::Cancel::Tracked(key) => {
                        let Some(vacant) = method.methods.vacant_user(key) else {
                            break 'send Ok(None);
                        };
                        vacant.abandon(key, busy)
                    }
                    consumer::Cancel::Orphan(tag) => {
                        let Some(vacant) = method.methods.vacant() else {
                            break 'send Ok(None);
                        };
                        if REPLAY {
                            vacant.retry(tag, busy)
                        } else {
                            vacant.orphan(tag, busy)
                        }
                    }
                };
                let Some(selected) = selected else {
                    break 'send Ok(Some(Poll::Ready(())));
                };
                next = selected;
                frame = match control::encode(&self.frames, &mut method, ready, channel, &next) {
                    Ok(frame) => frame,
                    Err(error) => break 'send Err(error),
                };
            }
            control::publish(self, access, target, lease, next, frame)
        };
        let freed = match result {
            Ok(None) => match key {
                Some(key) => control::detach(self, access, lease, key, stores),
                None => Freed::Available,
            },
            Ok(Some(_)) => Freed::Available,
            Err(error) => {
                self.fail(access, target, error);
                return;
            }
        };
        if let Err(error) = self.content.wake_route(target, freed) {
            self.fail(access, target, error);
        }
    }

    pub(crate) fn close(
        &self,
        access: &mut region::Token<region::Identity<'d>>,
        lease: channel::Lease<'c, 'd, ID>,
    ) {
        let stores = self.content.stores();
        let target = access
            .borrow(&self.session)
            .connection
            .lifecycle
            .status()
            .ready();
        let Some(target) = target else {
            let _ = access
                .borrow_mut(&self.session)
                .routes
                .abandon(lease.raw(), stores);
            return;
        };
        let result = 'send: {
            let next;
            let frame;
            {
                let state = access.borrow_mut(&self.session);
                let ready = state.connection.input.is_ready();
                let Some(view) = state.routes.project(lease.raw()) else {
                    break 'send Ok(None);
                };
                let mut method = view.channel.method_state();
                if *method.phase != Phase::Open
                    || !matches!(method.methods.head(), methods::Head::Empty)
                {
                    break 'send Ok(None);
                }
                let Some(vacant) = method.methods.vacant() else {
                    break 'send Ok(None);
                };
                next = vacant.close();
                if method.publishing.is_active() {
                    view.channel
                        .control()
                        .begin_close(self.coordination.waiters());
                    break 'send Ok(Some(Poll::Ready(())));
                }
                let encoded = control::encode(&self.frames, &mut method, ready, lease.id(), &next);
                view.channel
                    .control()
                    .begin_close(self.coordination.waiters());
                frame = match encoded {
                    Ok(frame) => frame,
                    Err(error) => break 'send Err(error),
                };
            }
            control::publish(self, access, target, lease.raw(), next, frame)
        };
        let freed = match result {
            Ok(None) => access
                .borrow_mut(&self.session)
                .routes
                .abandon(lease.raw(), stores),
            Ok(Some(_)) => Freed::Available,
            Err(error) => {
                self.fail(access, target, error);
                return;
            }
        };
        if let Err(error) = self.content.wake_route(target, freed) {
            self.fail(access, target, error);
        }
    }
}
