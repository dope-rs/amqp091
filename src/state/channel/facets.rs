use std::num;

use consumer::delivery;
use dope::core::driver::schedule::ready::wake::{self, table};
use o3::buffer::resident::Budget;
use o3::buffer::{View, hold};
use o3::mem;
use publish::{confirms, streams};

use crate::failure::{self, terminal, wire};
use crate::protocol::method::pulls;
use crate::protocol::topology::need;
use crate::protocol::wire::content::Draft;
use crate::protocol::wire::text::{resident, short};
use crate::protocol::{self, method, replays, topology};
use crate::service::content::pending::sealed;
use crate::service::content::{self, pending};
use crate::state::channel::methods::{self, flight, send};
use crate::state::channel::{self, consumer, publish, returns};
use crate::state::work;

pub(crate) struct Method<'a, 'c, 'b, 'd, const ID: u8> {
    pub(crate) phase: &'a mut channel::Phase,
    pub(crate) methods: &'a mut methods::Methods<'c, 'b, 'd, ID>,
    pub(crate) consumers: &'a mut consumer::Set<'b, 'd, ID>,
    pub(crate) publishing: &'a mut streams::Flight,
}

#[must_use = "the reserved method must be committed with its frame"]
pub(crate) struct Permit<'a, 'c, 'b, 'd, const ID: u8> {
    method: methods::Permit<'a, 'c, 'b, 'd, ID>,
    consumers: &'a mut consumer::Set<'b, 'd, ID>,
}

pub(crate) struct Publish<'a, 'c, 'b, 'd, const ID: u8> {
    pub(crate) control: &'a mut channel::Control,
    pub(crate) methods: &'a mut methods::Methods<'c, 'b, 'd, ID>,
    pub(crate) confirm: &'a mut confirms::Ledger<'c, 'b, 'd>,
    pub(crate) publishing: &'a mut streams::Flight,
}

pub(crate) struct Confirm<'a, 'c, 'b, 'd> {
    pub(crate) control: &'a mut channel::Control,
    pub(crate) confirm: &'a mut confirms::Ledger<'c, 'b, 'd>,
}

pub(crate) struct Content<'a, 'r, 'c, 'b, 'd, const ID: u8> {
    pub(super) phase: channel::Phase,
    pub(super) inbound: &'a mut mem::raw::Storage<pending::Pending<'r, 'c, 'b, 'd>>,
    pub(super) returns: &'a mut returns::Queue<'c>,
    pub(super) consumers: &'a mut consumer::Set<'b, 'd, ID>,
    pub(super) stores: channel::Stores<'r, 'c, 'b, 'd>,
    pub(super) maximum: usize,
}

pub(crate) struct Protocol {
    pub(crate) phase: channel::Phase,
    pub(crate) inbound_idle: bool,
}

impl<'c, 'b, 'd, const ID: u8> Method<'_, 'c, 'b, 'd, ID> {
    pub(crate) fn retire<'r>(
        &mut self,
        key: consumer::Key,
        stores: channel::Stores<'r, 'c, 'b, 'd>,
    ) -> Option<channel::Freed> {
        self.consumers
            .registry
            .retire(key, stores.deliveries, &self.methods.flight)
    }

    pub(crate) fn detach<'r>(
        &mut self,
        key: consumer::Key,
        stores: channel::Stores<'r, 'c, 'b, 'd>,
    ) -> channel::Freed {
        self.consumers.detach(key, stores.deliveries)
    }
}

impl<'r, 'c, 'b, 'd, const ID: u8> Content<'_, 'r, 'c, 'b, 'd, ID> {
    pub(crate) fn delivery(
        &mut self,
        tag: &str,
    ) -> Result<delivery::Route<'r, 'c, 'b, 'd>, wire::Route> {
        self.consumers
            .registry
            .reserve(tag, self.stores.deliveries)
            .ok_or(wire::Route::Delivery)
    }

    pub(crate) fn reserve(&self) -> Result<returns::Vacant<'r, 'c, 'b, 'd>, wire::Route> {
        self.stores.returns.vacant().ok_or(wire::Route::Returned)
    }

    pub(crate) fn begin(
        &mut self,
        entry: pending::Pending<'r, 'c, 'b, 'd>,
    ) -> Result<(), failure::Error> {
        match self.phase {
            channel::Phase::Closed => {
                return Err(failure::Error::Protocol(wire::Fault::ContentMethodClosed));
            }
            channel::Phase::Opening => {
                return Err(failure::Error::Protocol(wire::Fault::ContentMethodOpening));
            }
            channel::Phase::Open => {}
            channel::Phase::Closing => {
                return Err(failure::Error::Protocol(wire::Fault::ContentMethodClosing));
            }
        }
        if let Some(current) = self.inbound.get() {
            let bound = current.is_bound();
            return Err(failure::Error::Protocol(
                wire::Fault::ContentMethodPending {
                    properties: bound,
                    body: bound,
                },
            ));
        }
        *self.inbound = mem::raw::Storage::filled(entry, ());
        Ok(())
    }

    pub(crate) fn receive<S: hold::raw::Retain<'d>, const HEADER: bool>(
        &mut self,
        source: View<'_, S>,
        budget: &Budget<'d, S::Payer>,
        policy: hold::Policy,
        store: &content::Store<'r, 'c, 'b, 'd, ID>,
    ) -> Result<Option<pulls::Message<'c, 'b, 'd>>, pending::Error> {
        if self.phase == channel::Phase::Closing {
            return Ok(None);
        }
        let entry = if HEADER {
            let budget = budget.any();
            let draft = Draft::parse(source.as_slice(), &budget)?;
            let entry = self
                .inbound
                .occupied()
                .ok_or_else(|| failure::Error::Protocol(wire::Fault::ContentHeaderIdle))?;
            pending::Pending::bind(entry, draft, self.maximum, store)?
        } else {
            let mut entry = self
                .inbound
                .occupied()
                .ok_or_else(|| failure::Error::Protocol(wire::Fault::ContentBodyIdle))?;
            entry.get_mut().body(source, budget, policy, store)?;
            entry
        };
        Ok(sealed::publish(
            entry,
            store,
            self.consumers,
            self.returns,
            self.stores.returns,
        ))
    }

    pub(crate) fn next_return<'wait>(
        &mut self,
        wait: &mut Option<table::Registration<'wait, 'd>>,
        wake: wake::Address<'d>,
    ) -> Result<returns::Next<'c, 'b, 'd>, table::Error>
    where
        'r: 'wait,
    {
        self.returns
            .next(self.phase, wait, wake, self.stores.returns)
    }
}

impl<'c, 'b, 'a, 'd, const ID: u8> Method<'a, 'c, 'b, 'd, ID> {
    pub(crate) fn reserve<Text>(
        self,
        key: methods::MethodKey,
    ) -> Result<Option<Permit<'a, 'c, 'b, 'd, ID>>, failure::Error<Text>> {
        let active = self.publishing.is_active();
        Ok(self.methods.reserve(key, active)?.map(|method| Permit {
            method,
            consumers: self.consumers,
        }))
    }

    pub(crate) fn preview(
        &mut self,
        channel: u16,
        next: &send::Next,
    ) -> Result<Option<send::Command<'_>>, wire::Fault> {
        let pending = self.methods.claim(channel, next)?;
        Ok(match pending.outbound() {
            methods::Outbound::Consumer(key) => self.consumers.tag(*key).map(send::Command::Cancel),
            methods::Outbound::Orphan(tag) => Some(send::Command::Cancel(short::Short::from(tag))),
            methods::Outbound::Close => Some(send::Command::Close),
            methods::Outbound::None => None,
        })
    }

    pub(crate) fn replay(
        &mut self,
        intent: replays::Action<'d, consumer::Key, ID>,
        topo: &mut topology::State<'_, 'c, 'b, 'd, ID>,
        ids: &'b resident::Pool,
    ) -> Result<(), failure::Error> {
        let expect = match &intent {
            replays::Action::Plain(kind) => *kind,
            replays::Action::Queue(_) => method::Kind::QueueDeclare,
            replays::Action::Consumer(_) => method::Kind::Consume,
        };
        let next = match (*self.phase, expect) {
            (channel::Phase::Closed, method::Kind::Open) => Some(channel::Phase::Opening),
            (channel::Phase::Open, method::Kind::CloseOk) => Some(channel::Phase::Closing),
            (channel::Phase::Open, _) => None,
            (phase, _) => {
                let phase = match phase {
                    channel::Phase::Closed => wire::ChanPhase::Closed,
                    channel::Phase::Opening => wire::ChanPhase::Opening,
                    channel::Phase::Open => wire::ChanPhase::Open,
                    channel::Phase::Closing => wire::ChanPhase::Closing,
                };
                return Err(failure::Error::Protocol(wire::Fault::ReplayPhase {
                    method: expect,
                    phase,
                }));
            }
        };
        match intent {
            replays::Action::Queue(token) => {
                let record = topo
                    .redeclare(token.key())
                    .map_err(failure::Error::Protocol)?;
                let permit = self.methods.replay(expect)?;
                let ready = if token.is_server() {
                    flight::Prepared::Refresh(topo.refresh(record, ids)?)
                } else {
                    drop(record);
                    flight::Prepared::Work(topology::Work::QueueRedeclare {
                        key: token.key(),
                        update_current: false,
                    })
                };
                permit.commit(ready);
                topo.track();
            }
            replays::Action::Plain(_) => {
                self.methods.replay(expect)?.commit(flight::Prepared::None);
            }
            replays::Action::Consumer(token) => {
                let permit = self.methods.replay(expect)?;
                let key = self.consumers.registry.begin_replay(token)?;
                permit.commit(flight::Prepared::ConsumerReplay(key));
                topo.track();
            }
        }
        if let Some(next) = next {
            *self.phase = next;
        }
        Ok(())
    }
}

impl<'c, 'b, 'd, const ID: u8> Permit<'_, 'c, 'b, 'd, ID> {
    pub(crate) fn commit(
        self,
        topo: &mut topology::State<'_, 'c, 'b, 'd, ID>,
        ids: &'b resident::Pool,
        admit: work::Admit<'c, 'b, 'd, ID>,
    ) -> Result<(), failure::Error> {
        match admit {
            work::Admit::Consumer(spec) => {
                let identity = if spec.tag().is_empty() {
                    Some(ids.try_writer().ok_or_else(|| {
                        failure::Error::Capacity(wire::Capacity::TopologyIdentity)
                    })?)
                } else {
                    None
                };
                let key = self.consumers.registry.insert(spec)?;
                self.method
                    .commit(flight::Prepared::ConsumerNew { key, identity });
                topo.track();
                Ok(())
            }
            work::Admit::Direct(identity) => self.commit_work(topo, ids, identity, None),
            work::Admit::Topology { identity, work } => {
                self.commit_work(topo, ids, identity, Some(work))
            }
        }
    }

    fn commit_work(
        self,
        topo: &mut topology::State<'_, 'c, 'b, 'd, ID>,
        ids: &'b resident::Pool,
        identity: need::IdentityPlan,
        work: Option<topology::Work<'c, 'b, 'd, ID>>,
    ) -> Result<(), failure::Error> {
        let track = work.is_some();
        let writer = match identity {
            need::IdentityPlan::None => Ok(None),
            need::IdentityPlan::Fresh => ids
                .try_writer()
                .map(Some)
                .ok_or_else(|| failure::Error::Capacity(wire::Capacity::TopologyIdentity)),
        };
        let writer = match writer {
            Ok(writer) => writer,
            Err(error) => {
                if let Some(work) = work {
                    work.undo(topo);
                }
                return Err(error);
            }
        };
        let ready = match writer {
            Some(writer) => flight::Prepared::Identity { writer, work },
            None => work.map_or(flight::Prepared::None, flight::Prepared::Work),
        };
        self.method.commit(ready);
        if track {
            topo.track();
        }
        Ok(())
    }
}

impl<const ID: u8> Publish<'_, '_, '_, '_, ID> {
    pub(crate) fn reply(
        self,
        reply: channel::Reply,
    ) -> Result<Option<channel::Reply>, failure::Error> {
        if self.control.reply.is_some() {
            return Err(failure::Error::Capacity(wire::Capacity::Method));
        }
        if let channel::Reply::Flow(active) = &reply {
            self.control.flow_active = *active;
        }
        if self.publishing.is_active()
            || matches!(
                self.methods.head(),
                methods::Head::Sent(method::Kind::TxCommit)
            )
        {
            self.control.reply = Some(reply);
            Ok(None)
        } else {
            Ok(Some(reply))
        }
    }

    pub(crate) fn published(&self) -> u64 {
        self.confirm.published()
            - u64::from(self.control.has_confirms() && self.publishing.is_active())
    }

    pub(crate) fn is_waiting(&self) -> bool {
        matches!(
            self.methods.head(),
            methods::Head::Waiting
                | methods::Head::Sent(
                    method::Kind::Confirm
                        | method::Kind::TxSelect
                        | method::Kind::TxCommit
                        | method::Kind::TxRollback
                )
        )
    }
}

impl<'c, 'b, 'd> Confirm<'_, 'c, 'b, 'd> {
    pub(crate) fn enable(&mut self) {
        self.control.enable();
    }

    pub(crate) fn poll(
        &mut self,
        key: confirms::Key<'d>,
        wake: wake::Address<'d>,
    ) -> Option<Result<Option<protocol::Confirmation>, terminal::Outcome<'c, 'b, 'd>>> {
        self.confirm.poll(key, wake)
    }

    pub(crate) fn complete(
        &mut self,
        limit: u64,
        tag: u64,
        many: bool,
        result: protocol::Confirmation,
    ) -> Result<(), failure::Error> {
        if !self.control.has_confirms() {
            return Err(failure::Error::Protocol(wire::Fault::ConfirmAckDisabled {
                tag,
                multiple: many,
            }));
        }
        self.confirm.complete(limit, tag, many, result)
    }

    pub(crate) fn reap(&mut self, id: num::NonZero<u64>) -> confirms::Reap {
        self.confirm.reap(id)
    }
}

const _: () = {
    use std::mem;

    assert!(mem::size_of::<Method<'_, '_, '_, '_, 0>>() == 4 * mem::size_of::<usize>());
    assert!(mem::size_of::<Permit<'_, '_, '_, '_, 0>>() == 4 * mem::size_of::<usize>());
    assert!(mem::size_of::<Publish<'_, '_, '_, '_, 0>>() == 4 * mem::size_of::<usize>());
    assert!(mem::size_of::<Content<'_, '_, '_, '_, '_, 0>>() == 7 * mem::size_of::<usize>());
    assert!(
        mem::size_of::<Result<delivery::Route<'_, '_, '_, '_>, wire::Route>>()
            == mem::size_of::<Option<delivery::Route<'_, '_, '_, '_>>>()
    );
    assert!(
        mem::size_of::<Result<returns::Vacant<'_, '_, '_, '_>, wire::Route>>()
            == mem::size_of::<Option<returns::Vacant<'_, '_, '_, '_>>>()
    );
};
