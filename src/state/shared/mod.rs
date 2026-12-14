use std::mem;

use crate::protocol::topology::{records::queue, store};
use dope::core::driver::schedule::clock;
use dope::core::driver::{self};
use dope::manifold::client::close::Request as _;
use dope::manifold::client::{close, conn::Closing, conn::open::Exhaustion};
use o3::depot::arena::slab::{self, entries::Interior};

use crate::RouteId;
use crate::failure;
use crate::failure::{recovery, terminal, wire};
use crate::protocol::wire::text::resident;
use crate::state::channel;
use crate::state::conn::core::Core;
use crate::state::conn::recovery::Recovery;
use crate::state::conn::status::{self, Retirement};
use crate::state::{channels, conn};

pub(crate) mod routes;

#[must_use = "connection start can release a route owned by the previous transport"]
pub(crate) enum Start<'d, const ID: u8> {
    Ignored,
    Applied,
    Route { epoch: RouteId<'d, ID> },
}

pub(crate) struct Session<'r, 'c, 'b, 'd, const ID: u8> {
    pub connection: Core<'c, 'b, 'd, ID>,
    pub recovery: Recovery<'c, 'd, ID>,
    pub routes: routes::Routes<'r, 'c, 'b, 'd, ID>,
}

impl<'c, 'b, 'd, const ID: u8> Session<'_, 'c, 'b, 'd, ID> {
    pub(crate) fn try_new(
        plan: channels::Plan,
        queues: &'c slab::Store<queue::Declare<'b, 'd>, queue::Tag, { u32::MAX }, 1, Interior>,
        driver: driver::Reference<'d>,
        permits: &crate::permits::Registry<'c, 'd>,
        leaves: store::Leaves<'c>,
    ) -> Result<Self, channels::Error> {
        Ok(Self {
            connection: Core::new(),
            recovery: Recovery::new(),
            routes: routes::Routes::try_new(plan, queues, driver, permits, leaves)?,
        })
    }
}

impl<'r, 'c, 'b, 'd, const ID: u8> Session<'r, 'c, 'b, 'd, ID> {
    pub(crate) fn try_content(
        &mut self,
        target: RouteId<'d, ID>,
        lease: channels::Lease<'d, ID>,
        bytes: usize,
    ) -> Result<routes::View<'_, 'r, 'c, 'b, 'd, ID>, failure::Error> {
        self.connection.try_frame(bytes)?;
        if self.connection.lifecycle.status().ready() != Some(target) {
            return Err(failure::Error::Closed);
        }
        self.routes.project(lease).ok_or(failure::Error::Closed)
    }

    pub(crate) fn begin(
        &mut self,
        target: RouteId<'d, ID>,
        cause: terminal::Reservation<'c, 'b, 'd>,
        until: Option<clock::Deadline<'d>>,
        stores: channel::Stores<'r, 'c, 'b, 'd>,
    ) -> Start<'d, ID> {
        match self.connection.begin(target, cause) {
            conn::Start::Ignored => Start::Ignored,
            conn::Start::Applied => {
                self.connection.lifecycle.bind(until);
                Start::Applied
            }
            conn::Start::Replaced { epoch, cause } => {
                self.connection.lifecycle.bind(until);
                let freed = finish(&mut self.recovery, &mut self.routes, &cause, stores);
                if let terminal::State::Retired(exit) = cause {
                    self.connection.lifecycle.previous = Some(exit);
                }
                match freed {
                    channel::Freed::Available => Start::Applied,
                    channel::Freed::Route => Start::Route { epoch },
                }
            }
        }
    }

    #[must_use = "connection change can release a blocked content route"]
    pub(crate) fn disconnect(
        &mut self,
        target: RouteId<'d, ID>,
        reason: failure::Reason,
        stores: channel::Stores<'r, 'c, 'b, 'd>,
    ) -> conn::Change {
        if self.connection.lifecycle.status().source() != Some(target) {
            return conn::Change::Ignored;
        }
        self.connection.lifecycle.retire(target, reason);
        let Some(cause) = self.connection.lifecycle.status().terminal(target) else {
            return conn::Change::Ignored;
        };
        let _ = finish(&mut self.recovery, &mut self.routes, cause, stores);
        self.connection.unblock();
        conn::Change::Applied
    }

    pub(crate) fn try_fail(
        &mut self,
        target: RouteId<'d, ID>,
        failure: failure::Error<resident::Short<'b, 'd>>,
        stores: channel::Stores<'r, 'c, 'b, 'd>,
    ) -> Result<channel::Freed, failure::Error<resident::Short<'b, 'd>>> {
        let hold = match mem::replace(
            &mut self.connection.lifecycle.status,
            status::Status::AwaitingTransport,
        ) {
            status::Status::Open(current, hold)
            | status::Status::Ready(current, hold)
            | status::Status::Handshaking(current, hold)
                if current == target =>
            {
                hold
            }
            status => {
                self.connection.lifecycle.status = status;
                return Err(failure);
            }
        };
        let cause = hold.commit(self.connection.lifecycle.generation(), failure);
        self.connection.unblock();
        self.recovery.reset();
        let freed = self.routes.disconnected(&cause, stores);
        self.connection.lifecycle.status =
            status::Status::Closing(target, cause, status::CloseKind::Failure);
        Ok(freed)
    }

    pub(crate) fn finish_close(
        &mut self,
        target: RouteId<'d, ID>,
        close: &Closing,
        stores: channel::Stores<'r, 'c, 'b, 'd>,
    ) -> Result<channel::Freed, failure::Error> {
        let (cause, kind) = match mem::replace(
            &mut self.connection.lifecycle.status,
            status::Status::AwaitingTransport,
        ) {
            status::Status::Closing(current, cause, kind) if current == target => (cause, kind),
            status => {
                self.connection.lifecycle.status = status;
                return Err(failure::Error::Protocol(wire::Fault::CloseClosed));
            }
        };
        self.connection.unblock();
        let action = if matches!(cause.error(), failure::Error::Closed) {
            Retirement::Permanent.drain(close::Reason::Local(close::LocalOrigin::ApiRequest))
        } else {
            Retirement::Permanent.abort(close::Reason::Protocol)
        };
        close.request(action);
        let freed = self.routes.disconnected(&cause, stores);
        self.connection.lifecycle.status = status::Status::Closed(
            target,
            terminal::State::Active(cause),
            kind,
            status::CloseOutcome::Graceful,
        );
        Ok(freed)
    }

    pub(crate) fn reject(&mut self, cause: Option<Exhaustion>) -> conn::Change {
        self.connection.lifecycle.reject_cause(cause)
    }

    pub(crate) fn mark_open(&mut self, token: RouteId<'d, ID>) -> Result<(), failure::Error> {
        self.connection.mark_open(token)?;
        if self.connection.lifecycle.generation() == 1 || self.routes.next_tracked(None).is_none() {
            self.connection.lifecycle.mark_ready(token)?;
        } else {
            self.recovery.start(token);
        }
        Ok(())
    }

    pub(crate) fn fail<P: recovery::Policy, const REPLACE: bool>(
        &mut self,
        source: RouteId<'d, ID>,
        failure: recovery::Fault<'b, 'd, P>,
        causes: &'c terminal::Pool<'b, 'd>,
        stores: channel::Stores<'r, 'c, 'b, 'd>,
    ) -> Option<Retirement> {
        let life = &mut self.connection.lifecycle;
        if !life.status.can_accept(source, status::Input::Failure) {
            return None;
        }
        let (class, error) = P::classify(failure);
        let previous = mem::replace(&mut life.status, status::Status::AwaitingTransport);
        let (retire, next) = match previous {
            status::Status::Handshaking(_, hold)
            | status::Status::Open(_, hold)
            | status::Status::Ready(_, hold) => {
                let cause = hold.commit(life.generation(), error);
                let _ = finish(&mut self.recovery, &mut self.routes, &cause, stores);
                match class {
                    recovery::Class::Recoverable => (
                        Retirement::Reconnect,
                        status::Status::Reconnecting(source, terminal::State::Active(cause)),
                    ),
                    recovery::Class::Fatal => (
                        Retirement::Permanent,
                        status::Status::Failed(source, terminal::State::Active(cause)),
                    ),
                }
            }
            status::Status::Reconnecting(current, cause) => match class {
                recovery::Class::Recoverable => {
                    let _ = finish(&mut self.recovery, &mut self.routes, &cause, stores);
                    (
                        Retirement::Reconnect,
                        status::Status::Reconnecting(current, cause),
                    )
                }
                recovery::Class::Fatal => {
                    let cause = match if REPLACE { causes.reserve() } else { None } {
                        Some(hold) => {
                            if let terminal::State::Retired(exit) = cause {
                                life.previous = Some(exit);
                            }
                            terminal::State::Active(hold.commit(life.generation(), error))
                        }
                        None => cause,
                    };
                    let _ = finish(&mut self.recovery, &mut self.routes, &cause, stores);
                    (
                        Retirement::Permanent,
                        status::Status::Failed(current, cause),
                    )
                }
            },
            status::Status::Closing(current, cause, kind) => {
                let _ = finish(&mut self.recovery, &mut self.routes, &cause, stores);
                (
                    Retirement::Permanent,
                    status::Status::Closed(
                        current,
                        terminal::State::Active(cause),
                        kind,
                        status::CloseOutcome::HandshakeInterrupted,
                    ),
                )
            }
            previous => {
                life.status = previous;
                return None;
            }
        };
        life.status = next;
        self.connection.unblock();
        Some(retire)
    }

    pub(crate) fn retire(
        &mut self,
        target: RouteId<'d, ID>,
        reason: failure::Reason,
    ) -> Retirement {
        let live = self.connection.lifecycle.status().source() == Some(target);
        let state = self.connection.retire(target, reason);
        if live {
            self.recovery.reset();
        }
        state
    }

    pub(crate) fn retire_epoch(&mut self, target: RouteId<'d, ID>) -> conn::Change {
        if self.connection.lifecycle.status().epoch() != Some(target) {
            return conn::Change::Ignored;
        }
        self.connection.retire(target, failure::Reason::Transport);
        self.recovery.reset();
        conn::Change::Applied
    }
}

fn finish<'r, 'c, 'b, 'd, const ID: u8>(
    recovery: &mut Recovery<'c, 'd, ID>,
    routes: &mut routes::Routes<'r, 'c, 'b, 'd, ID>,
    cause: &terminal::Lease<'c, 'b, 'd>,
    stores: channel::Stores<'r, 'c, 'b, 'd>,
) -> channel::Freed {
    recovery.reset();
    let freed = routes.disconnected(cause, stores);
    routes.sweep();
    freed
}

const _: () = {
    assert!(mem::size_of::<Start<'static, 0>>() == 3 * mem::size_of::<usize>());
    assert!(
        mem::size_of::<conn::Start<'static, 'static, 'static, 0>>()
            == mem::size_of::<RouteId<'static, 0>>()
                + mem::size_of::<terminal::State<'static, 'static, 'static, 0>>()
    );
};
