use std::{cell::Cell, time::Duration};

use dope::core::driver::route::KeyTag;
use dope::manifold::client::{app, session};
use o3::base::cell::region;
use o3::base::{Zero, time::Positive};

use crate::RouteId;
use crate::failure::terminal;
use crate::protocol::wire::frame;
use crate::protocol::{self, method};
use crate::state::channel::methods::MethodKey;
use crate::state::channels;
use crate::state::shared::routes::Routes;

pub(crate) mod core;
pub(crate) mod phase;
pub(crate) mod recovery;
pub(crate) mod status;

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum Change {
    Applied,
    Ignored,
}

#[derive(Default, Clone, Copy, PartialEq, Eq)]
enum Update {
    #[default]
    Idle,
    Pending,
    Detached,
    Accepted,
    Retired,
}

pub(crate) enum Release {
    Detached,
    Idle,
}

#[derive(Default)]
pub(crate) struct Renewal(Cell<Update>);

impl Renewal {
    pub(crate) fn is_idle(&self) -> bool {
        self.0.get() == Update::Idle
    }

    pub(crate) fn start(&self) {
        self.0.set(Update::Pending);
    }

    fn is_pending(&self) -> bool {
        matches!(self.0.get(), Update::Pending | Update::Detached)
    }

    pub(crate) fn complete(&self) {
        self.0.set(if self.0.get() == Update::Detached {
            Update::Idle
        } else {
            Update::Accepted
        });
    }

    pub(crate) fn is_accepted(&self) -> bool {
        self.0.get() == Update::Accepted
    }

    pub(crate) fn finish(&self) {
        self.0.set(Update::Idle);
    }

    pub(crate) fn release(&self) -> Release {
        if self.0.get() == Update::Pending {
            self.0.set(Update::Detached);
            Release::Detached
        } else {
            self.finish();
            Release::Idle
        }
    }

    pub(crate) fn restart(&self) {
        match self.0.get() {
            Update::Pending => self.0.set(Update::Retired),
            Update::Detached => self.0.set(Update::Idle),
            Update::Idle | Update::Accepted | Update::Retired => {}
        }
    }
}

pub(crate) enum Start<'c, 'b, 'd, const ID: u8> {
    Ignored,
    Applied,
    Replaced {
        epoch: RouteId<'d, ID>,
        cause: terminal::State<'c, 'b, 'd, ID>,
    },
}

#[derive(Clone, Copy)]
pub(crate) enum Owner<'d, const ID: u8> {
    Connection {
        phase: phase::Phase,
        closing: bool,
        renewing: bool,
    },
    Unknown(frame::Channel),
    Channel {
        lease: channels::Lease<'d, ID>,
        sent: Option<(MethodKey, method::Kind)>,
        published: u64,
    },
}

#[derive(Clone, Copy)]
pub(crate) enum Input<'d, const ID: u8> {
    Empty,
    Unbound(Option<channels::Generation>, phase::Phase),
    Held(Owner<'d, ID>),
    Partial(Owner<'d, ID>),
}

impl<'d, const ID: u8> Input<'d, ID> {
    pub(crate) fn bind(
        &mut self,
        bytes: &[u8],
        routes: &mut Routes<'_, '_, '_, 'd, ID>,
        received: phase::Phase,
        closing: bool,
        renewal: &Renewal,
    ) -> Option<Owner<'d, ID>> {
        let owner = match *self {
            Self::Held(owner) => return Some(owner),
            Self::Partial(owner) => owner,
            input => {
                let (at, phase) = match input {
                    Self::Unbound(at, phase) => (at, phase),
                    _ => (routes.generation(), received),
                };
                let Some([tag, high, low]) = bytes.first_chunk::<3>().copied() else {
                    *self = Self::Unbound(at, phase);
                    return None;
                };
                match frame::Channel::new(u16::from_be_bytes([high, low])) {
                    None => Owner::Connection {
                        phase,
                        closing,
                        renewing: renewal.is_pending(),
                    },
                    Some(channel) => match routes.lease(channel.get()) {
                        Some(lease) if at.is_some_and(|at| at.contains(lease)) => {
                            let (sent, mark) = if tag == frame::Type::METHOD
                                && let Some(view) = routes.project(lease)
                            {
                                let sent = view.channel.method_state().methods.sent();
                                (sent, view.channel.publish().published())
                            } else {
                                (None, 0)
                            };
                            Owner::Channel {
                                lease,
                                sent,
                                published: mark,
                            }
                        }
                        _ => Owner::Unknown(channel),
                    },
                }
            }
        };
        *self = Self::Held(owner);
        Some(owner)
    }

    pub(crate) const fn is_ready(self) -> bool {
        matches!(self, Self::Empty | Self::Partial(_))
    }

    pub(crate) fn settle(
        &mut self,
        input: session::Input,
        at: Option<channels::Generation>,
        phase: phase::Phase,
    ) {
        use session::Input;

        *self = match (input, *self) {
            (Input::Empty, _) => Self::Empty,
            (Input::Partial, Self::Held(owner)) => Self::Partial(owner),
            (Input::Partial, owner) => owner,
            (Input::Yield | Input::Blocked, Self::Empty) => Self::Unbound(at, phase),
            (Input::Yield | Input::Blocked, Self::Partial(owner)) => Self::Held(owner),
            (Input::Yield | Input::Blocked, owner) => owner,
        };
    }
}

#[derive(Default)]
pub struct Transport {
    pub(crate) phase: phase::Phase,
    pub(crate) received: phase::Phase,
    pub negotiated: protocol::Negotiated,
}

impl Transport {
    pub fn is_ready(&self) -> bool {
        self.phase == phase::Phase::Ready
    }
}

impl<'d, A, const ID: u8> session::Observation<'d, A, Self, KeyTag<ID>> for Transport {
    type Receipt = phase::Phase;

    fn receipt(
        _: &A,
        _: RouteId<'d, ID>,
        state: &Self,
        _: &region::Token<region::Identity<'d>>,
    ) -> Self::Receipt {
        state.phase
    }

    fn inbound(
        _: &A,
        _: RouteId<'d, ID>,
        state: &Self,
        base: Positive,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> app::Inbound {
        if !state.is_ready() {
            return app::Inbound::Awaiting(base);
        }
        let seconds = u64::from(state.negotiated.heartbeat);
        match Positive::try_new(Duration::from_secs(seconds)) {
            Ok(window) => app::Inbound::Awaiting(window),
            Err(Zero) => app::Inbound::Quiescent,
        }
    }
}
