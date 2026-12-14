use crate::adapter::channel::{receipt, route};
use crate::adapter::{Wait, channel, conn};
use crate::service::{self, cancel};
use crate::state::channel::cancel::lanes;

mod op;

pub(super) enum Stage<'o, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, const ID: u8, M, A: conn::Scope<'d, ID>> {
    Start {
        core: &'o service::Domain<'r, 'c, 'b, 'd, ID>,
        scope: A,
        wait: A::Wait<'o>,
        lease: channel::Lease<'c, 'd, ID>,
        method: M,
    },
    Send {
        route: route::Route<'o, 'r, 'c, 'b, 'd, ID>,
        ticket: cancel::Ticket<'o, 'd, lanes::Method, ID>,
        method: M,
        credit: Wait<'o, 'c, 'd>,
    },
    Wait {
        receipt: receipt::Receipt<'o, 'r, 'c, 'b, 'd, ID>,
        ticket: cancel::Ticket<'o, 'd, lanes::Method, ID>,
    },
    Done,
}

impl<'d, const ID: u8, M, A: conn::Scope<'d, ID>> Stage<'_, '_, '_, '_, 'd, ID, M, A> {
    pub(super) fn cancel(&mut self) {
        match self {
            Stage::Send {
                route,
                ticket,
                credit,
                ..
            } => {
                credit.cancel(route.core().admission());
                ticket.cancel();
            }
            Stage::Wait { ticket, .. } => ticket.cancel(),
            Stage::Start { .. } | Stage::Done => {}
        }
    }
}
