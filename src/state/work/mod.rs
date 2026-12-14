pub(crate) mod requests;

use std::mem;

use crate::failure::{self, wire};
use crate::protocol::Mode;
use crate::protocol::topology::records::consumer::Record;
use crate::protocol::topology::{self, need};

pub(crate) enum Admit<'c, 'b, 'd, const ID: u8> {
    Direct(need::IdentityPlan),
    Topology {
        identity: need::IdentityPlan,
        work: topology::Work<'c, 'b, 'd, ID>,
    },
    Consumer(Record<'b, 'd, ID>),
}

impl<'c, 'b, 'd, const ID: u8> Admit<'c, 'b, 'd, ID> {
    fn select(
        topo: &topology::State<'_, 'c, 'b, 'd, ID>,
        mode: Mode,
    ) -> Result<Self, failure::Error> {
        if let Some(active) = topo.graph().head().0 {
            if active != mode {
                return Err(failure::Error::Protocol(wire::Fault::Mode {
                    active,
                    requested: mode,
                }));
            }
            return Ok(Self::Direct(need::IdentityPlan::None));
        }
        Ok(Self::Topology {
            identity: need::IdentityPlan::None,
            work: topology::Work::Select(mode),
        })
    }
}

const _: () = assert!(mem::size_of::<Admit<'_, '_, '_, 0>>() <= 7 * mem::size_of::<usize>());
