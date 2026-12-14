use o3::buffer::storage::text::{nested, packed};

use crate::failure;
use crate::failure::wire::field::Fault;
use crate::message::field::MAX_DEPTH;
use crate::message::property;
use crate::protocol::wire::reader;

mod sealed;

pub use sealed::values::{Array, ArrayIter, Table, TableIter, TableSpan, Value};

const MAX_NODES: usize = 65_536;

pub(in crate::message) fn try_table<const N: usize>(
    input: &mut packed::Scan<'_, N, nested::Span<TableSpan>>,
) -> Result<(), failure::Error> {
    input.try_table::<MAX_DEPTH, MAX_NODES>().map_err(fault)
}

fn fault(error: nested::Error) -> failure::Error {
    let fault = match error {
        nested::Error::Read {
            start,
            offset,
            requested: count,
            remaining: left,
        } => Fault::Read(reader::Fault {
            offset: start,
            error: reader::Error::Read {
                offset,
                requested: count,
                remaining: left,
            },
        }),
        nested::Error::Span { start, len } => Fault::Span {
            start,
            len,
            max: u32::MAX as usize,
        },
        nested::Error::Key { offset, error } => return property::short(offset, error),
        nested::Error::Tag { offset, actual } => Fault::Tag { offset, actual },
        nested::Error::Nodes => Fault::Nodes {
            actual: MAX_NODES + 1,
            max: MAX_NODES,
        },
        nested::Error::Depth => Fault::Depth {
            actual: MAX_DEPTH + 1,
            max: MAX_DEPTH,
        },
    };
    failure::Error::Field(fault)
}
