pub use table::Table;
pub use value::Value;

use std::num;

use crate::failure;
use crate::failure::wire::{Encode, Encoding};

mod table;
mod tag;
mod value;
pub mod view;

const MAX_DEPTH: usize = 64;

fn sum(
    kind: Encoding,
    left: u32,
    right: num::NonZero<u32>,
) -> Result<num::NonZero<u32>, failure::Error> {
    right.checked_add(left).ok_or_else(|| {
        failure::Error::Encoding(Encode::Sum {
            kind,
            left,
            right: right.get(),
            max: u32::MAX,
        })
    })
}
