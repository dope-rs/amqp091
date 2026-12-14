use std::num;

use o3::depot::queue::indexed::keyed;

use crate::failure::wire::turn::Method;
use crate::failure::{self, wire};
use crate::state::channel::methods::{Member, MethodKey, Order};

pub(super) mod keys;

pub(super) fn pending<'a, 'c, 'b, 'd, const WAIT: bool, Text>(
    order: &'a mut Order<'c, 'b, 'd>,
    key: MethodKey,
) -> Result<Member<'a, 'c, 'b, 'd>, failure::Error<Text>> {
    let actual = match order.entry(key.raw()).map_err(failure::Error::Method)? {
        keyed::Entry::Ready(_) => Method::Ready,
        keyed::Entry::Pending(member) if WAIT && member.get().sent => Method::Sent,
        keyed::Entry::Pending(member) if WAIT && member.get().is_control() => Method::Control,
        keyed::Entry::Pending(member) => return Ok(member),
    };
    Err(failure::Error::Protocol(wire::Fault::MethodState {
        method: Some(num::NonZero::from(key)),
        expected: if WAIT {
            Method::Waiting
        } else {
            Method::Pending
        },
        actual,
    }))
}

const _: () = {
    let row = Order::<'_, '_, '_>::LAYOUT;
    assert!(row.size() <= size_of::<[u64; 8]>());
    assert!(row.align() <= align_of::<u64>() || row.align() <= align_of::<usize>());
};
