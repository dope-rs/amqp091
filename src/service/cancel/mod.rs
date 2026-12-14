use std::mem;

use o3::depot::queue::{At, round::values};

use crate::state::channel::cancel::lanes::Kind;
use crate::state::channel::cancel::lanes::{Confirm, Consumer, Method, Publish, Reservation, Slot};

mod lane;
mod layout;
mod plan;
mod registry;
pub mod rounds;
mod ticket;

pub(crate) use lane::Lane;
pub(crate) use plan::Plan;
pub(crate) use registry::Registry;
pub(crate) use ticket::Ticket;

type Queue<'a, T> = At<'a, values::Values<T, 1, { Kind::COUNT }>, values::Lane>;

const fn assert_lane_layout<L>()
where
    L: for<'d> Lane<'d, 0>,
{
    assert!(mem::size_of::<Ticket<'_, '_, L, 0>>() == 3 * mem::size_of::<usize>());
    assert!(
        mem::size_of::<Option<Ticket<'_, '_, L, 0>>>() == mem::size_of::<Ticket<'_, '_, L, 0>>()
    );
    assert!(mem::size_of::<Slot<L>>() == mem::size_of::<u32>());
}

const _: () = {
    assert_lane_layout::<Reservation>();
    assert_lane_layout::<Method>();
    assert_lane_layout::<Consumer>();
    assert_lane_layout::<Confirm>();
    assert_lane_layout::<Publish>();
};
const _: () = assert!(mem::size_of::<Registry<'static, 0>>() <= 15 * mem::size_of::<usize>());
