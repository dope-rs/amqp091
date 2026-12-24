use crate::lane::{query, row};
use dope_manifold::desk;

/// a channel number, which outlives its channel
#[derive(Default)]
pub(super) enum Slot<'d> {
    #[default]
    Gone,
    /// our `open` is out: the life of the channel, and who asked
    Opening(u32, desk::Tag<'d, query::Amqp>),
    Open(row::Row<'d>),
    /// our `close` is out
    Shut {
        tag: Option<desk::Tag<'d, query::Amqp>>,
        /// the broker has closed it too
        crossed: bool,
        next: Option<(u32, desk::Tag<'d, query::Amqp>)>,
    },
}

impl<'d> Slot<'d> {
    /// `None` if it is not open
    pub(super) fn open(slots: &mut [Self], at: u16) -> Option<&mut row::Row<'d>> {
        match slots.get_mut(usize::from(at)) {
            Some(Self::Open(row)) => Some(row),
            _ => None,
        }
    }
}
