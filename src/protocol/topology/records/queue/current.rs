use crate::protocol::topology::records::queue::Key;
use crate::protocol::wire::text::short::{self, InlineName};

#[repr(u8)]
pub(crate) enum Current<'d, const ID: u8> {
    None,
    Tracked(Key<'d, ID>),
    Named { name: InlineName, live: bool },
}

impl<'d, const ID: u8> Current<'d, ID> {
    pub(in crate::protocol::topology) fn set_name(&mut self, value: short::Name<'_>) {
        *self = Self::Named {
            name: InlineName::EMPTY,
            live: true,
        };
        if let Self::Named { name, .. } = self {
            name.assign(value);
        }
    }

    pub(in crate::protocol::topology) const fn key(&self) -> Option<Key<'d, ID>> {
        match self {
            Self::Tracked(key) => Some(*key),
            Self::None | Self::Named { .. } => None,
        }
    }

    pub(in crate::protocol::topology) fn name(&self) -> Option<short::Name<'_>> {
        match self {
            Self::Named { name, .. } => Some(name.name()),
            Self::None | Self::Tracked(_) => None,
        }
    }
}
