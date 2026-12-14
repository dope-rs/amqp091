use crate::protocol::Mode;
use crate::protocol::topology::records;

pub(in crate::protocol::topology) struct Head {
    pub(in crate::protocol::topology) tracked: bool,
    pub(in crate::protocol::topology) mode: Option<Mode>,
    pub(in crate::protocol::topology) qos: Option<records::Qos>,
}

impl Head {
    pub(super) const fn new() -> Self {
        Self {
            tracked: false,
            mode: None,
            qos: None,
        }
    }

    pub(super) const fn is_tracked(&self) -> bool {
        self.tracked
    }

    pub(super) fn track(&mut self) {
        self.tracked = true;
    }

    pub(super) fn clear(&mut self) {
        *self = Self::new();
    }
}
