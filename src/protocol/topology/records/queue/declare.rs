use o3::mem::rc;

use crate::protocol::topology::{State, store};
use crate::protocol::wire::schema::queues;
use crate::protocol::wire::text::{resident, short};
use crate::protocol::wire::{self, Stored};

pub(crate) struct Declare<'b, 'd> {
    record: Stored<'d, queues::Declaration, 1>,
    pub(in crate::protocol::topology) server_name: Option<resident::Name<'b>>,
}

impl<'b, 'd> Declare<'b, 'd> {
    pub(crate) fn install<'c, const ID: u8>(
        target: &mut State<'_, 'c, 'b, 'd, ID>,
        record: Stored<'d, queues::Declaration, 1>,
        plan: store::QueueHold<'c, 'b, 'd, ID>,
        server: Option<resident::Name<'b>>,
    ) -> super::Key<'d, ID> {
        let record = Self {
            record,
            server_name: server,
        };
        let key = target.topology.queues.insert(target.values, plan, record);
        target.local.current = super::Current::Tracked(key);
        key
    }

    pub(crate) fn user_name(&self) -> short::Name<'_> {
        self.record.name()
    }

    pub(crate) fn server_name(&self) -> short::Name<'_> {
        match self.server_name.as_ref() {
            Some(name) => name.as_name(),
            None => self.user_name(),
        }
    }

    pub(in crate::protocol::topology) fn hash(&self) -> u64 {
        match self.server_name.as_ref() {
            Some(name) => name.hash(),
            None => wire::Fingerprint::of(self.user_name().value().as_bytes()).get(),
        }
    }

    pub(crate) fn try_name(&self) -> Result<resident::Short<'b, 'd>, rc::Error> {
        match self.server_name.as_ref() {
            Some(name) => Ok(name.try_clone()?.into()),
            None => self.record.try_field(queues::Declaration::QUEUE),
        }
    }

    pub(in crate::protocol) const fn wire(&self) -> &Stored<'d, queues::Declaration, 1> {
        &self.record
    }
}
