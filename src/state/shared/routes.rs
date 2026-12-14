use dope::core::driver;
use o3::depot::arena::slab::{self, entries::Interior};
use o3::depot::queue::resident::fifo;

use crate::failure::{self, terminal};
use crate::protocol::topology::records::queue;
use crate::protocol::topology::{self, store};
use crate::state::channel::methods::send;
use crate::state::{channel, channels};

pub(crate) struct Routes<'r, 'c, 'b, 'd, const ID: u8> {
    pub(crate) channels: channels::Table<'r, 'c, 'b, 'd, ID>,
    topology: topology::Table<'c, 'd, ID>,
    values: &'c slab::Store<queue::Declare<'b, 'd>, queue::Tag, { u32::MAX }, 1, Interior>,
}

pub(crate) struct View<'a, 'r, 'c, 'b, 'd, const ID: u8> {
    pub(crate) index: channels::Index<'c, ID>,
    pub(crate) lane: fifo::Index<'c>,
    pub(crate) channel: &'a mut channel::Session<'r, 'c, 'b, 'd, ID>,
    pub(crate) topology: topology::State<'a, 'c, 'b, 'd, ID>,
}

impl<'c, 'b, 'd, const ID: u8> Routes<'_, 'c, 'b, 'd, ID> {
    pub(crate) fn try_new(
        plan: channels::Plan,
        values: &'c slab::Store<queue::Declare<'b, 'd>, queue::Tag, { u32::MAX }, 1, Interior>,
        driver: driver::Reference<'d>,
        permits: &crate::permits::Registry<'c, 'd>,
        leaves: store::Leaves<'c>,
    ) -> Result<Self, channels::Error> {
        Ok(Self {
            channels: channels::Table::try_new(plan, driver, permits)?,
            topology: topology::Table::try_new(plan.topology(), permits, leaves)?,
            values,
        })
    }

    pub(crate) fn lease(&self, id: u16) -> Option<channels::Lease<'d, ID>> {
        self.channels.lease(id)
    }

    pub(crate) fn generation(&self) -> Option<channels::Generation> {
        self.channels.generation()
    }

    pub(crate) fn next_tracked(
        &self,
        after: Option<channels::Index<'c, ID>>,
    ) -> Option<(channels::Index<'c, ID>, channels::Lease<'d, ID>)> {
        self.channels.next_tracked(after)
    }

    pub(crate) fn len(&self) -> usize {
        self.channels.tracked_len()
    }
}

impl<'r, 'c, 'b, 'd, const ID: u8> Routes<'r, 'c, 'b, 'd, ID> {
    pub(crate) fn with_id(&mut self, id: u16) -> Option<View<'_, 'r, 'c, 'b, 'd, ID>> {
        let (index, slot) = self.channels.at(id)?;
        Some(View {
            index,
            lane: slot.lane,
            channel: &mut slot.channel,
            topology: topology::State::new(&mut slot.local, &mut self.topology, self.values),
        })
    }

    pub(crate) fn project(
        &mut self,
        lease: channels::Lease<'d, ID>,
    ) -> Option<View<'_, 'r, 'c, 'b, 'd, ID>> {
        self.try_project(lease).ok()
    }

    pub(crate) fn try_project(
        &mut self,
        lease: channels::Lease<'d, ID>,
    ) -> Result<View<'_, 'r, 'c, 'b, 'd, ID>, failure::Error> {
        let (index, slot) = self
            .channels
            .try_slot(lease)
            .map_err(failure::Error::Protocol)?;
        Ok(View {
            index,
            lane: slot.lane,
            channel: &mut slot.channel,
            topology: topology::State::new(&mut slot.local, &mut self.topology, self.values),
        })
    }

    pub(crate) fn try_commit(
        &mut self,
        lease: channels::Lease<'d, ID>,
        next: send::Next,
        stores: channel::Stores<'r, 'c, 'b, 'd>,
    ) -> Result<(), failure::Error> {
        let channel = lease.id();
        let (session, local) = self
            .channels
            .try_get_mut(lease)
            .map_err(failure::Error::Protocol)?;
        let effect = session
            .method_state()
            .methods
            .claim(channel, &next)
            .map_err(failure::Error::Protocol)?
            .commit();
        if matches!(effect, send::Effect::Closing) {
            local.clear();
            session.close_sent(stores);
        }
        Ok(())
    }

    pub(crate) fn deleted(&mut self, deletion: &queue::Delete<'d, ID>) {
        self.channels
            .deleted(&mut self.topology, self.values, deletion);
    }

    pub(crate) fn disconnected(
        &mut self,
        cause: &terminal::Lease<'c, 'b, 'd>,
        stores: channel::Stores<'r, 'c, 'b, 'd>,
    ) -> channel::Freed {
        self.channels
            .disconnected(&mut self.topology, self.values, cause, stores)
    }

    pub(crate) fn abandon(
        &mut self,
        lease: channels::Lease<'d, ID>,
        stores: channel::Stores<'r, 'c, 'b, 'd>,
    ) -> channel::Freed {
        let freed = self
            .channels
            .abandon(&mut self.topology, self.values, lease, stores);
        self.collect(lease);
        freed
    }

    pub(crate) fn collect(&mut self, lease: channels::Lease<'d, ID>) {
        self.channels.collect(lease);
    }

    pub(crate) fn sweep(&mut self) {
        let mut after = None;
        loop {
            let Some((index, lease)) = self.channels.releasable(after) else {
                return;
            };
            after = Some(index);
            self.collect(lease);
        }
    }
}

const _: () = assert!(
    std::mem::size_of::<View<'_, '_, '_, '_, '_, 0>>()
        == std::mem::size_of::<(
            channels::Index<'_, 0>,
            &mut channel::Session<'_, '_, '_, '_, 0>,
            topology::State<'_, '_, '_, '_, 0>,
        )>()
);
const _: () = assert!(
    std::mem::align_of::<View<'_, '_, '_, '_, '_, 0>>()
        == std::mem::align_of::<(
            channels::Index<'_, 0>,
            &mut channel::Session<'_, '_, '_, '_, 0>,
            topology::State<'_, '_, '_, '_, 0>,
        )>()
);
