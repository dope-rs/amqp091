use crate::{
    basic, channel,
    lane::{confirms, limits, query},
};
use dope::queue;
use dope_manifold::{desk, log};
use std::{collections, num};

/// what hangs on an open channel
pub(super) struct Row<'d> {
    pub life: u32,
    pub active: bool,
    pub calls: collections::VecDeque<(desk::Tag<'d, query::Amqp>, (u16, u16))>,
    /// with its `longest`
    pub flow: Option<(desk::Tag<'d, query::Amqp>, u32)>,
    through: u64,
    pub body: Option<Body>,
    pub confirms: confirms::Confirms<'d>,
}

#[derive(Clone, Copy)]
pub(super) enum Whose {
    /// with the tag of the delivery
    Get(u64),
    Flow,
    Lost,
}

#[derive(Clone, Copy)]
pub(super) struct Body {
    pub whose: Whose,
    pub left: usize,
    pub first: bool,
}

impl<'d> Row<'d> {
    pub(super) fn new(life: u32) -> Self {
        Self {
            life,
            active: true,
            calls: collections::VecDeque::with_capacity(query::DEPTH),
            flow: None,
            through: 0,
            body: None,
            confirms: confirms::Confirms::new(),
        }
    }

    /// a commit is under way: RabbitMQ takes nothing behind it but `close`
    pub(super) fn is_busy(&self) -> bool {
        use crate::{tx::CommitOk, wire::Frame};
        matches!(self.calls.back(), Some((_, CommitOk::ID)))
    }

    pub(super) fn settle(
        &mut self,
        out: &mut queue::Space<'_>,
        at: u16,
        id: num::NonZeroU64,
        how: query::Settle,
    ) -> Result<(), crate::Error> {
        use crate::lane::talk::send;
        if id.get() <= self.through {
            return Ok(());
        }
        match how {
            query::Settle::Ack(multiple) => {
                use crate::basic::Ack;
                let ack = Ack {
                    delivery_tag: id.get(),
                    multiple,
                };
                send(out, at, ack)?;
                if multiple {
                    self.through = id.get();
                }
                Ok(())
            }
            query::Settle::Nack(requeue) => {
                use crate::basic::Nack;
                let nack = Nack {
                    delivery_tag: id.get(),
                    multiple: false,
                    requeue,
                };
                send(out, at, nack)
            }
            query::Settle::Reject(requeue) => {
                use crate::basic::Reject;
                let reject = Reject {
                    delivery_tag: id.get(),
                    requeue,
                };
                send(out, at, reject)
            }
        }
    }

    pub(super) fn stop(
        &mut self,
        batch: &limits::Batch,
        at: u16,
    ) -> Option<desk::Tag<'d, query::Amqp>> {
        let (tag, _) = self.flow.take()?;
        batch.stop(at);
        Some(tag)
    }

    /// tells all who hang on it that the channel has ended
    pub(super) fn end(
        mut self,
        desk: &mut desk::Desk<'d, query::Amqp>,
        asks: &[query::Query; query::DEPTH],
        batch: &limits::Batch,
        at: u16,
        code: u16,
    ) {
        let fault = crate::Fault::Closed(code);
        let consumer = self.stop(batch, at);
        let calls = self.calls.drain(..).map(|(tag, _id)| tag);
        let waits = self.confirms.waits.drain(..).filter_map(|wait| wait.tag);
        for tag in calls.chain(consumer).chain(waits) {
            match asks[usize::from(tag.number())].kept() {
                Some(name) => {
                    let why = Some(fault);
                    tag.done(desk, Err(crate::Error::Unknown { name, why }));
                }
                None => tag.fail(desk, fault),
            }
        }
    }

    /// the broker closes the channel: tells those whose fate its reason decides
    pub(super) fn refuse<L: log::Log>(
        &mut self,
        desk: &mut desk::Desk<'d, query::Amqp>,
        at: u16,
        m: &channel::Close<'_>,
    ) {
        use crate::{lane::refusal::Refusal, wire::Frame};
        let refusal = Refusal::new(&desk.own, m);
        if !refusal.is_named() {
            return refusal.log::<L>(at);
        }
        let call = self.calls.pop_front().map(|(tag, _id)| tag);
        for (tag, _id) in self.calls.drain(..) {
            tag.fail(desk, crate::Fault::Closed(m.reply_code));
        }
        let one = if (m.class_id, m.method_id) == basic::Publish::ID {
            self.confirms.only()
        } else {
            None
        };
        if call.is_none() && one.is_none() {
            refusal.log::<L>(at);
        }
        for tag in call.into_iter().chain(one) {
            refusal.tell(desk, tag);
        }
    }

    pub(super) fn owner(&self, whose: Whose) -> Option<&desk::Tag<'d, query::Amqp>> {
        match whose {
            Whose::Get(_) => self.calls.front().map(|(tag, _id)| tag),
            Whose::Flow => self.flow.as_ref().map(|(tag, _longest)| tag),
            Whose::Lost => None,
        }
    }
}
