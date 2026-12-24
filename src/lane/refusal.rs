use crate::{
    channel,
    lane::{own, query},
};
use dope_manifold::{desk, log};

/// why the broker closed a channel
pub(super) struct Refusal {
    code: u16,
    text: Box<str>,
    class: u16,
    method: u16,
}

impl Refusal {
    pub(super) fn new(own: &own::Own, m: &channel::Close<'_>) -> Self {
        Self {
            code: m.reply_code,
            text: own.told(m.reply_text),
            class: m.class_id,
            method: m.method_id,
        }
    }

    /// false if it was no method that failed
    pub(super) fn is_named(&self) -> bool {
        self.class != 0
    }

    pub(super) fn tell<'d>(
        &self,
        desk: &mut desk::Desk<'d, query::Amqp>,
        tag: desk::Tag<'d, query::Amqp>,
    ) {
        if !self.is_named() {
            use crate::Fault;
            return tag.fail(desk, Fault::Closed(self.code));
        }
        use crate::Error;
        let error = Error::Closed {
            code: self.code,
            text: self.text.clone(),
            class: self.class,
            method: self.method,
        };
        tag.done(desk, Err(error));
    }

    pub(super) fn log<L: log::Log>(&self, at: u16) {
        let Self { code, text, .. } = self;
        L::warn(format_args!("AMQP channel {at} closed ({code}): {text}"));
    }
}
