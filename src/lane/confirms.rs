use crate::{
    basic,
    lane::{query, talk},
};
use dope_manifold::{desk, log};
use std::collections;

/// the publishes of a channel that wait for the broker
pub(super) struct Confirms<'d> {
    mode: Mode,
    pub waits: collections::VecDeque<Wait<'d>>,
    /// the `mandatory` one, at most one at a time
    pub must: Option<u64>,
}

/// whether the broker confirms, with the number of the last publish
enum Mode {
    Off,
    /// `select` is sent, `select-ok` has not come
    Asked(u64),
    On(u64),
}

pub(super) struct Wait<'d> {
    pub tag: Option<desk::Tag<'d, query::Amqp>>,
    pub serial: u64,
}

impl<'d> Confirms<'d> {
    pub(super) fn new() -> Self {
        use crate::lane::query::DEPTH;
        Self {
            mode: Mode::Off,
            waits: collections::VecDeque::with_capacity(DEPTH),
            must: None,
        }
    }

    /// `select` goes out; a second one counts on
    pub(super) fn select(&mut self) {
        if let Mode::Off = self.mode {
            self.mode = Mode::Asked(0);
        }
    }

    /// `select-ok` has come
    pub(super) fn begin(&mut self) {
        if let Mode::Asked(last) = self.mode {
            self.mode = Mode::On(last);
        }
    }

    /// counts a publish and says where its tag goes once it is sent
    pub(super) fn count(&mut self, at: u16, must: bool) -> Result<talk::Place, crate::Error> {
        let (Mode::Asked(serial) | Mode::On(serial)) = &mut self.mode else {
            return Ok(talk::Place::Own);
        };
        *serial = serial
            .checked_add(1)
            .ok_or(crate::Error::Broken("publication counter exhausted"))?;
        if must {
            self.must = Some(*serial);
        }
        Ok(talk::Place::Confirm(at, *serial))
    }

    /// `ack`, or `nack`, of one publish or of all up to it
    pub(super) fn answer(
        &mut self,
        desk: &mut desk::Desk<'d, query::Amqp>,
        id: u64,
        many: bool,
        nack: bool,
    ) -> Result<(), crate::Error> {
        let n = if id == 0 && many {
            self.waits.len()
        } else {
            use crate::lane::talk::WRONG;
            self.waits
                .iter()
                .position(|wait| wait.serial == id)
                .ok_or(WRONG)?
                + 1
        };
        let start = if many { 0 } else { n - 1 };
        for wait in self.waits.drain(start..n) {
            let Some(tag) = wait.tag else { continue };
            self.must.take_if(|must| *must == wait.serial);
            tag.done(
                desk,
                if nack {
                    Err(crate::Error::Nack)
                } else {
                    Ok(None)
                },
            );
        }
        Ok(())
    }

    /// before `select-ok` it is a publish that was told `Ok` already
    pub(super) fn returned<L: log::Log>(
        &mut self,
        desk: &mut desk::Desk<'d, query::Amqp>,
        m: basic::Return<'_>,
    ) {
        let (code, text) = (m.reply_code, desk.own.told(m.reply_text));
        let tag = match self.mode {
            Mode::On(_) => self.must.take().and_then(|serial| {
                let wait = self.waits.iter_mut().find(|wait| wait.serial == serial);
                wait?.tag.take()
            }),
            Mode::Off | Mode::Asked(_) => None,
        };
        match tag {
            Some(tag) => {
                tag.done(desk, Err(crate::Error::Returned { code, text }));
            }
            None => L::warn(format_args!("AMQP message returned ({code}): {text}")),
        }
    }

    /// the one publish still open, if there is no other
    pub(super) fn only(&mut self) -> Option<desk::Tag<'d, query::Amqp>> {
        let mut waits = self.waits.iter_mut().filter(|wait| wait.tag.is_some());
        match (waits.next(), waits.next()) {
            (Some(one), None) => one.tag.take(),
            _ => None,
        }
    }
}
