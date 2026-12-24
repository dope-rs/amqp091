use crate::{
    basic, channel, confirm, connection,
    lane::{hear, limits, query, slot},
    wire,
};
use dope::{queue, timer, wake};
use dope_manifold::{desk, io, log};
use std::{collections, mem, num};

pub(super) const MISSING: crate::Error = crate::Error::Broken("missing AMQP order");
pub(super) const WRONG: crate::Error = crate::Error::Broken("unexpected AMQP reply");

pub(super) enum Go {
    Read,
    Wait,
    Again,
}

pub(super) enum End<'d> {
    Live,
    Close(Option<desk::Tag<'d, query::Amqp>>, timer::Due),
    Over,
    Fail(crate::Fault),
}

/// where a tag goes once its last byte is out
#[derive(Clone, Copy)]
pub(super) enum Place {
    Own,
    Open(query::Number),
    Call(u16, (u16, u16)),
    Confirm(u16, u64),
    Close,
}

/// what waits for its channel
enum Held<'d> {
    Ask(desk::Tag<'d, query::Amqp>),
    /// a message that nobody waited for any more goes back, in the same life of the channel
    Back(u32, num::NonZeroU64),
    /// the channel of this life was dropped
    Left(u32),
}

pub(super) struct Talk<'d> {
    pub limits: limits::Limits,
    pub slots: Vec<slot::Slot<'d>>,
    pub asks: [query::Query; query::DEPTH],
    pub read: hear::Read,
    pub writing: Option<(desk::Tag<'d, query::Amqp>, Place)>,
    /// asks that wait, by channel, in the order of the app
    held: collections::VecDeque<(u16, Held<'d>)>,
    pub blocked: bool,
    pub end: End<'d>,
}

pub(super) fn send(
    out: &mut queue::Space<'_>,
    at: u16,
    m: impl wire::Frame,
) -> Result<(), crate::Error> {
    use crate::wire::Head;
    let mut out = out.lend().window();
    Head::write(at, m, &mut out)?;
    out.keep();
    Ok(())
}

impl<'d> Talk<'d> {
    pub(super) fn new() -> Self {
        Self {
            limits: limits::Limits::new(),
            slots: Vec::new(),
            asks: [query::Query::Login; query::DEPTH],
            read: hear::Read::Head,
            writing: None,
            held: collections::VecDeque::with_capacity(query::DEPTH),
            blocked: false,
            end: End::Live,
        }
    }

    /// closes the channel from our side; `tag` waits for the end of it
    pub(super) fn shut(
        &mut self,
        desk: &mut desk::Desk<'d, query::Amqp>,
        out: &mut queue::Space<'_>,
        at: u16,
        tag: Option<desk::Tag<'d, query::Amqp>>,
    ) -> Result<(), crate::Error> {
        let Some(here) = self.slots.get_mut(usize::from(at)) else {
            return Err(MISSING);
        };
        match mem::take(here) {
            slot::Slot::Open(row) => row.end(desk, &self.asks, &self.limits.batch, at, 200),
            slot::Slot::Opening(_, old) => old.done(desk, Err(crate::Error::Stale(at))),
            old => {
                *here = old;
                if let Some(tag) = tag {
                    tag.done(desk, Err(crate::Error::Stale(at)));
                }
                return Ok(());
            }
        }
        *here = slot::Slot::Shut {
            tag,
            crossed: false,
            next: None,
        };
        let close = channel::Close {
            reply_code: 200,
            ..Default::default()
        };
        send(out, at, close)
    }

    /// a method for a channel that is not open: dropped, unless it opens or closes it
    pub(super) fn past<L: log::Log>(
        &mut self,
        desk: &mut desk::Desk<'d, query::Amqp>,
        out: &mut queue::Space<'_>,
        at: u16,
        frame: &[u8],
    ) -> Result<(), crate::Error> {
        use crate::wire::Frame;
        let here = self.slots.get_mut(usize::from(at)).ok_or(WRONG)?;
        let (id, fields) = wire::method(frame)?;
        match (mem::take(here), id) {
            (slot::Slot::Opening(life, tag), channel::OpenOk::ID) => {
                channel::OpenOk::read(fields)?;
                use crate::lane::row::Row;
                *here = slot::Slot::Open(Row::new(life));
                tag.done(desk, Ok(None));
            }
            (
                slot::Slot::Shut {
                    tag,
                    crossed: false,
                    next,
                },
                channel::Close::ID,
            ) => {
                use crate::lane::refusal::Refusal;
                let refusal = Refusal::new(&desk.own, &channel::Close::read(fields)?);
                send(out, at, channel::CloseOk {})?;
                match tag {
                    Some(tag) => refusal.tell(desk, tag),
                    None => refusal.log::<L>(at),
                }
                *here = slot::Slot::Shut {
                    tag: None,
                    crossed: true,
                    next,
                };
            }
            (slot::Slot::Shut { tag, next, .. }, channel::CloseOk::ID) => {
                channel::CloseOk::read(fields)?;
                if let Some(tag) = tag {
                    tag.done(desk, Ok(None));
                }
                self.writing =
                    next.map(|(life, tag)| (tag, Place::Open(query::Number { at, life })));
            }
            (old, _) => *here = old,
        }
        Ok(())
    }

    pub(super) fn drive<L: log::Log>(
        &mut self,
        desk: &mut desk::Desk<'d, query::Amqp>,
        hold: &mut desk::Lane<'d, query::Amqp>,
        wake: wake::Wake<'d>,
        now: timer::Tick,
        input: &mut io::Input<'_>,
        out: &mut queue::Space<'_>,
    ) -> Result<Go, crate::Error> {
        if let Some(step) = self.write(desk, out)? {
            return Ok(step);
        }
        while out.spare() >= 21 {
            let next = self.limits.batch.queue.borrow_mut().pop_front();
            use crate::lane::limits::Word;
            match next {
                Some(Word::Settle(at, id, how)) => {
                    if let Some(row) = slot::Slot::open(&mut self.slots, at) {
                        row.settle(out, at, id, how)?;
                    }
                }
                Some(Word::Left(n)) => self.left(desk, out, n)?,
                None => break,
            }
        }
        if !self.limits.batch.queue.borrow().is_empty() {
            return Ok(Go::Again);
        }
        while out.spare() >= 19 {
            let Some(gone) = hold.gone(desk) else { break };
            let mut held = self.held.iter();
            let at =
                held.position(|(_at, held)| matches!(held, Held::Ask(tag) if tag.number() == gone));
            if let Some(at) = at {
                if let Some((_, Held::Ask(tag))) = self.held.remove(at) {
                    tag.done(desk, Ok(None));
                }
            } else if let query::Query::Consume(n, ..) = self.asks[usize::from(gone)] {
                self.shut(desk, out, n.at, None)?;
            }
        }
        if out.spare() < 19 {
            return Ok(Go::Again);
        }
        use crate::lane::hear::Hear;
        let step = Hear(&mut *self).run::<L>(desk, input, out)?;
        if matches!(step, Go::Again) || !matches!(self.end, End::Live) {
            return Ok(step);
        }
        let mut i = 0;
        while i < self.held.len() {
            if out.spare() < 21 {
                return Ok(Go::Again);
            }
            let (at, held) = &self.held[i];
            let is_held = match held {
                Held::Ask(tag) => {
                    let ask = self.asks[usize::from(tag.number())];
                    self.holds(ask, i).is_some()
                }
                Held::Back(..) | Held::Left(_) => {
                    slot::Slot::open(&mut self.slots, *at).is_some_and(|row| row.is_busy())
                }
            };
            if is_held {
                i += 1;
                continue;
            }
            match self.held.remove(i) {
                Some((_, Held::Ask(tag))) => {
                    if let Some(step) = self.begin(tag, desk, out, now)? {
                        return Ok(step);
                    }
                }
                Some((at, Held::Back(life, id))) => {
                    let row = slot::Slot::open(&mut self.slots, at);
                    if let Some(row) = row.filter(|row| row.life == life) {
                        row.settle(out, at, id, query::Settle::Reject(true))?;
                    }
                }
                Some((at, Held::Left(life))) => self.left(desk, out, query::Number { at, life })?,
                None => {}
            }
        }
        while matches!(self.end, End::Live) {
            use crate::wire::FRAME;
            use dope_manifold::desk::Next;
            if out.spare() < 21 {
                return Ok(Go::Again);
            }
            let Some(next) = hold.pull(desk, wake) else {
                break;
            };
            let Next::Query(pull) = next else {
                let close = connection::Close {
                    reply_code: 200,
                    ..Default::default()
                };
                send(out, 0, close)?;
                self.quit(now);
                break;
            };
            let most = self.limits.frame;
            if most < FRAME {
                let asked = pull.ask();
                let need = match asked.query {
                    query::Query::Call(..) => asked.bytes.len(),
                    query::Query::Consume(..) => asked.bytes.len() - 19,
                    _ => 0,
                };
                if need > most {
                    let (tag, _) = pull.mark(usize::MAX);
                    tag.done(desk, Err(crate::Error::Long { need, most }));
                    continue;
                }
            }
            let (tag, ask) = pull.mark(0);
            self.asks[usize::from(tag.number())] = ask;
            if let Some(at) = self.holds(ask, self.held.len()) {
                self.held.push_back((at, Held::Ask(tag)));
            } else if let Some(step) = self.begin(tag, desk, out, now)? {
                return Ok(step);
            }
        }
        Ok(step)
    }

    /// a dropped channel is closed, behind a commit under way
    fn left(
        &mut self,
        desk: &mut desk::Desk<'d, query::Amqp>,
        out: &mut queue::Space<'_>,
        n: query::Number,
    ) -> Result<(), crate::Error> {
        let is_its = match self.slots.get_mut(usize::from(n.at)) {
            Some(slot::Slot::Open(row)) if row.life == n.life => {
                if row.is_busy() {
                    self.held.push_back((n.at, Held::Left(n.life)));
                    return Ok(());
                }
                true
            }
            Some(slot::Slot::Opening(life, _)) => *life == n.life,
            Some(slot::Slot::Shut { next, .. }) => {
                if let Some((_, tag)) = next.take_if(|next| next.0 == n.life) {
                    tag.done(desk, Err(crate::Error::Stale(n.at)));
                }
                false
            }
            _ => false,
        };
        if is_its {
            self.shut(desk, out, n.at, None)?;
        }
        Ok(())
    }

    /// the oldest `get` of the channel has its whole message; if nobody waits for it, it goes back
    pub(super) fn got(
        &mut self,
        desk: &mut desk::Desk<'d, query::Amqp>,
        out: &mut queue::Space<'_>,
        at: u16,
        id: u64,
    ) -> Result<(), crate::Error> {
        let row = slot::Slot::open(&mut self.slots, at).ok_or(MISSING)?;
        let (tag, _) = row.calls.pop_front().ok_or(MISSING)?;
        let ask = self.asks[usize::from(tag.number())];
        let is_left = tag.open(desk).is_left();
        tag.done(desk, Ok(None));
        if !is_left || matches!(ask, query::Query::Get(_, true)) {
            return Ok(());
        }
        let id = num::NonZeroU64::new(id).ok_or(WRONG)?;
        if row.is_busy() {
            self.held.push_back((at, Held::Back(row.life, id)));
            return Ok(());
        }
        row.settle(out, at, id, query::Settle::Reject(true))
    }

    /// our `connection.close` goes out, and nothing behind it
    fn quit(&mut self, now: timer::Tick) {
        use dope::timer::Span;
        self.end = End::Close(None, now.after(Span::ms(2000)));
        self.slots.fill_with(slot::Slot::default);
    }

    /// the channel on which it must wait, behind the first `ahead` of the held asks
    fn holds(&mut self, ask: query::Query, ahead: usize) -> Option<u16> {
        let n = ask.channel()?;
        let row = slot::Slot::open(&mut self.slots, n.at).filter(|row| row.life == n.life)?;
        let is_held = match ask {
            _ if row.is_busy() => true,
            query::Query::Send(..) => false,
            query::Query::Publish(_, must)
                if self.blocked || !row.active || must && row.confirms.must.is_some() =>
            {
                true
            }
            _ => self.held.iter().take(ahead).any(|held| held.0 == n.at),
        };
        is_held.then_some(n.at)
    }

    fn begin(
        &mut self,
        tag: desk::Tag<'d, query::Amqp>,
        desk: &mut desk::Desk<'d, query::Amqp>,
        out: &mut queue::Space<'_>,
        now: timer::Tick,
    ) -> Result<Option<Go>, crate::Error> {
        use crate::wire::Frame;
        let ask = self.asks[usize::from(tag.number())];
        let place = match ask {
            query::Query::Login => {
                tag.done(desk, Ok(Some(self.limits.clone())));
                return Ok(None);
            }
            query::Query::Close => {
                self.quit(now);
                Place::Close
            }
            query::Query::Open(n) => {
                let at = usize::from(n.at);
                if self.slots.len() <= at {
                    self.slots.resize_with(at + 1, slot::Slot::default);
                }
                self.shut(desk, out, n.at, None)?;
                if let slot::Slot::Shut { next, .. } = &mut self.slots[at] {
                    if let Some((_, old)) = next.replace((n.life, tag)) {
                        old.done(desk, Err(crate::Error::Stale(n.at)));
                    }
                    return Ok(None);
                }
                Place::Open(n)
            }
            query::Query::Shut(n)
            | query::Query::Call(n, ..)
            | query::Query::Consume(n, ..)
            | query::Query::Get(n, ..)
            | query::Query::Send(n, ..)
            | query::Query::Publish(n, _) => {
                let row = slot::Slot::open(&mut self.slots, n.at);
                let Some(row) = row.filter(|row| row.life == n.life) else {
                    tag.done(desk, Err(crate::Error::Stale(n.at)));
                    return Ok(None);
                };
                match ask {
                    query::Query::Shut(_) => {
                        self.shut(desk, out, n.at, Some(tag))?;
                        return Ok(None);
                    }
                    query::Query::Send(_, id, how) => {
                        row.settle(out, n.at, id, how)?;
                        tag.done(desk, Ok(None));
                        return Ok(None);
                    }
                    query::Query::Publish(_, must) => row.confirms.count(n.at, must)?,
                    query::Query::Call(_, id, _) => {
                        if id == confirm::SelectOk::ID {
                            row.confirms.select();
                        }
                        Place::Call(n.at, id)
                    }
                    query::Query::Get(..) => Place::Call(n.at, basic::GetOk::ID),
                    _ => Place::Call(n.at, basic::QosOk::ID),
                }
            }
        };
        self.writing = Some((tag, place));
        self.write(desk, out)
    }

    pub(super) fn write(
        &mut self,
        desk: &mut desk::Desk<'d, query::Amqp>,
        out: &mut queue::Space<'_>,
    ) -> Result<Option<Go>, crate::Error> {
        let Some((tag, place)) = &self.writing else {
            return Ok(None);
        };
        let mut order = tag.open(desk);
        if matches!(place, Place::Own | Place::Confirm(..)) && order.is_left() {
            use dope_manifold::desk::Miss;
            return Err(crate::Fault::Miss(Miss::Lost).into());
        }
        let bytes = order.bytes();
        let n = bytes.len().min(out.spare());
        if out.put(&bytes[..n]).is_err() {
            return Ok(Some(Go::Again));
        }
        order.taken(n);
        if !order.is_fin() {
            return Ok(Some(if order.bytes().is_empty() {
                Go::Wait
            } else {
                Go::Again
            }));
        }
        let Some((tag, place)) = self.writing.take() else {
            return Ok(None);
        };
        match place {
            Place::Own => tag.done(desk, Ok(None)),
            Place::Open(n) => {
                self.slots[usize::from(n.at)] = slot::Slot::Opening(n.life, tag);
            }
            Place::Call(at, id) => {
                let row = slot::Slot::open(&mut self.slots, at).ok_or(MISSING)?;
                row.calls.push_back((tag, id));
            }
            Place::Confirm(at, serial) => {
                use crate::lane::confirms::Wait;
                let row = slot::Slot::open(&mut self.slots, at).ok_or(MISSING)?;
                row.confirms.waits.push_back(Wait {
                    tag: Some(tag),
                    serial,
                });
            }
            Place::Close => {
                if let End::Close(waits, _) = &mut self.end {
                    *waits = Some(tag);
                }
            }
        }
        Ok(None)
    }
}
