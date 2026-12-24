use crate::wire;
use dope::timer;
use dope_manifold::{
    conn, desk,
    io::{self, layer},
};
use std::{marker, ops};

mod confirms;
pub(crate) mod fault;
mod hear;
pub(crate) mod limits;
pub(crate) mod own;
pub(crate) mod query;
mod refusal;
mod row;
mod slot;
mod start;
mod talk;

pub struct Lane<'d, H, I, T> {
    host: marker::PhantomData<fn(&mut H, I, T)>,
    start: start::Start,
    talk: talk::Talk<'d>,
    heard: Option<timer::Tick>,
    unread: usize,
    said: Option<timer::Tick>,
}

impl<'d, H, I, T: layer::Client> conn::Kind<'d> for Lane<'d, H, I, T>
where
    H: layer::Lend<'d, query::Amqp, T, I>,
{
    type Protocol = T::Wire<'d, query::Amqp, Self>;
    type Intake = conn::Own<64>;
    type Door = desk::Dial<'d, query::Amqp, I>;
    type Pace = Self;
    const BESIDE: bool = true;
}

impl<H, I, T> io::Pace for Lane<'_, H, I, T> {
    const WAIT: timer::Span = timer::Span::NEVER;
    const SHUT: Option<timer::Span> = None;
    const UNITS: u32 = 1;
}

impl<'d, H, I, T: layer::Client> layer::Secure<'d, T::Side> for Lane<'d, H, I, T>
where
    H: layer::Lend<'d, query::Amqp, T, I>,
{
    fn tls(host: &mut H, _: &mut Self::Hold, _: u8) -> Option<T::Side> {
        host.side()
    }
}

impl<'d, H, I, T: layer::Client> desk::Carry<'d, query::Amqp> for Lane<'d, H, I, T>
where
    H: layer::Lend<'d, query::Amqp, T, I>,
{
    fn blame(cause: io::Cause<&crate::Error>) -> crate::Fault {
        use dope_manifold::desk::Miss;
        match cause {
            io::Cause::Native(code) => Miss::Refused(code).into(),
            io::Cause::Late => crate::Fault::Late,
            io::Cause::Protocol(crate::Error::Fault(f)) => *f,
            io::Cause::Protocol(crate::Error::Broken(reason)) => crate::Fault::Broken(reason),
            io::Cause::Protocol(_) | io::Cause::Full => crate::Fault::Broken("invalid frame"),
            _ => Miss::Lost.into(),
        }
    }
}

impl<'d, H, I, T: layer::Client> io::Protocol<'d> for Lane<'d, H, I, T>
where
    H: layer::Lend<'d, query::Amqp, T, I>,
{
    type Host = H;
    type Hold = desk::Lane<'d, query::Amqp>;
    type Work = ();
    type Load = &'d [u8];
    type Error = crate::Error;
    const RX: usize = 2 * wire::FRAME;
    const TX: usize = wire::FRAME;
    const DUPLEX: bool = true;
    const FIRST: bool = true;

    fn open(_: &mut H, _: &mut Self::Hold, _: io::Origin<'_>) -> Self {
        Self {
            host: marker::PhantomData,
            start: start::Start::Send,
            talk: talk::Talk::new(),
            heard: None,
            unread: 0,
            said: None,
        }
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn {
            hold,
            host,
            io: wire,
            ..
        }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, crate::Error> {
        use crate::lane::talk::{End, Go};
        use dope::timer::Due;
        use dope_manifold::io::Step;
        let desk = host.desk();
        self.talk.limits.batch.awake.set(None);
        let now = wire.seen.now;
        if let End::Fail(f) = self.talk.end {
            return Err(f.into());
        }
        let (input, mut out) = (&mut wire.input, wire.out.space());
        if !matches!(self.start, start::Start::Ready) {
            let limits = &mut self.talk.limits;
            let ended = wire.seen.ended;
            match self.start.drive(&desk.own, limits, input, &mut out, ended) {
                Ok(false) => return Ok(Step::Read.into()),
                Err(reason) => {
                    let close = matches!(reason, crate::Error::Closed { .. });
                    let fault = desk.own.deny(reason);
                    if close {
                        self.talk.end = End::Fail(fault);
                        return Ok(Step::Spent.into());
                    }
                    return Err(fault.into());
                }
                Ok(true) => {
                    self.heard = Some(now);
                    self.said = Some(now);
                }
            }
        }
        let before = out.spare();
        if input.bytes().len() > self.unread {
            self.heard = Some(now);
        }
        let wake = wire.seen.wake();
        let go = self
            .talk
            .drive::<H::Log>(desk, hold, wake, now, input, &mut out)?;
        self.unread = input.bytes().len();
        if self.unread != 0 && !matches!(go, Go::Read) {
            self.heard = Some(now);
        }
        if before != out.spare() {
            self.said = Some(now);
        }
        let beat = u64::from(self.talk.limits.beat);
        let until = match self.talk.end {
            End::Fail(_) => return Ok(Step::Spent.into()),
            End::Over => return Ok(Step::Close.into()),
            End::Close(_, due) if due.is_past(now) => return Ok(Step::Close.into()),
            End::Close(_, due) => due,
            End::Live if beat == 0 => Due::NONE,
            End::Live => {
                let heard = self.heard.unwrap_or(now);
                let silence = heard.after(timer::Span::ms(beat * 2000));
                if silence.is_past(now) {
                    return Err(crate::Fault::Silent.into());
                }
                let half = timer::Span::ms(beat * 500);
                let next = self.said.unwrap_or(now).after(half);
                if self.talk.writing.is_some() {
                    silence
                } else if next.is_past(now) {
                    use crate::lane::hear::Hear;
                    if Hear::beat(&mut out).is_err() {
                        return Ok(wire.out.tide().full().by(silence));
                    }
                    self.said = Some(now);
                    silence.min(now.after(half))
                } else {
                    silence.min(next)
                }
            }
        };
        let step = match go {
            Go::Read => Step::Read,
            Go::Wait => Step::Wait,
            Go::Again => wire.out.tide().full(),
        };
        Ok(step.by(until))
    }

    fn late(&mut self, _: Option<&mut ()>) -> ops::ControlFlow<()> {
        match self.start {
            start::Start::Ready => ops::ControlFlow::Continue(()),
            _ => ops::ControlFlow::Break(()),
        }
    }

    fn end(self, _: &mut H, _: io::Cause<Self::Error>) {
        self.talk.limits.batch.end();
    }
}
