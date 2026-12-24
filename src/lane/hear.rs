use crate::{
    basic, channel, connection,
    lane::{query, row, talk},
    wire,
};
use dope::queue;
use dope_manifold::{desk, io, log};

const BEAT: &[u8] = &[8, 0, 0, 0, 0, 0, 0, 206];

#[derive(Clone, Copy)]
pub(super) enum Read {
    Head,
    Frame(wire::Head),
    Content(wire::Head, (u16, u16)),
    Prefix(u16, usize, usize, row::Body),
    Body(u16, usize, bool),
}

pub(super) struct Hear<'a, 'd>(pub &'a mut talk::Talk<'d>);

impl<'d> Hear<'_, 'd> {
    pub(super) fn beat(out: &mut queue::Space<'_>) -> Result<(), queue::Full> {
        out.put(BEAT)
    }

    pub(super) fn run<L: log::Log>(
        self,
        desk: &mut desk::Desk<'d, query::Amqp>,
        input: &mut io::Input<'_>,
        out: &mut queue::Space<'_>,
    ) -> Result<talk::Go, crate::Error> {
        use crate::wire::Frame;
        let Self(line) = self;
        while !input.is_empty() {
            use crate::{
                basic::Return,
                lane::{
                    row::Whose,
                    slot::Slot,
                    talk::{WRONG, send},
                },
            };
            let h = match line.read {
                Read::Head => {
                    let Some(h) = wire::Head::read(input.bytes(), line.limits.frame)? else {
                        break;
                    };
                    line.read = Read::Frame(h);
                    h
                }
                Read::Frame(h) => h,
                Read::Content(h, id) => {
                    use crate::wire::length;
                    let (method, at) = (h.size + 8, h.channel);
                    let Some(r) = Slot::open(&mut line.slots, at) else {
                        input.take(method);
                        line.read = Read::Head;
                        continue;
                    };
                    let bytes = &input.bytes()[method..];
                    let Some(header) = wire::Head::read(bytes, line.limits.frame)? else {
                        break;
                    };
                    if header.kind != 2 || header.channel != at {
                        return Err(WRONG);
                    }
                    let Some(fields) = bytes.get(..header.size + 8) else {
                        break;
                    };
                    let mut left = length(fields)?;
                    let (whose, longest) = match id {
                        basic::GetOk::ID
                            if matches!(r.calls.front(), Some((_, basic::GetOk::ID))) =>
                        {
                            use crate::{Field, lane::query::LONGEST};
                            let id = u64::read(&mut &input.bytes()[11..method - 1])?;
                            (Whose::Get(id), LONGEST)
                        }
                        basic::Deliver::ID => match r.flow {
                            Some((_, longest)) => (Whose::Flow, longest),
                            None => (Whose::Lost, u32::MAX),
                        },
                        Return::ID => (Whose::Lost, u32::MAX),
                        _ => return Err(WRONG),
                    };
                    let mut prefix = method + fields.len();
                    let mut need = prefix;
                    if left > longest as usize {
                        use crate::wire::CUT;
                        let size = (left as u64 | CUT).to_be_bytes();
                        input.get_mut()[method + 11..method + 19].copy_from_slice(&size);
                    } else if left != 0 {
                        need += left + 8;
                        if left <= line.limits.frame - 8
                            && let Some(frame) = input.bytes().get(prefix..need)
                            && frame.last() == Some(&0xce)
                            && frame.starts_with(&wire::prefix(3, at, left)?)
                        {
                            prefix = need;
                            left = 0;
                        }
                    }
                    line.read = Read::Prefix(
                        at,
                        prefix,
                        need,
                        row::Body {
                            whose,
                            left,
                            first: true,
                        },
                    );
                    continue;
                }
                Read::Prefix(at, len, need, body) => {
                    let Some(r) = Slot::open(&mut line.slots, at) else {
                        input.take(len);
                        line.read = Read::Head;
                        continue;
                    };
                    let is_kept = need != len;
                    if let (Whose::Get(_), false) = (body.whose, is_kept)
                        && out.spare() < 21
                    {
                        return Ok(talk::Go::Again);
                    }
                    if let Some(tag) = r.owner(body.whose) {
                        let mut order = tag.open(desk);
                        if need > order.credit() as usize {
                            return Err(WRONG);
                        }
                        if order.part(input, len).is_err() {
                            return Ok(talk::Go::Wait);
                        }
                    } else {
                        input.take(len);
                    }
                    if body.left != 0 {
                        let whose = if is_kept { body.whose } else { Whose::Lost };
                        r.body = Some(row::Body { whose, ..body });
                    }
                    if let (Whose::Get(id), false) = (body.whose, is_kept) {
                        line.got(desk, out, at, id)?;
                    }
                    line.read = Read::Head;
                    continue;
                }
                Read::Body(at, left, last) => {
                    let mut open = Slot::open(&mut line.slots, at);
                    let n = left.min(input.bytes().len());
                    if n == left && input.bytes()[n - 1] != 0xce {
                        return Err(crate::Error::Broken("bad body end"));
                    }
                    let part = n - usize::from(n == left && !last);
                    let body = open.as_ref().and_then(|r| r.body);
                    let whose = body.map_or(Whose::Lost, |body| body.whose);
                    let is_end = n == left && last;
                    if let (Whose::Get(_), true) = (whose, is_end)
                        && out.spare() < 21
                    {
                        return Ok(talk::Go::Again);
                    }
                    if let Some(tag) = open.as_ref().and_then(|r| r.owner(whose)) {
                        if tag.open(desk).part(input, part).is_err() {
                            return Ok(talk::Go::Wait);
                        }
                    } else {
                        input.take(part);
                    }
                    if n < left {
                        line.read = Read::Body(at, left - n, last);
                        break;
                    }
                    if !last {
                        input.take(1);
                    } else if let Some(r) = &mut open {
                        r.body = None;
                        if let Whose::Get(id) = whose {
                            line.got(desk, out, at, id)?;
                        }
                    }
                    line.read = Read::Head;
                    continue;
                }
            };
            let len = h.size + 8;
            let at = h.channel;
            if h.kind == 8 {
                let Some(beat) = input.take(8) else { break };
                if beat != BEAT {
                    return Err(WRONG);
                }
                line.read = Read::Head;
                continue;
            }
            let open = if at == 0 {
                None
            } else {
                let Some(r) = Slot::open(&mut line.slots, at) else {
                    let Some(frame) = input.bytes().get(..len) else {
                        break;
                    };
                    if frame.last() != Some(&0xce) {
                        return Err(WRONG);
                    }
                    if h.kind == 1 {
                        if out.spare() < 13 {
                            return Ok(talk::Go::Again);
                        }
                        line.past::<L>(desk, out, at, frame)?;
                    } else if line.slots.len() <= usize::from(at) {
                        return Err(WRONG);
                    }
                    input.take(len);
                    line.read = Read::Head;
                    if let Some(step) = line.write(desk, out)? {
                        return Ok(step);
                    }
                    continue;
                };
                if let Some(b) = &mut r.body {
                    if h.kind != 3 || h.size > b.left {
                        return Err(WRONG);
                    }
                    b.left -= h.size;
                    let mut count = h.size + 1;
                    if b.first {
                        count += 7;
                        b.first = false;
                    } else {
                        input.take(7);
                    }
                    line.read = Read::Body(at, count, b.left == 0);
                    continue;
                }
                Some(r)
            };
            if h.kind != 1 {
                return Err(WRONG);
            }
            let Some(frame) = input.bytes().get(..len) else {
                break;
            };
            let (id, fields) = wire::method(frame)?;
            if out.spare()
                < match id {
                    basic::Cancel::ID => len,
                    _ => 13,
                }
            {
                return Ok(talk::Go::Again);
            }
            let Some(r) = open else {
                use crate::lane::talk::End;
                match id {
                    connection::Close::ID => {
                        let m = connection::Close::read(fields)?;
                        line.limits.batch.end();
                        line.limits
                            .batch
                            .closed
                            .set(m.reply_code)
                            .map_err(|_code| WRONG)?;
                        L::error(format_args!(
                            "AMQP connection closed ({}): {}",
                            m.reply_code,
                            desk.own.told(m.reply_text)
                        ));
                        send(out, 0, connection::CloseOk {})?;
                        use crate::Fault;
                        line.end = End::Fail(Fault::Closed(m.reply_code));
                    }
                    connection::CloseOk::ID => {
                        use std::mem::replace;
                        connection::CloseOk::read(fields)?;
                        let End::Close(tag, _) = replace(&mut line.end, End::Over) else {
                            return Err(WRONG);
                        };
                        if let Some(tag) = tag {
                            tag.done(desk, Ok(None));
                        }
                    }
                    connection::Blocked::ID => {
                        let m = connection::Blocked::read(fields)?;
                        L::warn(format_args!("AMQP blocked: {}", desk.own.told(m.reason)));
                        line.blocked = true;
                    }
                    connection::Unblocked::ID => {
                        connection::Unblocked::read(fields)?;
                        L::info(format_args!("AMQP unblocked"));
                        line.blocked = false;
                    }
                    _ => return Err(WRONG),
                }
                input.take(len);
                line.read = Read::Head;
                if matches!(line.end, End::Over | End::Fail(_)) {
                    break;
                }
                continue;
            };
            match id {
                channel::Flow::ID => {
                    r.active = channel::Flow::read(fields)?.active;
                    send(out, at, channel::FlowOk { active: r.active })?;
                }
                channel::Close::ID => {
                    use std::mem::take;
                    let m = channel::Close::read(fields)?;
                    let code = m.reply_code;
                    r.refuse::<L>(desk, at, &m);
                    let slot = &mut line.slots[usize::from(at)];
                    if let Slot::Open(row) = take(slot) {
                        row.end(desk, &line.asks, &line.limits.batch, at, code);
                    }
                    send(out, at, channel::CloseOk {})?;
                }
                basic::Cancel::ID => {
                    let m = basic::Cancel::read(fields)?;
                    if fields.last() == Some(&0) {
                        use crate::basic::CancelOk;
                        let over = CancelOk {
                            consumer_tag: m.consumer_tag,
                        };
                        send(out, at, over)?;
                    }
                    if let Some(tag) = r.stop(&line.limits.batch, at) {
                        tag.done(desk, Ok(None));
                    }
                }
                basic::Ack::ID => {
                    let m = basic::Ack::read(fields)?;
                    r.confirms.answer(desk, m.delivery_tag, m.multiple, false)?;
                }
                basic::Nack::ID => {
                    let m = basic::Nack::read(fields)?;
                    r.confirms.answer(desk, m.delivery_tag, m.multiple, true)?;
                }
                Return::ID | basic::Deliver::ID | basic::GetOk::ID => {
                    if id == Return::ID {
                        r.confirms.returned::<L>(desk, Return::read(fields)?);
                    }
                    line.read = Read::Content(h, id);
                    continue;
                }
                _ => {
                    use crate::{confirm::SelectOk, lane::query::Query};
                    let (tag, want) = r.calls.front_mut().ok_or(WRONG)?;
                    let ask = line.asks[usize::from(tag.number())];
                    if *want == basic::GetOk::ID && id == basic::GetEmpty::ID {
                        basic::GetEmpty::read(fields)?;
                        let (tag, _) = r.calls.pop_front().ok_or(WRONG)?;
                        tag.done(desk, Ok(None));
                    } else if id != *want {
                        return Err(WRONG);
                    } else if id == basic::QosOk::ID && matches!(ask, Query::Consume(..)) {
                        basic::QosOk::read(fields)?;
                        *want = basic::ConsumeOk::ID;
                    } else {
                        let mut order = tag.open(desk);
                        let most = order.credit() as usize;
                        if len > most {
                            let (tag, _) = r.calls.pop_front().ok_or(WRONG)?;
                            tag.done(desk, Err(crate::Error::Long { need: len, most }));
                        } else {
                            if order.part(input, len).is_err() {
                                return Ok(talk::Go::Wait);
                            }
                            let (tag, _) = r.calls.pop_front().ok_or(WRONG)?;
                            if let Query::Consume(_, _, longest) = ask {
                                line.limits.batch.start(at, r.life);
                                r.flow = Some((tag, longest));
                            } else {
                                if id == SelectOk::ID {
                                    r.confirms.begin();
                                }
                                tag.done(desk, Ok(None));
                            }
                            line.read = Read::Head;
                            continue;
                        }
                    }
                }
            }
            input.take(len);
            line.read = Read::Head;
        }
        Ok(talk::Go::Read)
    }
}
