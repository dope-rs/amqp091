use o3::data::bytes::write::{self, Scribe as _};

mod frame;
mod method;
mod reply;

pub use frame::Frame;
pub use method::Method;
pub use reply::Reply;

/// the largest frame, with its 8 bytes of head and end
pub const FRAME: usize = 65536;
const END: u8 = 0xce;
/// set in the length of a body by the lane that has dropped it
pub(crate) const CUT: u64 = 1 << 63;

/// the first 7 bytes of a frame
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Head {
    /// 1 method, 2 header, 3 body, 8 heartbeat
    pub kind: u8,
    pub channel: u16,
    /// bytes between head and end
    pub size: usize,
}

impl Head {
    /// `None` if bytes are missing
    pub fn read(input: &[u8], most: usize) -> Result<Option<Self>, crate::Error> {
        let Some(&[kind, hi, lo, a, b, c, d]) = input.first_chunk() else {
            return Ok(None);
        };
        let channel = u16::from_be_bytes([hi, lo]);
        let size = u32::from_be_bytes([a, b, c, d]) as usize;
        if size + 8 > most {
            return Err(crate::Error::Long {
                need: size + 8,
                most,
            });
        }
        match kind {
            1 if size >= 4 => {}
            2 if channel != 0 && size >= 14 => {}
            3 if channel != 0 && size != 0 => {}
            8 if channel == 0 && size == 0 => {}
            _ => return Err(crate::Error::Broken("invalid frame header")),
        }
        Ok(Some(Head {
            kind,
            channel,
            size,
        }))
    }
}

pub(crate) fn method(frame: &[u8]) -> Result<((u16, u16), &[u8]), crate::Error> {
    let [_, _, _, _, _, _, _, a, b, c, d, fields @ .., END] = frame else {
        return Err(crate::Error::Broken("invalid method frame"));
    };
    Ok((
        (u16::from_be_bytes([*a, *b]), u16::from_be_bytes([*c, *d])),
        fields,
    ))
}

pub(crate) fn prefix(kind: u8, channel: u16, len: usize) -> Result<[u8; 7], crate::Error> {
    use crate::field::size;
    let [hi, lo] = channel.to_be_bytes();
    let [a, b, c, d] = size(len)?;
    Ok([kind, hi, lo, a, b, c, d])
}

impl Head {
    /// writes a whole method frame
    pub fn write<M: Frame>(
        channel: u16,
        method: M,
        out: &mut write::Window<'_>,
    ) -> Result<(), crate::Error> {
        let head = out.hold()?;
        let from = out.count();
        method.write(out)?;
        let [a, b, c, d, e, f, g] = prefix(1, channel, out.count() - from + 4)?;
        let [h, i] = M::ID.0.to_be_bytes();
        let [j, k] = M::ID.1.to_be_bytes();
        *head = [a, b, c, d, e, f, g, h, i, j, k];
        Ok(out.put([END])?)
    }
}

impl Parts {
    /// writes the header frame and the body in frames of at most `most` bytes
    pub fn write(
        channel: u16,
        props: &crate::Properties<'_>,
        body: &[u8],
        most: usize,
        out: &mut write::Window<'_>,
    ) -> Result<(), crate::Error> {
        header(channel, props, body.len(), most, out)?;
        for bytes in body.chunks(most - 8) {
            part(channel, bytes, out)?;
        }
        Ok(())
    }
}

pub(crate) fn header(
    channel: u16,
    props: &crate::Properties<'_>,
    size: usize,
    most: usize,
    out: &mut write::Window<'_>,
) -> Result<(), crate::Error> {
    let head = out.hold()?;
    let from = out.count();
    out.put(([0, 60, 0, 0], (size as u64).to_be_bytes()))?;
    props.write(out)?;
    let len = out.count() - from;
    if len + 8 > most {
        return Err(crate::Error::Long {
            need: len + 8,
            most,
        });
    }
    *head = prefix(2, channel, len)?;
    Ok(out.put([END])?)
}

pub(crate) fn part(
    channel: u16,
    bytes: &[u8],
    out: &mut write::Window<'_>,
) -> Result<(), crate::Error> {
    let start = prefix(3, channel, bytes.len())?;
    Ok(out.put((start, (bytes, [END])))?)
}

/// the frame lengths of a message, and the length of its body
#[derive(Debug, PartialEq, Eq)]
pub struct Parts {
    pub method: usize,
    pub header: usize,
    pub body: Result<usize, crate::Long>,
}

fn span(bytes: &[u8]) -> Option<usize> {
    let &[a, b, c, d] = bytes.get(3..)?.first_chunk()?;
    Some(u32::from_be_bytes([a, b, c, d]) as usize + 8)
}

pub(crate) fn landed(bytes: &[u8]) -> Option<Parts> {
    let method = span(bytes)?;
    let rest = bytes.get(method..)?;
    let header = span(rest)?;
    let size = u64::from_be_bytes(*rest.get(11..)?.first_chunk()?);
    let body = if size & CUT == 0 {
        Ok(size as usize)
    } else {
        Err(crate::Long(size ^ CUT))
    };
    Some(Parts {
        method,
        header,
        body,
    })
}

/// the length of the first message in `bytes`, or of a `consume-ok`
pub(crate) fn piece(bytes: &[u8]) -> Option<usize> {
    let n = if bytes.get(7..11) == Some(&[0, 60, 0, 21]) {
        span(bytes)?
    } else {
        let p = landed(bytes)?;
        p.method
            + p.header
            + match p.body {
                Ok(0) | Err(_) => 0,
                Ok(size) => size + 8,
            }
    };
    (n <= bytes.len()).then_some(n)
}

fn complete(input: &[u8], length: usize) -> Result<bool, crate::Error> {
    match input.get(length - 1) {
        Some(&END) => Ok(true),
        Some(_) => Err(crate::Error::Broken("invalid frame end")),
        None => Ok(false),
    }
}

pub(crate) fn length(header: &[u8]) -> Result<usize, crate::Error> {
    use crate::Field as _;
    let [_, _, _, _, _, _, _, 0, 60, 0, 0, fields @ .., END] = header else {
        return Err(crate::Error::Broken("invalid content header"));
    };
    match u64::read(&mut &*fields)? {
        size if size & CUT == 0 => Ok(size as usize),
        _ => Err(crate::Error::Broken("body length above 2^63")),
    }
}

impl Parts {
    /// a method, a header and a body whose frames are joined; `None` if bytes are missing
    pub fn read(input: &[u8]) -> Result<Option<Self>, crate::Error> {
        let Some(first) = Head::read(input, FRAME)? else {
            return Ok(None);
        };
        if first.kind != 1 || first.channel == 0 {
            return Err(crate::Error::Broken("expected a delivery method"));
        }
        let method = first.size + 8;
        if !complete(input, method)? {
            return Ok(None);
        }
        let rest = &input[method..];
        let Some(second) = Head::read(rest, FRAME)? else {
            return Ok(None);
        };
        if second.kind != 2 || second.channel != first.channel {
            return Err(crate::Error::Broken(
                "expected a content header on the same channel",
            ));
        }
        let header = second.size + 8;
        let Some(frame) = rest.get(..header) else {
            return Ok(None);
        };
        let body = length(frame)?;
        let most = isize::MAX as usize - method - header - 8;
        if body > most {
            return Err(crate::Error::Long { need: body, most });
        }
        if body != 0 {
            let rest = &rest[header..];
            let Some(third) = Head::read(rest, FRAME)? else {
                return Ok(None);
            };
            if third.kind != 3 || third.channel != first.channel || third.size > body {
                return Err(crate::Error::Broken("invalid body frame"));
            }
            if !complete(rest, body + 8)? {
                return Ok(None);
            }
        }
        Ok(Some(Parts {
            method,
            header,
            body: Ok(body),
        }))
    }
}
