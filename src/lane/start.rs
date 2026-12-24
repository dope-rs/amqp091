use crate::{
    connection,
    lane::{limits, own},
    wire,
};
use dope::queue;
use dope_manifold::io;

pub(super) enum Start {
    Send,
    Greet,
    Tune,
    Open,
    Ready,
}

impl Start {
    pub(super) fn drive(
        &mut self,
        own: &own::Own,
        limits: &mut limits::Limits,
        input: &mut io::Input<'_>,
        out: &mut queue::Space<'_>,
        ended: bool,
    ) -> Result<bool, crate::Error> {
        use crate::wire::Frame;
        if matches!(self, Self::Send) {
            out.put(b"AMQP\0\0\x09\x01")
                .map_err(|_full| crate::Error::Broken("no header space"))?;
            *self = Self::Greet;
        }
        loop {
            use crate::wire::Head;
            let Some(head) = Head::read(input.bytes(), limits.frame)? else {
                break;
            };
            if head.channel != 0 || head.kind != 1 {
                return Err(crate::Error::Broken("expected connection method"));
            }
            let Some(bytes) = input.take(head.size + 8) else {
                break;
            };
            let (id, fields) = wire::method(bytes)?;
            match (&*self, id) {
                (_, connection::Close::ID) => {
                    let m = connection::Close::read(fields)?;
                    use crate::connection::CloseOk;
                    let mut last = out.lend().window();
                    Head::write(0, CloseOk {}, &mut last)?;
                    last.keep();
                    return Err(crate::Error::Closed {
                        code: m.reply_code,
                        text: own.told(m.reply_text),
                        class: m.class_id,
                        method: m.method_id,
                    });
                }
                (Self::Greet, connection::Start::ID) => {
                    let m = connection::Start::read(fields)?;
                    if (m.version_major, m.version_minor) != (0, 9) {
                        return Err(crate::Error::Broken("expected AMQP 0-9-1"));
                    }
                    if !m.mechanisms.split(|&b| b == b' ').any(|s| s == b"PLAIN") {
                        return Err(crate::Error::Broken("PLAIN is unavailable"));
                    }
                    if !m.locales.split(|&b| b == b' ').any(|s| s == b"en_US") {
                        return Err(crate::Error::Broken("en_US is unavailable"));
                    }
                    out.put(&own.hello)
                        .map_err(|_full| crate::Error::Broken("no login space"))?;
                    *self = Self::Tune;
                }
                (Self::Tune, connection::Tune::ID) => {
                    let m = connection::Tune::read(fields)?;
                    if m.frame_max != 0 {
                        if m.frame_max < 4096 {
                            return Err(crate::Error::Broken("frame_max below 4096"));
                        }
                        limits.frame = limits.frame.min(m.frame_max as usize);
                    }
                    if m.channel_max != 0 {
                        limits.channels = m.channel_max;
                    }
                    limits.beat = if own.beat == 0 || m.heartbeat == 0 {
                        own.beat.max(m.heartbeat)
                    } else {
                        own.beat.min(m.heartbeat)
                    };
                    let mut next = out.lend().window();
                    let tune = connection::TuneOk {
                        channel_max: m.channel_max,
                        frame_max: limits.frame as u32,
                        heartbeat: limits.beat,
                    };
                    Head::write(0, tune, &mut next)?;
                    let open = connection::Open {
                        virtual_host: &own.vhost,
                    };
                    Head::write(0, open, &mut next)?;
                    next.keep();
                    *self = Self::Open;
                }
                (Self::Open, connection::OpenOk::ID) => {
                    connection::OpenOk::read(fields)?;
                    *self = Self::Ready;
                    return Ok(true);
                }
                _ => return Err(crate::Error::Broken("unexpected login method")),
            }
        }
        if ended {
            return Err(crate::Error::Broken("socket closed during login"));
        }
        Ok(false)
    }
}
