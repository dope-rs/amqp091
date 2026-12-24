use crate::{
    conn,
    lane::{limits, query},
};
use dope::queue;
use dope_fiber::ask::{self, flow, hold, part};
use o3::proof::width;
use std::num;

const PREFETCH: num::NonZeroU16 = <num::NonZeroU16 as width::Given<256>>::GIVEN;

/// what to consume and how much at once
pub struct Consume<'a> {
    pub queue: &'a str,
    /// chosen by the broker if empty
    pub consumer_tag: &'a str,
    /// messages that the broker sends ahead of their `ack`
    pub prefetch: num::NonZeroU16,
    /// a longer body comes as `Err(Long)`; `Consume::most` says how long it may be
    pub longest: u32,
    pub no_local: bool,
    pub exclusive: bool,
    pub arguments: crate::Table<'a>,
}

impl Consume<'_> {
    /// the longest body that there is space for, `prefetch` of them at once
    ///
    /// ```
    /// use amqp091::Consume;
    /// use std::num::NonZeroU16;
    ///
    /// let most = |count| NonZeroU16::new(count).and_then(Consume::most);
    /// assert_eq!(most(1_000), Some(4_228_567));
    /// assert_eq!(most(u16::MAX), None);
    /// ```
    pub const fn most(prefetch: num::NonZeroU16) -> Option<u32> {
        // one more for the `consume-ok`
        ((u32::MAX - query::HEADS) / prefetch.get() as u32).checked_sub(query::HEADS)
    }

    /// the space for all that the broker may send ahead
    pub(super) fn space(&self) -> Result<u32, crate::Error> {
        match Self::most(self.prefetch) {
            Some(most) if self.longest <= most => {
                let one = self.longest + query::HEADS;
                Ok(one * u32::from(self.prefetch.get()) + query::HEADS)
            }
            most => Err(crate::Error::Long {
                need: self.longest as usize,
                most: most.unwrap_or(0) as usize,
            }),
        }
    }

    pub(super) fn stream(self, at: u16) -> Result<Stream, crate::Error> {
        use crate::{
            basic::{Consume, Qos},
            wire::{FRAME, Head},
        };
        use o3::data::bytes::write::Window;
        let mut buf = vec![0; FRAME];
        let mut out = Window::new(&mut buf);
        let credit = Qos {
            prefetch_count: self.prefetch.get(),
            ..Default::default()
        };
        Head::write(at, credit, &mut out)?;
        let consume = Consume {
            queue: self.queue,
            consumer_tag: self.consumer_tag,
            no_local: self.no_local,
            no_ack: false,
            exclusive: self.exclusive,
            arguments: self.arguments,
        };
        Head::write(at, consume, &mut out)?;
        let count = out.count();
        buf.truncate(count);
        Ok(Stream(buf.into()))
    }
}

impl Default for Consume<'_> {
    fn default() -> Self {
        Self {
            queue: "",
            consumer_tag: "",
            prefetch: PREFETCH,
            longest: 64 << 10,
            no_local: false,
            exclusive: false,
            arguments: crate::Table::default(),
        }
    }
}

pub(super) struct Stream(Box<[u8]>);

impl ask::Note<crate::Error> for Stream {
    fn note(&self, _: usize, space: &mut queue::Space<'_>) -> Result<Option<usize>, crate::Error> {
        use o3::data::bytes::write::Scribe as _;
        let mut out = space.lend().window();
        out.put(&*self.0)?;
        out.keep();
        Ok(None)
    }
}

impl flow::Piece<query::Amqp> for Stream {
    type Up = ask::Noted;
    type View<'l> = &'l [u8];
    type Owned = String;
    type Error = crate::Error;

    fn size(bytes: &[u8]) -> Result<Option<usize>, crate::Error> {
        use crate::wire::piece;
        Ok(piece(bytes))
    }

    fn view(bytes: &[u8]) -> Result<&[u8], crate::Error> {
        Ok(bytes)
    }

    fn to_owned(v: &[u8]) -> Result<String, crate::Error> {
        use crate::{basic::ConsumeOk, conn::call::fields};
        let begun = ConsumeOk::read(fields(v)?)?;
        Ok(begun.consumer_tag.to_owned())
    }

    fn end(
        reply: Result<Option<limits::Limits>, crate::Error>,
        rest: &[u8],
    ) -> Result<(), crate::Error> {
        use crate::field::end;
        reply?;
        end(rest)
    }
}

/// a channel that receives messages
pub struct Consumer<'c> {
    pub(super) flow: flow::Flow<query::Amqp, Stream, hold::On<'c>>,
    pub(super) channel: crate::Channel<'c>,
    pub(super) tag: String,
}

impl<'c> Consumer<'c> {
    pub fn tag(&self) -> &str {
        &self.tag
    }

    /// waits until `next` has a message or an end
    pub fn ready(&mut self) -> impl dope_fiber::Op<Output = Result<(), crate::Error>> {
        self.flow.ready()
    }

    /// `None` if the broker cancelled the consumer, as when its queue is deleted
    pub fn next<'a>(
        &'a mut self,
    ) -> conn::Next<
        'c,
        impl for<'l> part::Try<Good<'l> = Option<&'l [u8]>, Bad = crate::Error> + Unpin + use<'a, 'c>,
    > {
        conn::Next {
            ask: self.flow.next(),
            conn: self.channel.conn,
            number: self.channel.number,
        }
    }

    /// closes the channel; unacknowledged messages go back to the queue
    pub fn close(self) -> impl dope_fiber::Op<Output = Result<(), crate::Error>> {
        use dope_fiber::{ask::part::Safe, block};
        Safe(block! {
            let Self {
                flow: _flow,
                channel,
                ..
            } = self;
            channel.close().await
        })
    }
}
