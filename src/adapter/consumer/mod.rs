use std::{cell::Cell, marker, mem::size_of, ops, ptr, task};

use dope::core::driver::schedule::ready::wake::{self, fanout};
use dope_fiber::task::{Fiber, context::PollCall};
use o3::base::cell::region;
use o3::depot::arena::pool;

mod delivery;
mod error;
mod recv;
mod settle;

pub use delivery::Delivery;
pub use error::Error;
use o3::mem;
use o3::mem::lease::Open;
pub use recv::Recv;
pub use settle::Settle;

use crate::adapter::channel::receipt::Receipt;
use crate::adapter::{Gate, channel, conn};
use crate::failure::{self, wire::Fault};
use crate::message::ack;
use crate::protocol::wire::text::resident;
use crate::protocol::{
    self,
    method::{Finish, queue},
};
use crate::service::{self, cancel};
use crate::state::channel::cancel::lanes;
use crate::state::channel::consumer;

pub struct Consumer<'o, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, const ID: u8, M = ack::Manual> {
    core: &'o service::Domain<'r, 'c, 'b, 'd, ID>,
    channel: channel::Lease<'c, 'd, ID>,
    key: mem::raw::Storage<Key<'o, 'd, ID>>,
    ready: Option<conn::Ready<'d, ID>>,
    tag: resident::Short<'b, 'd>,
    mode: marker::PhantomData<fn() -> M>,
}

impl<'o, 'r, 'c, 'b, 'd, const ID: u8, M: Mode> Consumer<'o, 'r, 'c, 'b, 'd, ID, M> {
    pub fn channel_id(&self) -> u16 {
        self.channel.id()
    }

    pub fn tag(&self) -> &str {
        self.tag.as_ref()
    }

    pub fn snapshot(
        &self,
    ) -> impl Fiber<'d, Output = Result<Snapshot<'b, 'd>, failure::Runtime<'c, 'b, 'd, ID>>> + '_
    {
        Read {
            consumer: self,
            wait: fanout::Registration::new(),
        }
    }

    pub fn recv(&mut self) -> Recv<'_, 'o, 'r, 'c, 'b, 'd, ID, M> {
        Recv::new(self)
    }

    pub fn poll_state(
        &self,
        access: &mut region::Token<region::Identity<'d>>,
        wait: &mut fanout::Registration<'o, 'd>,
        wake: wake::Address<'d>,
    ) -> task::Poll<Result<Option<Snapshot<'b, 'd>>, failure::Runtime<'c, 'b, 'd, ID>>> {
        let Some(key) = self.key.get() else {
            return task::Poll::Ready(Ok(None));
        };
        let watch = conn::Observe { core: self.core };
        let ready = task::ready!(watch.poll_ready(access, wait, wake))?;
        let state = match Gate::new(self.core, ready).with(access) {
            service::EpochAccess::Live(state) => state,
            service::EpochAccess::Terminal(cause) => {
                return task::Poll::Ready(Err(cause.branded()));
            }
            service::EpochAccess::Unknown => {
                return task::Poll::Ready(Err(failure::Runtime::from(failure::Error::Closed)));
            }
        };
        let Some(route) = state.routes.project(self.channel.raw()) else {
            return task::Poll::Ready(Ok(None));
        };
        let Some((record, queued)) = route.channel.consumers().snapshot(key.raw()) else {
            return task::Poll::Ready(Ok(None));
        };
        let queue = match route
            .topology
            .graph()
            .queue_entry(record.key(), record.name())
        {
            Some(entry) => entry.get().try_name(),
            None => record.try_name(),
        }
        .map_err(|error| failure::Runtime::from(failure::Error::Retain(error)))?;
        task::Poll::Ready(Ok(Some(Snapshot {
            generation: state.connection.lifecycle.generation(),
            buffered_deliveries: queued,
            queue,
        })))
    }
}

struct Read<'o, 'd, C> {
    consumer: C,
    wait: fanout::Registration<'o, 'd>,
}

impl<'o, 'c, 'b, 'd, const ID: u8, M: Mode> Fiber<'d>
    for Read<'o, 'd, &Consumer<'o, '_, 'c, 'b, 'd, ID, M>>
{
    type Output = Result<Snapshot<'b, 'd>, failure::Runtime<'c, 'b, 'd, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let this = this.get_mut();
        let wake = context.completion();
        let access = context.region_token();
        let state = task::ready!(this.consumer.poll_state(access, &mut this.wait, wake))?;
        task::Poll::Ready(state.ok_or_else(|| failure::Runtime::from(failure::Error::Closed)))
    }
}

/// The exact generation and channel authority observed when a delivery leaves
/// the shared consumer queue.
#[doc(hidden)]
pub struct Origin<'o, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, const ID: u8>(
    Receipt<'o, 'r, 'c, 'b, 'd, ID>,
);

pub struct Queued<'o, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, const ID: u8> {
    source: Receipt<'o, 'r, 'c, 'b, 'd, ID>,
    kind: ack::Disposition,
    receipt: pool::raw::Shared<'o, Cell<bool>>,
}

impl<'c, 'b, 'd, const ID: u8> Queued<'_, '_, 'c, 'b, 'd, ID> {
    pub fn written(self) -> impl Fiber<'d, Output = Result<Written, Error<'c, 'b, 'd, ID>>> {
        settle::Wait {
            queued: Some(self),
            wait: fanout::Registration::new(),
        }
    }
}

#[derive(Debug)]
pub struct Written(ack::Disposition);

impl Written {
    pub fn disposition(self) -> ack::Disposition {
        self.0
    }
}

pub struct Inspected<'o, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, const ID: u8> {
    reply: queue::DeclareOk<'b, 'd>,
    source: Receipt<'o, 'r, 'c, 'b, 'd, ID>,
}

impl<'o, 'r, 'c, 'b, 'd, const ID: u8>
    Finish<queue::DeclareOk<'b, 'd>, Receipt<'o, 'r, 'c, 'b, 'd, ID>>
    for Inspected<'o, 'r, 'c, 'b, 'd, ID>
{
    fn finish(
        reply: queue::DeclareOk<'b, 'd>,
        source: Receipt<'o, 'r, 'c, 'b, 'd, ID>,
    ) -> Result<Self, failure::Error> {
        Ok(Self { reply, source })
    }
}

impl<'b, 'd, const ID: u8> ops::Deref for Inspected<'_, '_, '_, 'b, 'd, ID> {
    type Target = queue::DeclareOk<'b, 'd>;

    fn deref(&self) -> &Self::Target {
        &self.reply
    }
}

impl<'o, 'r, 'c, 'b, 'd, const ID: u8> Inspected<'o, 'r, 'c, 'b, 'd, ID> {
    pub fn confirm(
        self,
        consumer: &Consumer<'o, 'r, 'c, 'b, 'd, ID>,
        ready: conn::Ready<'d, ID>,
    ) -> Result<Confirmed, failure::Runtime<'c, 'b, 'd, ID>> {
        if self.source.ready != ready
            || self.source.lease() != consumer.channel
            || !ptr::eq(self.source.core(), consumer.core)
        {
            return Err(failure::Error::Closed.into());
        }
        Ok(Confirmed(self.reply.message_count))
    }
}

#[derive(Debug)]
pub struct Confirmed<T = u32>(T);

impl Confirmed {
    pub fn messages(&self) -> u32 {
        self.0
    }
}

impl<const ID: u8> Finish<(), Receipt<'_, '_, '_, '_, '_, ID>> for Confirmed<()> {
    fn finish((): (), _: Receipt<'_, '_, '_, '_, '_, ID>) -> Result<Self, failure::Error> {
        Ok(Self(()))
    }
}

/// Selects the minimum delivery authority required by an ACK mode.
#[doc(hidden)]
pub trait Mode: ack::Mode {
    #[doc(hidden)]
    type Source<'o, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, const ID: u8>;

    #[doc(hidden)]
    fn bind<'o, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, const ID: u8>(
        origin: Origin<'o, 'r, 'c, 'b, 'd, ID>,
    ) -> Self::Source<'o, 'r, 'c, 'b, 'd, ID>;
}

impl Mode for ack::Auto {
    type Source<'o, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, const ID: u8> = ack::Auto;

    fn bind<'o, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, const ID: u8>(
        _: Origin<'o, 'r, 'c, 'b, 'd, ID>,
    ) -> Self::Source<'o, 'r, 'c, 'b, 'd, ID> {
        ack::Auto
    }
}

impl Mode for ack::Manual {
    type Source<'o, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, const ID: u8> = Origin<'o, 'r, 'c, 'b, 'd, ID>;

    fn bind<'o, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, const ID: u8>(
        origin: Origin<'o, 'r, 'c, 'b, 'd, ID>,
    ) -> Self::Source<'o, 'r, 'c, 'b, 'd, ID> {
        origin
    }
}

/// Coherent point-in-time state for one invariant-branded consumer.
#[derive(PartialEq, Eq)]
pub struct Snapshot<'b, 'd: 'b> {
    pub generation: u64,
    pub buffered_deliveries: u64,
    pub queue: resident::Short<'b, 'd>,
}

/// Invariant driver- and route-branded consumer key.
pub struct Key<'o, 'd: 'o, const ID: u8> {
    cancellation: mem::Lease<cancel::Ticket<'o, 'd, lanes::Consumer, ID>, Open>,
}

impl<'o, 'd, const ID: u8> Key<'o, 'd, ID> {
    pub(in crate::adapter) const fn from_cancel(
        ticket: cancel::Ticket<'o, 'd, lanes::Consumer, ID>,
    ) -> Self {
        Self {
            cancellation: mem::Lease::open(ticket, ()),
        }
    }

    pub(crate) fn raw(&self) -> consumer::Key {
        self.cancellation.sink().identity()
    }

    pub(super) fn complete(self) {
        let (ticket, ()) = self.cancellation.into_parts();
        ticket.complete();
    }
}

impl<'o, 'r, 'c, 'b, 'd, const ID: u8, M>
    Finish<protocol::Registration<'b, 'd, Key<'o, 'd, ID>>, Receipt<'o, 'r, 'c, 'b, 'd, ID>>
    for Consumer<'o, 'r, 'c, 'b, 'd, ID, M>
{
    fn finish(
        input: protocol::Registration<'b, 'd, Key<'o, 'd, ID>>,
        receipt: Receipt<'o, 'r, 'c, 'b, 'd, ID>,
    ) -> Result<Self, failure::Error> {
        match input {
            protocol::Registration::Registered(method, key) => Ok(Self {
                core: receipt.core(),
                channel: receipt.lease(),
                key: mem::raw::Storage::filled(key, ()),
                ready: Some(receipt.ready),
                tag: method.consumer_tag,
                mode: marker::PhantomData,
            }),
            protocol::Registration::Replayed => {
                use crate::failure::wire::Consumer;
                Err(failure::Error::Protocol(Fault::Consumer {
                    expected: Consumer::New,
                    actual: Consumer::Replay,
                }))
            }
        }
    }
}

const _: () = {
    assert!(size_of::<Option<conn::Ready<'static, 0>>>() == size_of::<conn::Ready<'static, 0>>());
    assert!(
        size_of::<Consumer<'static, 'static, 'static, 'static, 'static, 0>>()
            == 7 * size_of::<usize>() + size_of::<resident::Short<'static, 'static>>()
    );
    assert!(
        size_of::<Origin<'static, 'static, 'static, 'static, 'static, 0>>()
            == 4 * size_of::<usize>()
    );
    assert!(size_of::<Key<'static, 'static, 0>>() == 3 * size_of::<usize>());
};
