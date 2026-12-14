use std::mem;

use dope_amqp091::adapter::Handle;
use dope_amqp091::adapter::channel::{Lease, Returned};
use dope_amqp091::adapter::conn::{self, Scope};
use dope_amqp091::failure;
use dope_amqp091::protocol::method::channel::{CloseRef, Flow};
use dope_amqp091::protocol::method::{Op, tx};
use dope_amqp091::protocol::wire::text::short;
use dope_fiber::task::Fiber;

use dope_amqp091::adapter::method;

mod sealed;
pub(crate) use sealed::open::Open;
pub mod basic;
pub mod confirm;
pub mod exchange;
pub mod queue;
mod waits;

pub struct Channel<'app, 'o: 'app, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, B: ?Sized, const ID: u8, A = ()>
{
    pub(super) handle: Handle<'app, 'o, 'r, 'c, 'b, 'd, B, ID>,
    pub(super) lease: Lease<'c, 'd, ID>,
    pub(super) access: A,
}

impl<'o, 'r, 'c, 'b, 'd, B: ?Sized, const ID: u8, A> Channel<'_, 'o, 'r, 'c, 'b, 'd, B, ID, A>
where
    A: Scope<'d, ID>,
{
    pub fn id(&self) -> u16 {
        self.lease.id()
    }

    pub fn basic(&self) -> basic::Basic<&Self> {
        basic::Basic { inner: self }
    }

    pub fn confirm(&self) -> confirm::Select<&Self> {
        confirm::Select { inner: self }
    }

    pub fn exchange(&self) -> exchange::Exchange<&Self> {
        exchange::Exchange { inner: self }
    }

    pub fn queue(&self) -> queue::Queue<&Self> {
        queue::Queue { inner: self }
    }

    pub fn transaction(&self) -> method::Call<'o, 'r, 'c, 'b, 'd, ID, tx::Select, A> {
        self.call(tx::Select)
    }

    pub fn set_flow(&self, active: bool) -> method::Call<'o, 'r, 'c, 'b, 'd, ID, Flow, A> {
        self.call(Flow { active })
    }

    pub(super) fn call<M: Op<'d, ID>>(
        &self,
        value: M,
    ) -> method::Call<'o, 'r, 'c, 'b, 'd, ID, M, A> {
        self.handle.adapter().call(self.access, self.lease, value)
    }

    pub fn close<'a>(
        &'a self,
        code: u16,
        text: &'a str,
    ) -> impl Fiber<'d, Output = Result<(), failure::Runtime<'c, 'b, 'd, ID>>> + 'a {
        dope_fiber::fiber!('d => async move {
            let text = short::Short::new(text)?;
            self.call(CloseRef {
                    reply_code: code,
                    reply_text: text,
                    class_id: 0,
                    method_id: 0,
                })
            .await
        })
    }
}

impl<'app, 'o, 'r, 'c, 'b, 'd, B: ?Sized, const ID: u8> Channel<'app, 'o, 'r, 'c, 'b, 'd, B, ID> {
    /// Restricts this existing channel to one topology-ready transport epoch.
    /// Each operation retains the same channel lease and rejects a retired epoch.
    pub fn in_ready(
        &self,
        ready: conn::Ready<'d, ID>,
    ) -> Channel<'app, 'o, 'r, 'c, 'b, 'd, B, ID, conn::Ready<'d, ID>> {
        Channel {
            handle: self.handle,
            lease: self.lease,
            access: ready,
        }
    }

    pub fn flow(
        &self,
    ) -> impl Fiber<'d, Output = Result<(), failure::Runtime<'c, 'b, 'd, ID>>> + '_ {
        waits::Flow::new(self.handle, self.lease)
    }

    /// Only one returned-message receiver may be pending per channel.
    /// A second receiver fails with `failure::Error::Table` without replacing the first.
    pub fn next_return(
        &self,
    ) -> impl Fiber<
        'd,
        Output = Result<Option<Returned<'c, 'b, 'd>>, failure::Runtime<'c, 'b, 'd, ID>>,
    > + '_ {
        waits::NextReturn::new(self.handle, self.lease)
    }
}

impl<'app, 'o, 'r, 'c, 'b, 'd, B: ?Sized, const ID: u8>
    Channel<'app, 'o, 'r, 'c, 'b, 'd, B, ID, conn::Ready<'d, ID>>
{
    pub fn into_auto(self) -> Channel<'app, 'o, 'r, 'c, 'b, 'd, B, ID> {
        Channel {
            handle: self.handle,
            lease: self.lease,
            access: (),
        }
    }
}

const _: () = assert!(
    mem::size_of::<Channel<'_, '_, '_, '_, '_, '_, (), 0>>()
        == mem::size_of::<(Handle<'_, '_, '_, '_, '_, '_, (), 0>, Lease<'_, '_, 0>,)>()
);
const _: () = assert!(
    mem::size_of::<Channel<'_, '_, '_, '_, '_, '_, (), 0, conn::Ready<'_, 0>>>()
        == mem::size_of::<Handle<'_, '_, '_, '_, '_, '_, (), 0>>()
            + mem::size_of::<Lease<'_, '_, 0>>()
            + mem::size_of::<conn::Ready<'_, 0>>()
);
