use dope_amqp091::adapter::Handle;
use std::mem;

use dope_amqp091::adapter::conn;
use dope_amqp091::failure;
use dope_fiber::task::Fiber;

use crate::channel;

/// Channel creation facet for one connection route.
#[repr(transparent)]
pub struct Channels<'app, 'o: 'app, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, B: ?Sized, const ID: u8> {
    handle: Handle<'app, 'o, 'r, 'c, 'b, 'd, B, ID>,
}

impl<B: ?Sized, const ID: u8> Copy for Channels<'_, '_, '_, '_, '_, '_, B, ID> {}

impl<B: ?Sized, const ID: u8> Clone for Channels<'_, '_, '_, '_, '_, '_, B, ID> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<'o, 'r, 'c, 'b, 'app, 'd, B: ?Sized, const ID: u8> Channels<'app, 'o, 'r, 'c, 'b, 'd, B, ID> {
    pub(super) const fn new(handle: Handle<'app, 'o, 'r, 'c, 'b, 'd, B, ID>) -> Self {
        Self { handle }
    }

    pub fn open(
        self,
        id: u16,
    ) -> impl Fiber<
        'd,
        Output = Result<
            channel::Channel<'app, 'o, 'r, 'c, 'b, 'd, B, ID>,
            failure::Runtime<'c, 'b, 'd, ID>,
        >,
    > {
        channel::Open::<_, ID, _, true>::new(self.handle, (), id)
    }

    pub fn open_in(
        self,
        target: conn::Ready<'d, ID>,
        id: u16,
    ) -> impl Fiber<
        'd,
        Output = Result<
            channel::Channel<'app, 'o, 'r, 'c, 'b, 'd, B, ID, conn::Ready<'d, ID>>,
            failure::Runtime<'c, 'b, 'd, ID>,
        >,
    > {
        channel::Open::<_, ID, _, true>::new(self.handle, target, id)
    }

    pub fn open_auto(
        self,
    ) -> impl Fiber<
        'd,
        Output = Result<
            channel::Channel<'app, 'o, 'r, 'c, 'b, 'd, B, ID>,
            failure::Runtime<'c, 'b, 'd, ID>,
        >,
    > {
        channel::Open::<_, ID, _, false>::new(self.handle, (), 0)
    }
}

const _: () = assert!(
    mem::size_of::<Channels<'static, 'static, 'static, 'static, 'static, 'static, (), 0>>()
        == mem::size_of::<usize>()
);
