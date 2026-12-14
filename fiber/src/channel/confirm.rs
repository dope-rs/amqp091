use dope_amqp091::adapter::{conn::Scope, publish};
use dope_amqp091::failure;
use dope_amqp091::protocol::method::confirm;
use dope_amqp091::protocol::{self};
use dope_fiber::task::Fiber;

use crate::channel::Channel;

#[derive(Clone, Copy)]
pub struct Select<C> {
    pub(super) inner: C,
}

#[derive(Clone, Copy)]
pub struct Selected<C> {
    inner: C,
}

impl<'a, 'app, 'o, 'r, 'c, 'b, 'd, B: ?Sized, const ID: u8, A>
    Select<&'a Channel<'app, 'o, 'r, 'c, 'b, 'd, B, ID, A>>
where
    A: Scope<'d, ID>,
{
    pub fn select(
        self,
    ) -> impl Fiber<
        'd,
        Output = Result<
            Selected<&'a Channel<'app, 'o, 'r, 'c, 'b, 'd, B, ID, A>>,
            failure::Runtime<'c, 'b, 'd, ID>,
        >,
    > {
        dope_fiber::fiber!('d => async move {
            self.inner.call(confirm::Select).await?;
            Ok(Selected { inner: self.inner })
        })
    }
}

impl<'app, 'o, 'r, 'c, 'b, 'd, B: ?Sized, const ID: u8, A>
    Selected<&Channel<'app, 'o, 'r, 'c, 'b, 'd, B, ID, A>>
where
    A: Scope<'d, ID>,
{
    pub fn publish<'exchange, 'key, 'properties, 'body>(
        self,
        req: publish::Request<'exchange, 'key, 'properties, 'body>,
    ) -> impl Fiber<'d, Output = Result<protocol::Confirmation, failure::Runtime<'c, 'b, 'd, ID>>>
    + use<'exchange, 'key, 'properties, 'body, 'app, 'o, 'r, 'c, 'b, 'd, B, ID, A> {
        self.inner
            .handle
            .adapter()
            .publish()
            .confirm(self.inner.access, self.inner.lease, req)
    }
}

const _: () = {
    use std::mem;

    type DefaultChannel<'a> = Channel<'a, 'a, 'a, 'a, 'a, 'a, (), 0>;
    assert!(mem::size_of::<Select<&DefaultChannel<'_>>>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Selected<&DefaultChannel<'_>>>() == mem::size_of::<usize>());
};
