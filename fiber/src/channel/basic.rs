use dope_amqp091::adapter::{
    conn::Scope,
    consumer::{self, Consumer},
    publish,
};
use dope_amqp091::failure;
use dope_amqp091::message::{ack, field};
use dope_amqp091::protocol::method::{basic, pulls};
use dope_amqp091::protocol::wire::text::short::{self, Resource};
use dope_fiber::task::Fiber;

use crate::channel::Channel;

#[derive(Clone, Copy)]
pub struct Basic<C> {
    pub(super) inner: C,
}

pub struct Consume<'a, M = ack::Manual> {
    pub queue: &'a str,
    pub consumer_tag: &'a str,
    pub no_local: bool,
    pub ack: M,
    pub exclusive: bool,
    pub arguments: &'a field::Table,
}

impl<'a, 'app, 'o, 'r, 'c, 'b, 'd, B: ?Sized, const ID: u8, A>
    Basic<&'a Channel<'app, 'o, 'r, 'c, 'b, 'd, B, ID, A>>
where
    A: Scope<'d, ID>,
{
    pub fn qos(
        self,
        count: u16,
    ) -> impl Fiber<'d, Output = Result<(), failure::Runtime<'c, 'b, 'd, ID>>> + 'a {
        self.inner.call(basic::Qos {
            prefetch_size: 0,
            prefetch_count: count,
            global: false,
        })
    }

    pub fn get<'input, M>(
        self,
        queue: &'input str,
        ack: M,
    ) -> impl Fiber<
        'd,
        Output = Result<
            Option<consumer::Delivery<'o, 'r, 'c, 'b, 'd, ID, M, u32>>,
            failure::Runtime<'c, 'b, 'd, ID>,
        >,
    > + 'input
    where
        'a: 'input,
        M: consumer::Mode + 'input,
    {
        dope_fiber::fiber!('d => async move {
            let queue = short::Short::resource(queue, Resource::Queue)?;
            self.inner.call(pulls::Get { queue, ack }).await
        })
    }

    pub fn consume<'input, M>(
        self,
        req: Consume<'input, M>,
    ) -> impl Fiber<
        'd,
        Output = Result<Consumer<'o, 'r, 'c, 'b, 'd, ID, M>, failure::Runtime<'c, 'b, 'd, ID>>,
    > + 'input
    where
        'a: 'input,
        M: consumer::Mode + 'input,
    {
        dope_fiber::fiber!('d => async move {
            let queue = short::Short::resource(req.queue, Resource::Queue)?;
            let tag = short::Short::new(req.consumer_tag)?;
            self.inner.call(basic::Consume {
                queue,
                consumer_tag: tag,
                no_local: req.no_local,
                ack: req.ack,
                exclusive: req.exclusive,
                arguments: req.arguments,
            }).await
        })
    }

    pub fn publish<'exchange, 'key, 'properties, 'body>(
        self,
        req: publish::Request<'exchange, 'key, 'properties, 'body>,
    ) -> impl Fiber<'d, Output = Result<(), failure::Runtime<'c, 'b, 'd, ID>>>
    + use<'exchange, 'key, 'properties, 'body, 'app, 'o, 'r, 'c, 'b, 'd, B, ID, A> {
        self.inner
            .handle
            .adapter()
            .publish()
            .send(self.inner.access, self.inner.lease, req)
    }
}
