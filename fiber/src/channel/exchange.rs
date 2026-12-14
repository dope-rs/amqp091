use dope_amqp091::adapter::conn::Scope;
use dope_amqp091::failure;
use dope_amqp091::message::field;
use dope_amqp091::protocol::method::exchange;
use dope_amqp091::protocol::wire::text::short;
use dope_fiber::task::Fiber;

use crate::channel::Channel;

#[derive(Clone, Copy)]
pub struct Exchange<C> {
    pub(super) inner: C,
}

pub struct Declare<'a> {
    pub exchange: &'a str,
    pub kind: &'a str,
    pub durable: bool,
    pub auto_delete: bool,
    pub internal: bool,
    pub arguments: &'a field::Table,
}

fn name(value: &str) -> Result<short::Name<'_>, failure::Error> {
    short::Short::resource(value, short::Resource::Exchange)
}

impl<'a, 'c, 'b, 'd, B: ?Sized, const ID: u8, A>
    Exchange<&'a Channel<'_, '_, '_, 'c, 'b, 'd, B, ID, A>>
where
    A: Scope<'d, ID>,
{
    pub fn declare<'input>(
        self,
        options: Declare<'input>,
    ) -> impl Fiber<'d, Output = Result<(), failure::Runtime<'c, 'b, 'd, ID>>> + 'input
    where
        'a: 'input,
    {
        dope_fiber::fiber!('d => async move {
            self.inner
                .call(exchange::Declare {
                    exchange: name(options.exchange)?,
                    kind: short::Short::new(options.kind)?,
                    durable: options.durable,
                    auto_delete: options.auto_delete,
                    internal: options.internal,
                    arguments: options.arguments,
                })
                .await
        })
    }

    pub fn inspect(
        self,
        exchange: &'a str,
    ) -> impl Fiber<'d, Output = Result<(), failure::Runtime<'c, 'b, 'd, ID>>> + 'a {
        dope_fiber::fiber!('d => async move {
            self.inner.call(exchange::Inspect {
                exchange: name(exchange)?,
                kind: short::Short::EMPTY,
                durable: false,
                auto_delete: false,
                internal: false,
                arguments: &field::Table::new(),
            }).await
        })
    }

    pub fn delete(
        self,
        exchange: &'a str,
        unused: bool,
    ) -> impl Fiber<'d, Output = Result<(), failure::Runtime<'c, 'b, 'd, ID>>> + 'a {
        dope_fiber::fiber!('d => async move {
            self.inner.call(exchange::Delete {
                exchange: name(exchange)?,
                if_unused: unused,
            }).await
        })
    }

    pub fn bind(
        self,
        dest: &'a str,
        source: &'a str,
        key: &'a str,
        args: &'a field::Table,
    ) -> impl Fiber<'d, Output = Result<(), failure::Runtime<'c, 'b, 'd, ID>>> + 'a {
        dope_fiber::fiber!('d => async move {
            self.inner.call(exchange::Bind {
                destination: name(dest)?,
                source: name(source)?,
                routing_key: short::Short::new(key)?,
                arguments: args,
            }).await
        })
    }

    pub fn unbind(
        self,
        dest: &'a str,
        source: &'a str,
        key: &'a str,
        args: &'a field::Table,
    ) -> impl Fiber<'d, Output = Result<(), failure::Runtime<'c, 'b, 'd, ID>>> + 'a {
        dope_fiber::fiber!('d => async move {
            self.inner.call(exchange::Unbind {
                destination: name(dest)?,
                source: name(source)?,
                routing_key: short::Short::new(key)?,
                arguments: args,
            }).await
        })
    }
}
