use dope_amqp091::adapter::conn::Scope;
use dope_amqp091::adapter::consumer::Inspected;
use dope_amqp091::failure;
use dope_amqp091::message::field;
use dope_amqp091::protocol::method::queue;
use dope_amqp091::protocol::wire::text::{resident, short};
use dope_fiber::task::Fiber;

use crate::channel::Channel;

#[derive(Clone, Copy)]
pub struct Queue<C> {
    pub(super) inner: C,
}

pub struct Declare<'a> {
    pub queue: &'a str,
    pub durable: bool,
    pub exclusive: bool,
    pub auto_delete: bool,
    pub arguments: &'a field::Table,
}

pub struct Inspect<'a> {
    pub queue: &'a str,
    pub durable: bool,
    pub exclusive: bool,
    pub auto_delete: bool,
    pub arguments: &'a field::Table,
}

pub struct Declared<'b, 'd: 'b> {
    pub queue: resident::Short<'b, 'd>,
    pub message_count: u32,
    pub consumer_count: u32,
}

#[derive(Debug)]
pub struct Purged {
    pub message_count: u32,
}

pub struct Deleted {
    pub message_count: u32,
}

impl<'a, 'o, 'r, 'c, 'b, 'd, B: ?Sized, const ID: u8, A>
    Queue<&'a Channel<'_, 'o, 'r, 'c, 'b, 'd, B, ID, A>>
where
    A: Scope<'d, ID>,
{
    pub fn declare<'input>(
        self,
        options: Declare<'input>,
    ) -> impl Fiber<'d, Output = Result<Declared<'b, 'd>, failure::Runtime<'c, 'b, 'd, ID>>> + 'input
    where
        'a: 'input,
    {
        dope_fiber::fiber!('d => async move {
            let name = short::Short::resource(options.queue, short::Resource::Queue)?;
            let method = self.inner
                .call(queue::Declare {
                    queue: name,
                    durable: options.durable,
                    exclusive: options.exclusive,
                    auto_delete: options.auto_delete,
                    arguments: options.arguments,
                })
                .await?;
            Ok(Declared {
                queue: method.queue,
                message_count: method.message_count,
                consumer_count: method.consumer_count,
            })
        })
    }

    pub fn inspect<'input>(
        self,
        options: Inspect<'input>,
    ) -> impl Fiber<
        'd,
        Output = Result<Inspected<'o, 'r, 'c, 'b, 'd, ID>, failure::Runtime<'c, 'b, 'd, ID>>,
    > + 'input
    where
        'a: 'input,
    {
        dope_fiber::fiber!('d => async move {
            let name = short::Short::resource(options.queue, short::Resource::Queue)?;
            let method = self.inner
                .call(queue::Inspect {
                    queue: name,
                    durable: options.durable,
                    exclusive: options.exclusive,
                    auto_delete: options.auto_delete,
                    arguments: options.arguments,
                })
                .await?;
            if !options.queue.is_empty() && method.queue.as_ref() != options.queue {
                return Err(failure::Error::QueueName {
                    expected: short::Buf::new(options.queue)?,
                    actual: short::Buf::new(method.queue.as_ref())?,
                }.into());
            }
            Ok(method)
        })
    }

    pub fn bind<'input>(
        self,
        name: &'input str,
        exchange: &'input str,
        key: &'input str,
        args: &'input field::Table,
    ) -> impl Fiber<'d, Output = Result<(), failure::Runtime<'c, 'b, 'd, ID>>> + 'input
    where
        'a: 'input,
    {
        dope_fiber::fiber!('d => async move {
            let name = short::Short::resource(name, short::Resource::Queue)?;
            let exchange = short::Short::resource(exchange, short::Resource::Exchange)?;
            let key = short::Short::new(key)?;
            self.inner
                .call(queue::Bind {
                    queue: name,
                    exchange,
                    routing_key: key,
                    arguments: args,
                })
                .await
        })
    }

    pub fn unbind(
        self,
        name: &'a str,
        exchange: &'a str,
        key: &'a str,
        args: &'a field::Table,
    ) -> impl Fiber<'d, Output = Result<(), failure::Runtime<'c, 'b, 'd, ID>>> + 'a {
        dope_fiber::fiber!('d => async move {
            let name = short::Short::resource(name, short::Resource::Queue)?;
            let exchange = short::Short::resource(exchange, short::Resource::Exchange)?;
            let key = short::Short::new(key)?;
            self.inner
                .call(queue::Unbind {
                    queue: name,
                    exchange,
                    routing_key: key,
                    arguments: args,
                })
                .await
        })
    }

    pub fn purge<'input>(
        self,
        name: &'input str,
    ) -> impl Fiber<'d, Output = Result<Purged, failure::Runtime<'c, 'b, 'd, ID>>> + 'input
    where
        'a: 'input,
    {
        dope_fiber::fiber!('d => async move {
            let name = short::Short::resource(name, short::Resource::Queue)?;
            let method = self
                .inner
                .call(queue::Purge { queue: name })
                .await?;
            Ok(Purged {
                message_count: method.message_count,
            })
        })
    }

    pub fn delete<'input>(
        self,
        name: &'input str,
        unused: bool,
        empty: bool,
    ) -> impl Fiber<'d, Output = Result<Deleted, failure::Runtime<'c, 'b, 'd, ID>>> + 'input
    where
        'a: 'input,
    {
        dope_fiber::fiber!('d => async move {
            let name = short::Short::resource(name, short::Resource::Queue)?;
            let method = self
                .inner
                .call(queue::Delete {
                    queue: name,
                    if_unused: unused,
                    if_empty: empty,
                })
                .await?;
            Ok(Deleted {
                message_count: method.message_count,
            })
        })
    }
}
