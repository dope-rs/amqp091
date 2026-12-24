//! async RabbitMQ client over AMQP 0-9-1

mod broker;
mod config;
mod conn;
mod error;
mod field;
/// why a `Config` is refused
pub mod invalid;
mod lane;
/// frames, for tests and tools that speak AMQP themselves
pub mod wire;

pub use broker::Broker;
pub use config::{Config, address::Address, login::Login};
pub use conn::{
    acker::Acker,
    channel::{Channel, Connection},
    consumer::{Consume, Consumer},
    publish::Publish,
};
pub use error::Error;
pub(crate) use field::Field;
pub use field::{
    props::{Content, Link, Origin, Properties},
    table::{Array, Table, Value},
    text::Text,
};
pub(crate) use lane::Lane;
pub use lane::fault::Fault;

/// a message parsed outside of a connection
#[derive(Debug)]
pub struct Decoded<'a> {
    pub delivery_tag: u64,
    pub redelivered: bool,
    pub exchange: Text<'a>,
    pub routing_key: Text<'a>,
    /// messages left in the queue, after `get` only
    pub message_count: Option<u32>,
    pub body: Result<&'a [u8], Long>,
    header: &'a [u8],
}

impl<'a> Decoded<'a> {
    pub fn properties(&self) -> Result<Properties<'a>, Error> {
        Properties::read(self.header)
    }
}

/// the length of a body that was longer than `longest`, and not kept
///
/// ```compile_fail,E0277
/// fn size(body: Result<&[u8], amqp091::Long>) -> Result<usize, amqp091::Error> {
///     Ok(body?.len()) // its message still waits for its `acker`
/// }
/// ```
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Long(pub u64);

/// a message from the broker, borrowed until the next one is read
pub struct Delivery<'l, 'c> {
    pub acker: Acker<'c>,
    pub exchange: Text<'l>,
    pub routing_key: Text<'l>,
    /// it was sent before and not acknowledged
    pub redelivered: bool,
    pub body: Result<&'l [u8], Long>,
    /// messages left in the queue, after `get` only
    pub message_count: Option<u32>,
    header: &'l [u8],
}

/// a delivery that owns its bytes
pub struct Message {
    pub exchange: Vec<u8>,
    pub routing_key: Vec<u8>,
    pub redelivered: bool,
    /// as on the wire
    pub properties: Vec<u8>,
    pub body: Result<Vec<u8>, Long>,
}

impl Message {
    pub fn properties(&self) -> Result<Properties<'_>, Error> {
        Properties::read(&self.properties)
    }
}

impl<'a> Delivery<'a, '_> {
    pub fn properties(&self) -> Result<Properties<'a>, Error> {
        Properties::read(self.header)
    }

    pub fn to_owned(&self) -> Message {
        Message {
            exchange: self.exchange.as_bytes().into(),
            routing_key: self.routing_key.as_bytes().into(),
            redelivered: self.redelivered,
            properties: self.header.to_vec(),
            body: self.body.map(<[u8]>::to_vec),
        }
    }

    /// one whole message whose body frames are joined; `None` if bytes are missing
    pub fn read(input: &'a [u8]) -> Result<Option<Decoded<'a>>, Error> {
        let Some(parts) = wire::Parts::read(input)? else {
            return Ok(None);
        };
        Self::parse(input, parts).map(Some)
    }

    fn parse(input: &'a [u8], parts: wire::Parts) -> Result<Decoded<'a>, Error> {
        use crate::wire::Frame;
        let mut fields = &input[7..parts.method - 1];
        let id = (u16::read(&mut fields)?, u16::read(&mut fields)?);
        let (tag, again, exchange, key, count) = match id {
            basic::Deliver::ID => {
                let m = basic::Deliver::read(fields)?;
                (
                    m.delivery_tag,
                    m.redelivered,
                    m.exchange,
                    m.routing_key,
                    None,
                )
            }
            basic::GetOk::ID => {
                let m = basic::GetOk::read(fields)?;
                (
                    m.delivery_tag,
                    m.redelivered,
                    m.exchange,
                    m.routing_key,
                    Some(m.message_count),
                )
            }
            _ => return Err(Error::Broken("expected basic.deliver or basic.get-ok")),
        };
        let at = parts.method + parts.header;
        Ok(Decoded {
            delivery_tag: tag,
            redelivered: again,
            exchange,
            routing_key: key,
            message_count: count,
            header: &input[parts.method + 19..at - 1],
            body: parts.body.map(|size| match size {
                0 => &[],
                _ => &input[at + 7..at + 7 + size],
            }),
        })
    }
}

macro_rules! methods {
    ($($module:ident $class:literal {
        $($id:literal $name:ident $(<$life:lifetime>)? $(pad($pad:literal))?
            { $($first:ident: $ty:ty),* }
            $( [ $($flag:ident: $bit:literal),* ] )?
            $( { $($last:ident: $kind:ty),* } )?
            $(skip($($skip:ty),+))?
            $(=> $reply:ident $(keeps $kept:literal $(unless $asks:ident)?)?)?
        )*
    })*) => {$(
        pub mod $module {
            use crate::{field, wire};
            use o3::data::bytes::write;
            $(
                #[derive(Debug, Default, PartialEq)]
                pub struct $name $(<$life>)? {
                    $(pub $first: $ty,)*
                    $($(pub $flag: bool,)*)?
                    $($(pub $last: $kind,)*)?
                }

                impl $(<$life>)? $name $(<$life>)? {
                    pub fn read(mut bytes: & $($life)? [u8]) -> Result<Self, crate::Error> {
                        let input = &mut bytes;
                        $(field::take(input, $pad)?;)?
                        $(let $first = <$ty as field::Field>::read(input)?;)*
                        $(let _bits = <u8 as field::Field>::read(input)?;
                          $(let $flag = _bits & (1 << $bit) != 0;)*)?
                        $($(let $last = <$kind as field::Field>::read(input)?;)*)?
                        $($(<$skip as field::Field>::read(input)?;)+)?
                        field::end(input)?;
                        Ok(Self { $($first,)* $($($flag,)*)? $($($last,)*)? })
                    }
                }

                impl $(<$life>)? wire::Frame for $name $(<$life>)? {
                    const ID: (u16, u16) = ($class, $id);

                    fn write(&self, _out: &mut write::Window<'_>) -> Result<(), crate::Error> {
                        $(write::Scribe::put(_out, [0; $pad])?;)?
                        $(field::Field::put(&self.$first, _out)?;)*
                        $(field::Field::put(&(0u8 $(| ((self.$flag as u8) << $bit))*), _out)?;)?
                        $($(field::Field::put(&self.$last, _out)?;)*)?
                        $($(field::Field::put(&<$skip>::default(), _out)?;)+)?
                        Ok(())
                    }
                }

                methods!(
                    @reply $name $(<$life>)? $(=> $reply [$($kept $(unless $asks)?)?])?
                );
            )*
        }
    )*};
    (@reply $name:ident $(<$life:lifetime>)? => $reply:ident [$($kept:tt)*]) => {
        impl $(<$life>)? wire::Method for $name $(<$life>)? {
            type Reply = $reply;

            fn keeps(&self) -> Option<&'static str> {
                methods!(@keeps self $($kept)*)
            }
        }

        impl wire::Reply for $reply {
            const ID: (u16, u16) = <Self as wire::Frame>::ID;

            fn read(input: &[u8]) -> Result<Self, crate::Error> {
                Self::read(input)
            }
        }
    };
    (@reply $name:ident $(<$life:lifetime>)?) => {};
    (@keeps $self:ident) => { None };
    (@keeps $self:ident $kept:literal) => { Some($kept) };
    (@keeps $self:ident $kept:literal unless $asks:ident) => { (!$self.$asks).then_some($kept) };
}

methods! {
    connection 10 {
        10 Start<'a> { version_major: u8, version_minor: u8, server_properties: super::Table<'a>,
            mechanisms: &'a [u8], locales: &'a [u8] }
        11 StartOk<'a> { client_properties: super::Table<'a>, mechanism: &'a str,
            response: &'a [u8], locale: &'a str }
        20 Secure<'a> { challenge: &'a [u8] }
        30 Tune { channel_max: u16, frame_max: u32, heartbeat: u16 }
        31 TuneOk { channel_max: u16, frame_max: u32, heartbeat: u16 }
        40 Open<'a> { virtual_host: &'a str } skip(&str, u8)
        41 OpenOk {} skip(&str)
        50 Close<'a> { reply_code: u16, reply_text: super::Text<'a>, class_id: u16, method_id: u16 }
        51 CloseOk {}
        60 Blocked<'a> { reason: super::Text<'a> }
        61 Unblocked {}
    }
    channel 20 {
        10 Open {} skip(&str)
        11 OpenOk {} skip(&[u8])
        20 Flow {} [active: 0] => FlowOk
        21 FlowOk {} [active: 0]
        40 Close<'a> { reply_code: u16, reply_text: super::Text<'a>, class_id: u16, method_id: u16 }
        41 CloseOk {}
    }
    exchange 40 {
        10 Declare<'a> pad(2) { exchange: &'a str, r#type: &'a str }
            [passive: 0, durable: 1, auto_delete: 2, internal: 3] { arguments: super::Table<'a> }
            => DeclareOk keeps "exchange.declare" unless passive
        11 DeclareOk {}
        20 Delete<'a> pad(2) { exchange: &'a str } [if_unused: 0] => DeleteOk keeps "exchange.delete"
        21 DeleteOk {}
        30 Bind<'a> pad(2) { destination: &'a str, source: &'a str, routing_key: &'a str }
            [] { arguments: super::Table<'a> } => BindOk keeps "exchange.bind"
        31 BindOk {}
        40 Unbind<'a> pad(2) { destination: &'a str, source: &'a str, routing_key: &'a str }
            [] { arguments: super::Table<'a> } => UnbindOk keeps "exchange.unbind"
        51 UnbindOk {}
    }
    queue 50 {
        10 Declare<'a> pad(2) { queue: &'a str }
            [passive: 0, durable: 1, exclusive: 2, auto_delete: 3] { arguments: super::Table<'a> }
            => DeclareOk keeps "queue.declare" unless passive
        11 DeclareOk { queue: String, message_count: u32, consumer_count: u32 }
        20 Bind<'a> pad(2) { queue: &'a str, exchange: &'a str, routing_key: &'a str }
            [] { arguments: super::Table<'a> } => BindOk keeps "queue.bind"
        21 BindOk {}
        30 Purge<'a> pad(2) { queue: &'a str } [] => PurgeOk keeps "queue.purge"
        31 PurgeOk { message_count: u32 }
        40 Delete<'a> pad(2) { queue: &'a str } [if_unused: 0, if_empty: 1]
            => DeleteOk keeps "queue.delete"
        41 DeleteOk { message_count: u32 }
        50 Unbind<'a> pad(2) { queue: &'a str, exchange: &'a str, routing_key: &'a str,
            arguments: super::Table<'a> } => UnbindOk keeps "queue.unbind"
        51 UnbindOk {}
    }
    basic 60 {
        10 Qos { prefetch_size: u32, prefetch_count: u16 } [global: 0] => QosOk
        11 QosOk {}
        20 Consume<'a> pad(2) { queue: &'a str, consumer_tag: &'a str }
            [no_local: 0, no_ack: 1, exclusive: 2] { arguments: super::Table<'a> }
        21 ConsumeOk<'a> { consumer_tag: &'a str }
        30 Cancel<'a> { consumer_tag: &'a str } []
        31 CancelOk<'a> { consumer_tag: &'a str }
        40 Publish<'a> pad(2) { exchange: &'a str, routing_key: &'a str } [mandatory: 0, immediate: 1]
        50 Return<'a> { reply_code: u16, reply_text: super::Text<'a>, exchange: &'a str, routing_key: &'a str }
        60 Deliver<'a> { consumer_tag: &'a str, delivery_tag: u64 } [redelivered: 0]
            { exchange: super::Text<'a>, routing_key: super::Text<'a> }
        70 Get<'a> pad(2) { queue: &'a str } [no_ack: 0]
        71 GetOk<'a> { delivery_tag: u64 } [redelivered: 0]
            { exchange: super::Text<'a>, routing_key: super::Text<'a>, message_count: u32 }
        72 GetEmpty {} skip(&str)
        80 Ack { delivery_tag: u64 } [multiple: 0]
        90 Reject { delivery_tag: u64 } [requeue: 0]
        110 Recover {} [requeue: 0] => RecoverOk
        111 RecoverOk {}
        120 Nack { delivery_tag: u64 } [multiple: 0, requeue: 1]
    }
    confirm 85 {
        10 Select {} [] => SelectOk
        11 SelectOk {}
    }
    tx 90 {
        10 Select {} => SelectOk
        11 SelectOk {}
        20 Commit {} => CommitOk keeps "tx.commit"
        21 CommitOk {}
        30 Rollback {} => RollbackOk
        31 RollbackOk {}
    }
}
