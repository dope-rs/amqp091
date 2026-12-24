use amqp091::{basic, channel, connection, queue, tx, wire};
use o3::data::bytes::write;
use std::fmt;

fn check<M: wire::Frame + PartialEq + fmt::Debug>(
    channel: u16,
    value: M,
    read: impl Fn(&'static [u8]) -> Result<M, amqp091::Error>,
) -> Result<&'static [u8], amqp091::Error> {
    let mut buf = [0; 128];
    let mut out = write::Window::new(&mut buf);
    wire::Head::write(channel, &value, &mut out)?;
    let count = out.count();
    let raw: &[u8] = buf[..count].to_vec().leak();
    assert_eq!(read(&raw[11..raw.len() - 1])?, value);
    Ok(raw)
}

#[test]
fn methods() -> Result<(), amqp091::Error> {
    use amqp091::{basic::Get, confirm, exchange};
    assert_eq!(
        check(
            0,
            connection::Start {
                version_minor: 9,
                mechanisms: b"PLAIN",
                locales: b"en_US",
                ..Default::default()
            },
            connection::Start::read
        )?,
        b"\x01\0\0\0\0\0\x1c\0\x0a\0\x0a\0\x09\0\0\0\0\0\0\0\x05PLAIN\0\0\0\x05en_US\xce"
    );
    assert_eq!(
        check(
            0,
            connection::StartOk {
                mechanism: "PLAIN",
                response: b"\0u\0p",
                locale: "en_US",
                ..Default::default()
            },
            connection::StartOk::read
        )?,
        b"\x01\0\0\0\0\0\x1c\0\x0a\0\x0b\0\0\0\0\x05PLAIN\0\0\0\x04\0u\0p\x05en_US\xce"
    );
    check(
        0,
        connection::Secure { challenge: b"ok" },
        connection::Secure::read,
    )?;
    assert_eq!(
        check(
            0,
            connection::Tune {
                channel_max: 16,
                frame_max: 131072,
                heartbeat: 0
            },
            connection::Tune::read
        )?,
        b"\x01\0\0\0\0\0\x0c\0\x0a\0\x1e\0\x10\0\x02\0\0\0\0\xce"
    );
    check(
        0,
        connection::TuneOk {
            heartbeat: 60,
            ..Default::default()
        },
        connection::TuneOk::read,
    )?;
    assert_eq!(
        check(
            0,
            connection::Open { virtual_host: "/" },
            connection::Open::read
        )?,
        b"\x01\0\0\0\0\0\x08\0\x0a\0\x28\x01/\0\0\xce"
    );
    assert_eq!(
        check(0, connection::OpenOk {}, connection::OpenOk::read)?,
        b"\x01\0\0\0\0\0\x05\0\x0a\0\x29\0\xce"
    );
    check(
        0,
        connection::Close {
            reply_code: 200,
            reply_text: "done".into(),
            ..Default::default()
        },
        connection::Close::read,
    )?;
    check(0, connection::CloseOk {}, connection::CloseOk::read)?;
    check(
        0,
        connection::Blocked {
            reason: "memory".into(),
        },
        connection::Blocked::read,
    )?;
    check(0, connection::Unblocked {}, connection::Unblocked::read)?;
    assert_eq!(
        check(7, channel::Open {}, channel::Open::read)?,
        b"\x01\0\x07\0\0\0\x05\0\x14\0\x0a\0\xce"
    );
    assert_eq!(
        check(7, channel::OpenOk {}, channel::OpenOk::read)?,
        b"\x01\0\x07\0\0\0\x08\0\x14\0\x0b\0\0\0\0\xce"
    );
    assert_eq!(
        check(7, channel::Flow { active: true }, channel::Flow::read)?,
        b"\x01\0\x07\0\0\0\x05\0\x14\0\x14\x01\xce"
    );
    check(7, channel::FlowOk { active: true }, channel::FlowOk::read)?;
    check(
        7,
        channel::Close {
            reply_code: 404,
            reply_text: "q".into(),
            class_id: 50,
            method_id: 10,
        },
        channel::Close::read,
    )?;
    check(7, channel::CloseOk {}, channel::CloseOk::read)?;
    assert_eq!(
        check(
            7,
            basic::Qos {
                prefetch_count: 1000,
                global: true,
                ..Default::default()
            },
            basic::Qos::read
        )?,
        b"\x01\0\x07\0\0\0\x0b\0\x3c\0\x0a\0\0\0\0\x03\xe8\x01\xce"
    );
    check(7, basic::QosOk {}, basic::QosOk::read)?;
    check(
        7,
        basic::Consume {
            queue: "q",
            consumer_tag: "c",
            exclusive: true,
            ..Default::default()
        },
        basic::Consume::read,
    )?;
    check(
        7,
        basic::ConsumeOk { consumer_tag: "c" },
        basic::ConsumeOk::read,
    )?;
    assert_eq!(
        check(7, basic::Cancel { consumer_tag: "c" }, basic::Cancel::read)?,
        b"\x01\0\x07\0\0\0\x07\0\x3c\0\x1e\x01c\0\xce"
    );
    check(
        7,
        basic::CancelOk { consumer_tag: "c" },
        basic::CancelOk::read,
    )?;
    assert_eq!(
        check(
            7,
            basic::Publish {
                exchange: "ex",
                routing_key: "rk",
                mandatory: true,
                ..Default::default()
            },
            basic::Publish::read
        )?,
        b"\x01\0\x07\0\0\0\x0d\0\x3c\0\x28\0\0\x02ex\x02rk\x01\xce"
    );
    check(
        7,
        basic::Return {
            reply_code: 312,
            reply_text: "no".into(),
            ..Default::default()
        },
        basic::Return::read,
    )?;
    check(
        7,
        basic::Deliver {
            delivery_tag: 5,
            ..Default::default()
        },
        basic::Deliver::read,
    )?;
    check(
        7,
        Get {
            queue: "q",
            no_ack: true,
        },
        Get::read,
    )?;
    check(
        7,
        basic::GetOk {
            message_count: 1,
            ..Default::default()
        },
        basic::GetOk::read,
    )?;
    check(7, basic::GetEmpty {}, basic::GetEmpty::read)?;
    check(
        7,
        basic::Ack {
            delivery_tag: 5,
            multiple: true,
        },
        basic::Ack::read,
    )?;
    assert_eq!(
        check(
            7,
            basic::Nack {
                delivery_tag: 1,
                multiple: false,
                requeue: true
            },
            basic::Nack::read
        )?,
        b"\x01\0\x07\0\0\0\x0d\0\x3c\0\x78\0\0\0\0\0\0\0\x01\x02\xce"
    );
    check(
        7,
        basic::Reject {
            delivery_tag: 9,
            requeue: false,
        },
        basic::Reject::read,
    )?;
    check(7, basic::Recover { requeue: true }, basic::Recover::read)?;
    check(7, basic::RecoverOk {}, basic::RecoverOk::read)?;
    assert_eq!(
        check(7, confirm::Select {}, confirm::Select::read)?,
        b"\x01\0\x07\0\0\0\x05\0\x55\0\x0a\0\xce"
    );
    check(7, confirm::SelectOk {}, confirm::SelectOk::read)?;
    check(7, tx::Select {}, tx::Select::read)?;
    check(7, tx::SelectOk {}, tx::SelectOk::read)?;
    check(7, tx::Commit {}, tx::Commit::read)?;
    check(7, tx::CommitOk {}, tx::CommitOk::read)?;
    check(7, tx::Rollback {}, tx::Rollback::read)?;
    check(7, tx::RollbackOk {}, tx::RollbackOk::read)?;
    assert_eq!(
        check(
            7,
            queue::Declare {
                exclusive: true,
                auto_delete: true,
                ..Default::default()
            },
            queue::Declare::read
        )?,
        b"\x01\0\x07\0\0\0\x0c\0\x32\0\x0a\0\0\0\x0c\0\0\0\0\xce"
    );
    check(
        7,
        queue::DeclareOk {
            queue: "tmp".into(),
            message_count: 10,
            consumer_count: 1,
        },
        queue::DeclareOk::read,
    )?;
    check(
        7,
        queue::Bind {
            queue: "q",
            exchange: "x",
            routing_key: "k",
            ..Default::default()
        },
        queue::Bind::read,
    )?;
    check(7, queue::BindOk {}, queue::BindOk::read)?;
    check(
        7,
        queue::Unbind {
            routing_key: "k",
            ..Default::default()
        },
        queue::Unbind::read,
    )?;
    check(7, queue::UnbindOk {}, queue::UnbindOk::read)?;
    check(
        7,
        amqp091::queue::Purge { queue: "q" },
        amqp091::queue::Purge::read,
    )?;
    check(
        7,
        queue::PurgeOk { message_count: 10 },
        queue::PurgeOk::read,
    )?;
    check(
        7,
        queue::Delete {
            queue: "q",
            if_empty: true,
            ..Default::default()
        },
        queue::Delete::read,
    )?;
    check(
        7,
        queue::DeleteOk { message_count: 20 },
        queue::DeleteOk::read,
    )?;
    check(
        7,
        exchange::Declare {
            exchange: "x",
            r#type: "topic",
            internal: true,
            ..Default::default()
        },
        exchange::Declare::read,
    )?;
    check(7, exchange::DeclareOk {}, exchange::DeclareOk::read)?;
    check(
        7,
        exchange::Bind {
            destination: "x",
            source: "y",
            ..Default::default()
        },
        exchange::Bind::read,
    )?;
    check(7, exchange::BindOk {}, exchange::BindOk::read)?;
    check(
        7,
        exchange::Unbind {
            routing_key: "k",
            ..Default::default()
        },
        exchange::Unbind::read,
    )?;
    assert_eq!(
        check(7, exchange::UnbindOk {}, exchange::UnbindOk::read)?,
        b"\x01\0\x07\0\0\0\x04\0\x28\0\x33\xce"
    );
    check(
        7,
        exchange::Delete {
            exchange: "x",
            if_unused: true,
        },
        exchange::Delete::read,
    )?;
    check(7, exchange::DeleteOk {}, exchange::DeleteOk::read)?;
    Ok(())
}

#[test]
fn values() -> Result<(), amqp091::Error> {
    let items = [
        amqp091::Value::Bool(true),
        amqp091::Value::I8(-1),
        amqp091::Value::U8(255),
        amqp091::Value::I16(-2),
        amqp091::Value::U16(65534),
        amqp091::Value::I32(-3),
        amqp091::Value::U32(4),
        amqp091::Value::I64(-5),
        amqp091::Value::U64(6),
        amqp091::Value::F32(1.5),
        amqp091::Value::F64(-1.5),
        amqp091::Value::Decimal {
            scale: 2,
            value: -2,
        },
        amqp091::Value::Text(&[255]),
        amqp091::Value::Timestamp(9),
        amqp091::Value::Void,
        amqp091::Value::Bytes(b"\0"),
    ];
    let inner = [("list", amqp091::Value::Array(items.as_slice().into()))];
    let fields = [("key", amqp091::Value::Table(inner.as_slice().into()))];
    let mut buf = [0; 256];
    let mut out = write::Window::new(&mut buf);
    amqp091::Table::from(fields.as_slice()).write(&mut out)?;
    let count = out.count();
    let raw = &mut buf[..count];
    assert_eq!(
        &raw[23..],
        b"t\x01b\xffB\xffs\xff\xfeu\xff\xfeI\xff\xff\xff\xfdi\0\0\0\x04\
        l\xff\xff\xff\xff\xff\xff\xff\xfbL\0\0\0\0\0\0\0\x06f\x3f\xc0\0\0d\xbf\xf8\0\0\0\0\0\0\
        D\x02\xff\xff\xff\xfeS\0\0\0\x01\xffT\0\0\0\0\0\0\0\x09Vx\0\0\0\x01\0"
    );
    let table = amqp091::Table::read(raw)?;
    let Some(amqp091::Value::Table(nested)) = table.get("key") else {
        panic!("missing table")
    };
    let Some(amqp091::Value::Array(list)) = nested.get("list") else {
        panic!("missing array")
    };
    assert!(list.iter().eq(items));
    let mut again = [0; 256];
    let mut out = write::Window::new(&mut again);
    table.write(&mut out)?;
    let count = out.count();
    assert_eq!(raw, &again[..count]);
    raw[5] = 255;
    assert_eq!(
        amqp091::Table::read(raw)?.iter().next().expect("name").0,
        b"\xffey"
    );
    assert!(amqp091::Table::read(b"\0\0\0\x03\x01k?").is_err());
    Ok(())
}

#[test]
fn depth() -> Result<(), amqp091::Error> {
    let mut raw = vec![0; 4];
    for level in 2..=17 {
        let mut next = ((raw.len() + 3) as u32).to_be_bytes().to_vec();
        next.extend(b"\x01kF");
        next.extend(raw);
        raw = next;
        if level == 16 {
            let table = amqp091::Table::read(&raw)?;
            let mut buf = [0; 256];
            let mut out = write::Window::new(&mut buf);
            assert!(
                amqp091::Table::from([("k", amqp091::Value::Table(table))].as_slice())
                    .write(&mut out)
                    .is_err()
            );
        }
    }
    assert!(amqp091::Table::read(&raw).is_err());
    Ok(())
}

#[test]
fn delivery() -> Result<(), amqp091::Error> {
    use amqp091::{Array, Content, Link, Origin, Properties};
    let list = [amqp091::Value::Void, amqp091::Value::U16(500)];
    let fields = [("a", amqp091::Value::Array(Array::from(list.as_slice())))];
    let props = Properties {
        headers: Some(amqp091::Table::from(fields.as_slice())),
        delivery_mode: Some(2),
        priority: Some(3),
        expiration: Some("3000"),
        timestamp: Some(123456789),
        content: Content {
            mime: Some("text"),
            encoding: Some("utf8"),
            kind: Some("kind"),
        },
        link: Link {
            id: Some("m"),
            request: Some("id"),
            reply: Some("q"),
        },
        origin: Origin {
            user: Some("u"),
            app: Some("a"),
            cluster: Some("c"),
        },
    };
    let mut buf = [0; 512];
    let mut out = write::Window::new(&mut buf);
    wire::Head::write(
        1,
        basic::Deliver {
            consumer_tag: "abc",
            delivery_tag: 42,
            redelivered: true,
            exchange: "x".into(),
            routing_key: "r".into(),
        },
        &mut out,
    )?;
    let flags = out.count() + 19;
    wire::Parts::write(1, &props, b"xyz", 4096, &mut out)?;
    let count = out.count();
    let raw = &mut buf[..count];
    assert_eq!(&raw[flags..flags + 2], &[0xff, 0xfc]);
    let got = amqp091::Delivery::read(raw)?.expect("complete");
    assert_eq!(
        (
            got.delivery_tag,
            got.redelivered,
            got.exchange,
            got.routing_key,
            got.body
        ),
        (42, true, "x".into(), "r".into(), Ok(b"xyz".as_slice()))
    );
    assert_eq!(got.properties()?, props);
    for i in 0..raw.len() {
        assert!(wire::Parts::read(&raw[..i])?.is_none());
        let byte = raw[i];
        for replace in [0, 1, 127, 128, 255] {
            raw[i] = replace;
            if let Ok(Some(item)) = amqp091::Delivery::read(raw)
                && let Ok(props) = item.properties()
                && let Some(headers) = props.headers
            {
                for (_, value) in headers.iter() {
                    if let amqp091::Value::Array(list) = value {
                        list.iter().for_each(drop);
                    }
                }
            }
        }
        raw[i] = byte;
    }
    Ok(())
}

#[test]
fn bodies() -> Result<(), amqp091::Error> {
    for n in [0, 1, 70000] {
        let body: Vec<_> = (0..n).map(|i| i as u8).collect();
        let mut buf = vec![0; n + 512];
        let mut out = write::Window::new(&mut buf);
        wire::Head::write(
            2,
            basic::GetOk {
                message_count: 3,
                ..Default::default()
            },
            &mut out,
        )?;
        let at = out.count() + 22;
        wire::Parts::write(2, &Default::default(), &body, 4096, &mut out)?;
        let count = out.count();
        let raw = &buf[..count];
        let mut run = raw[..at].to_vec();
        let mut rest = &raw[at..];
        for (i, piece) in body.chunks(4088).enumerate() {
            let head = wire::Head::read(rest, 4096)?.expect("frame");
            assert_eq!((head.kind, head.channel, head.size), (3, 2, piece.len()));
            if i == 0 {
                run.extend(&rest[..7]);
            }
            run.extend(&rest[7..7 + head.size]);
            assert_eq!(rest[7 + head.size], 0xce);
            rest = &rest[8 + head.size..];
        }
        assert!(rest.is_empty());
        if n != 0 {
            run.push(0xce);
        }
        let got = amqp091::Delivery::read(&run)?.expect("complete");
        assert_eq!(got.message_count, Some(3));
        assert_eq!(got.body.expect("kept"), body);
    }
    Ok(())
}

#[test]
fn limits() {
    let mut buf = [0; 32];
    let name = "é".repeat(128);
    let mut out = write::Window::new(&mut buf);
    assert_eq!(
        wire::Head::write(1, amqp091::queue::Purge { queue: &name }, &mut out),
        Err(amqp091::Error::Long {
            need: 256,
            most: 255
        })
    );
    let queue = "too long for this buffer";
    let mut out = write::Window::new(&mut buf);
    assert_eq!(
        wire::Head::write(1, amqp091::queue::Purge { queue }, &mut out),
        Err(amqp091::Error::Long { need: 25, most: 19 })
    );
    assert!(basic::Cancel::read(b"\x01\xff\0").is_err());
    assert!(wire::Head::read(b"\x03\0\x01\0\0\x0f\xf9", 4096).is_err());
    let mut out = write::Window::new(&mut buf);
    assert_eq!(
        wire::Parts::write(1, &Default::default(), b"x", 8, &mut out),
        Err(amqp091::Error::Long { need: 22, most: 8 })
    );
    let mut out = write::Window::new(&mut buf);
    assert_eq!(
        wire::Parts::write(1, &Default::default(), b"abc", 4096, &mut out),
        Err(amqp091::Error::Long { need: 11, most: 10 })
    );
}
