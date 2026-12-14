use crate::common::Sink;
use dope_amqp091::failure::Error;
use dope_amqp091::message::field;
use dope_amqp091::protocol::method::{Encode as _, basic, conn};
use dope_amqp091::protocol::wire::frame::{Codec, Fault, Violation};
use dope_amqp091::protocol::wire::text::{long, short};
use dope_amqp091::protocol::wire::{Write as _, Writer};
use o3::buffer::pool;
use std::ops::ControlFlow;

#[test]
fn owns_borrowed_frames() -> Result<(), Error> {
    let mut publish = Sink::default();
    {
        let exchange = String::from("ex");
        let key = String::from("rk");
        basic::Publish {
            exchange: short::Short::new(&exchange)?,
            routing_key: short::Short::new(&key)?,
            mandatory: true,
            immediate: false,
        }
        .write(&mut publish, 7);
    }
    assert_eq!(
        publish.0,
        [
            1, 0, 7, 0, 0, 0, 13, 0, 60, 0, 40, 0, 0, 2, b'e', b'x', 2, b'r', b'k', 1, 0xCE,
        ]
    );

    let mut start_ok = Sink::default();
    {
        let sasl = String::from("PLAIN");
        let response = Vec::from([0, b'u', 0, b'p']);
        let locale = String::from("en_US");
        let props = field::Table::new();
        conn::StartOk {
            client_properties: &props,
            mechanism: short::Short::new(&sasl)?,
            response: long::Long::new(&response)?,
            locale: short::Short::new(&locale)?,
        }
        .write(&mut start_ok, 0);
    }
    assert_eq!(
        start_ok.0,
        [
            1, 0, 0, 0, 0, 0, 28, 0, 10, 0, 11, 0, 0, 0, 0, 5, b'P', b'L', b'A', b'I', b'N', 0, 0,
            0, 4, 0, b'u', 0, b'p', 5, b'e', b'n', b'_', b'U', b'S', 0xCE,
        ]
    );
    Ok(())
}

#[test]
fn retains_first_failure() {
    let pool = (pool::Pool::try_new(1, 4)).expect("the transaction fixture must allocate");
    let cursor = (pool.cursor()).expect("the transaction fixture owns a free slot");
    let mut out = Writer::new(cursor);
    out.extend(b"ab");
    out.extend(b"cde");
    out.push(b'f');
    let error = out
        .status()
        .err()
        .expect("the first rejected slice must remain observable");
    let (required, room) = error.into_parts();
    assert_eq!((required.get(), room), (3, 2));
    assert_eq!(out.as_mut(), b"ab");
    let failed = out
        .try_finish()
        .err()
        .expect("a rejected writer must never become a payload");
    assert_eq!(failed, error);
}

#[test]
fn rejects_bad_envelopes() {
    let codec = Codec::new(4096);
    for (bytes, expected, count) in [
        (
            b"\x08\0\x01\0\0\0\0\xce".as_slice(),
            Fault::HeartbeatChannel { channel: 1 },
            7,
        ),
        (b"\x08\0\0\0\0\0\x01", Fault::HeartbeatPayload { len: 1 }, 7),
        (
            b"\x02\0\0\0\0\0\0\xce",
            Fault::ContentChannel {
                frame_type: 2,
                channel: 0,
            },
            7,
        ),
        (
            b"\x03\0\0\0\0\0\0\xce",
            Fault::ContentChannel {
                frame_type: 3,
                channel: 0,
            },
            7,
        ),
        (
            b"\x63\0\0\0\0\0\0",
            Fault::Violation(Violation::UndefinedType(99)),
            7,
        ),
        (
            b"\x01\0\0\0\0\0\0\0",
            Fault::Violation(Violation::InvalidEnd(0)),
            8,
        ),
    ] {
        assert!(matches!(
            codec.read(bytes),
            ControlFlow::Continue((consumed, Err(actual)))
                if actual == expected && consumed.get() == count
        ));
    }
    assert!(matches!(
        codec.read(b"\x08\0\0\0\0\0\0\xce"),
        ControlFlow::Continue((consumed, Ok(None))) if consumed.get() == 8
    ));
}
