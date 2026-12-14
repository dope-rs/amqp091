use crate::common::Fields;
use dope_amqp091::failure::wire::property::Fault;
use dope_amqp091::failure::{Error, wire};
use dope_amqp091::message::Builder;
use dope_amqp091::protocol::wire::content::Header;
use dope_amqp091::protocol::wire::reader;
use o3::buffer::storage::Shared;

const CONTENT_TYPE_FLAG: u16 = 1 << 15;
const DELIVERY_MODE_FLAG: u16 = 1 << 12;
const PRIORITY_FLAG: u16 = 1 << 11;
const RESERVED_FLAG: u16 = 1 << 2;

#[test]
fn admits_complete_text() {
    let bytes = Fields::header(CONTENT_TYPE_FLAG, &[2, 0, 0xff]).expect("invalid UTF-8 fixture");
    std::assert_matches!(
        Header::decode(bytes).err(),
        Some(Error::Field(wire::field::Fault::Read(reader::Fault {
            offset: 0,
            error: reader::Error::Utf8 { offset: 1, error },
        }))) if error.valid_up_to() == 1 && error.error_len() == Some(1)
    );
    let bytes = Fields::header(CONTENT_TYPE_FLAG, &[1, 0]).expect("NUL property fixture");
    std::assert_matches!(
        Header::decode(bytes).err(),
        Some(Error::Protocol(wire::Fault::TextNul {
            kind: wire::Encoding::Short,
            offset: 1
        }))
    );
}

#[test]
fn preserves_field_offsets() {
    let flags = CONTENT_TYPE_FLAG | 1 << 6;
    let data = [1, b'a', 0, 0, 0, 0, 0, 0, 0, 42];
    let bytes = Fields::header(flags, &data).expect("complete property fixture");
    let (_, props) = Header::decode(bytes)
        .expect("complete properties")
        .into_parts();
    assert_eq!(props.content_type(), Some("a"));
    assert_eq!(props.timestamp, Some(42));

    let nested = [0, 0, 0, 12, 1, b'a', b'A', 0, 0, 0, 5, b'D', 2, 0, 0, 0];
    for (flags, text, base, offset, need, left) in [
        (CONTENT_TYPE_FLAG, &[2, b'a'][..], 0, 1, 2, 1),
        (flags, &data[..data.len() - 1], 2, 0, 8, 7),
        (1 << 13, &nested, 13, 0, 4, 3),
    ] {
        let bytes = Fields::header(flags, text).expect("truncated field");
        let expected = reader::Fault {
            offset: base,
            error: reader::Error::Read {
                offset,
                requested: need,
                remaining: left,
            },
        };
        std::assert_matches!(
            Header::decode(bytes).err(),
            Some(Error::Field(wire::field::Fault::Read(actual))) if actual == expected
        );
    }
}

#[test]
fn checks_builder_limits() {
    for mode in [1, 2] {
        assert!(Builder::default().delivery(mode).is_ok());
    }
    for priority in [0, 9] {
        assert!(Builder::default().priority(priority).is_ok());
    }
    assert!(Builder::default().reserved("").is_ok());

    for mode in [0, 3] {
        std::assert_matches!(
            Builder::default().delivery(mode).err(),
            Some(Error::Protocol(wire::Fault::Property(Fault::DeliveryMode { actual }))) if actual == mode
        );
    }
    std::assert_matches!(
        Builder::default().priority(10).err(),
        Some(Error::Protocol(wire::Fault::Property(Fault::Priority {
            actual: 10,
            max: 9
        })))
    );
    std::assert_matches!(
        Builder::default().reserved("reserved").err(),
        Some(Error::Protocol(wire::Fault::Property(Fault::Reserved {
            actual: 8
        })))
    );
}

#[test]
fn rejects_bad_properties() {
    for (flags, text, expected) in [
        (
            DELIVERY_MODE_FLAG,
            &[3][..],
            Fault::DeliveryMode { actual: 3 },
        ),
        (PRIORITY_FLAG, &[10], Fault::Priority { actual: 10, max: 9 }),
        (RESERVED_FLAG, &[1, b'x'], Fault::Reserved { actual: 1 }),
        (
            0,
            &[0xff],
            Fault::Trailing {
                offset: 0,
                remaining: 1,
            },
        ),
    ] {
        let bytes = Fields::header(flags, text).expect("property fixture");
        std::assert_matches!(
            Header::decode(bytes).err(),
            Some(Error::Protocol(wire::Fault::Property(actual))) if actual == expected
        );
    }
    for flags in [1, 2] {
        let bytes = Fields::header(flags, &[]).expect("unknown flag");
        std::assert_matches!(
            Header::decode(bytes).err(),
            Some(Error::Protocol(wire::Fault::Property(Fault::Flags { actual, allowed: 0xfffc })))
                if actual == flags
        );
    }
}

#[test]
fn rejects_header_prefix() {
    let short = Shared::try_copy(&[0; 13]).expect("truncated header fixture");
    let Err(Error::Protocol(wire::Fault::ContentSize(error))) = Header::decode(short) else {
        panic!("expected truncated content header");
    };
    let (required, room) = error.into_parts();
    assert_eq!((required.get(), room), (14, 13));

    for (class, weight, expected) in [
        (0u16, 0u16, wire::Fault::ContentClass { actual: 0 }),
        (60, 1, wire::Fault::ContentWeight { actual: 1 }),
    ] {
        let mut bytes = [0; 14];
        bytes[..2].copy_from_slice(&class.to_be_bytes());
        bytes[2..4].copy_from_slice(&weight.to_be_bytes());
        let payload = Shared::try_copy(&bytes).expect("content prefix fixture");
        assert!(matches!(
            Header::decode(payload), Err(Error::Protocol(actual)) if actual == expected
        ));
    }
    assert!(Header::decode(Fields::header(0, &[]).expect("empty content header")).is_ok());
}
