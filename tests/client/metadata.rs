use crate::common::Fields;
use dope_amqp091::failure;
use dope_amqp091::failure::wire::field::Fault;
use dope_amqp091::message::field::{self, view};
use dope_amqp091::protocol::wire::content::Header;

#[test]
fn retains_backing() {
    let table = [
        1, b'a', b'A', 0, 0, 0, 3, b'V', b't', 1, 1, b's', b'S', 0, 0, 0, 3, b'a', b'b', b'c',
    ];
    let retained = {
        let len = (table.len() as u32).to_be_bytes();
        let data = Fields::content(7, 1 << 13, [&len, &table, &[]]).expect("metadata fixture");
        let (size, props) = Header::decode(data)
            .expect("valid content header")
            .into_parts();
        assert_eq!(size, 7);
        props.try_clone().expect("retain metadata")
    };

    let mut entries = retained.headers().expect("headers property").iter();
    let Some(("a", view::Value::Array(array))) = entries.next() else {
        panic!("expected array header first");
    };
    let mut values = array.iter();
    assert!(matches!(values.next(), Some(view::Value::Void)));
    assert!(matches!(values.next(), Some(view::Value::Bool(true))));
    assert!(values.next().is_none());
    assert!(matches!(
        entries.next(),
        Some(("s", view::Value::String(b"abc")))
    ));
    assert!(entries.next().is_none());
}

#[test]
fn bounds_wire_arrays() {
    for (depth, nodes, expected) in [
        (
            64u32,
            1u32,
            Fault::Depth {
                actual: 65,
                max: 64,
            },
        ),
        (
            1,
            65_536,
            Fault::Nodes {
                actual: 65_537,
                max: 65_536,
            },
        ),
    ] {
        let len = 5 * depth + nodes;
        let mut value = Vec::with_capacity(len as usize);
        for inner in (0..depth).rev() {
            value.push(b'A');
            value.extend_from_slice(&(5 * inner + nodes).to_be_bytes());
        }
        value.resize(len as usize, b'V');
        let table = (2 + len).to_be_bytes();
        let data =
            Fields::content(0, 1 << 13, [&table, &[1, b'k'], &value]).expect("array fixture");
        std::assert_matches!(Header::decode(data).err(), Some(failure::Error::Field(actual)) if actual == expected);
    }
}

#[test]
fn bounds_owned_depth() {
    let mut value = field::Value::void();
    for _ in 0..62 {
        value = field::Value::array(vec![value]).expect("bounded array");
    }
    let mut table = field::Table::new();
    table.insert("deep", value).expect("nested entry");
    table
        .insert("shallow", field::Value::void())
        .expect("shallow entry");
    let value = field::Value::table(table).expect("maximum nested depth");
    assert!(matches!(
        field::Value::array(vec![value, field::Value::void()]),
        Err(failure::Error::Field(Fault::Depth {
            actual: 65,
            max: 64,
        }))
    ));
}
