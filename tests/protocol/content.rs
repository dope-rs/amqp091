//! Public-boundary checks derived directly from RabbitMQ's AMQP 0-9-1 reference.
//!
//! Source: <https://github.com/rabbitmq/amqp-0.9.1-spec/blob/main/docs/amqp-0-9-1-reference.md#basic>

use crate::common::Fields;
use dope_amqp091::message::field::view;
use dope_amqp091::protocol::wire::content::Header;

#[test]
fn retains_properties() {
    let flags = (1 << 15) | (1 << 13) | (1 << 12) | (1 << 11);
    let table = [0, 0, 0, 10, 1, b'x', b'S', 0, 0, 0, 3, b'a', b'b', b'c'];
    let source = Fields::content(7, flags, [b"\x0atext/plain", &table, &[2, 9]])
        .expect("header fixture storage");
    let (size, retained) = Header::decode(source)
        .expect("official basic content header shape")
        .into_parts();

    assert_eq!(size, 7);
    assert_eq!(retained.content_type(), Some("text/plain"));
    assert_eq!(retained.delivery(), Some(2));
    assert_eq!(retained.priority(), Some(9));
    let headers = retained.headers().expect("headers flag");
    let mut fields = headers.iter();
    assert!(matches!(
        fields.next(),
        Some(("x", view::Value::String(b"abc")))
    ));
    assert!(fields.next().is_none());
}
