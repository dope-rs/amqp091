use dope_amqp091::failure::Error;
use dope_amqp091::message::Builder;

#[test]
fn round_trips_properties() -> Result<(), Error> {
    let value = "x".repeat(255);
    let mut builder = Builder::default();
    for _ in 0..257 {
        builder = builder.content_type(&value)?;
    }
    let props = builder
        .content_type("obsolete")?
        .encoding("latin")?
        .correlation("αβγ")?
        .reply_to("reply")?
        .expiration("30000")?
        .message_id("message")?
        .kind("event")?
        .user_id("user")?
        .app_id("app")?
        .reserved("")?
        .delivery(2)?
        .priority(7)?
        .timestamp(42)
        .encoding("utf-8")?
        .correlation("αβ")?
        .content_type("application/json")?
        .build();
    assert_eq!(props.content_type(), Some("application/json"));
    assert_eq!(props.encoding(), Some("utf-8"));
    assert_eq!(props.correlation(), Some("αβ"));
    assert_eq!(props.reply_to(), Some("reply"));
    assert_eq!(props.expiration(), Some("30000"));
    assert_eq!(props.message_id(), Some("message"));
    assert_eq!(props.kind(), Some("event"));
    assert_eq!(props.user_id(), Some("user"));
    assert_eq!(props.app_id(), Some("app"));
    assert_eq!(props.reserved(), Some(""));
    assert_eq!(props.delivery(), Some(2));
    assert_eq!(props.priority(), Some(7));
    assert_eq!(props.timestamp, Some(42));
    Ok(())
}
