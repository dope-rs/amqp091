use dope_amqp091::config::Config;
use dope_amqp091::failure::Error;
use dope_amqp091::failure::wire::{Encode, Encoding, Fault};
use dope_amqp091::protocol::wire::text::short::{Buf, Resource, Short};

#[test]
fn rejects_nul() {
    let text = "queue\0suffix";
    for (error, kind) in [
        (Short::new(text).err(), Encoding::Short),
        (Buf::new(text).err(), Encoding::Short),
        (
            Short::resource(text, Resource::Queue).err(),
            Encoding::Queue,
        ),
        (Buf::resource(text, Resource::Queue).err(), Encoding::Queue),
    ] {
        let fault = Fault::TextNul { kind, offset: 5 };
        std::assert_matches!(error, Some(Error::Protocol(found)) if found == fault);
    }
    assert_eq!(
        dope_amqp091::short_literal!(Short::try_new("queue")).as_str(),
        Short::new("queue").expect("valid short text").as_str(),
    );
    assert!(Buf::new("queue").is_ok());
}

#[test]
fn length_bounds() -> Result<(), Error> {
    let text = "x".repeat(256);
    assert_eq!(Short::new(&text[..255])?.len(), 255);
    Short::resource(&text[..127], Resource::Queue)?;
    Config::new("guest", "guest")?.vhost(&text[..127])?;

    let name = &text[..128];
    for (error, expected, limit) in [
        (Short::new(&text).err(), Encoding::Short, 255),
        (
            Short::resource(name, Resource::Queue).err(),
            Encoding::Queue,
            127,
        ),
        (
            Short::resource(name, Resource::Exchange).err(),
            Encoding::Exchange,
            127,
        ),
        (
            Short::resource(name, Resource::Short).err(),
            Encoding::Short,
            127,
        ),
        (
            Config::new("guest", "guest")?.vhost(name).err(),
            Encoding::VirtualHost,
            127,
        ),
    ] {
        std::assert_matches!(
            error,
            Some(Error::Encoding(Encode::Length { kind, actual, max }))
                if kind == expected && max == limit && actual == limit + 1
        );
    }
    Ok(())
}
