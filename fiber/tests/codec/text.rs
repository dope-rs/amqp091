use std::time::Duration;

use crate::common::amqp::{
    self, Peer,
    app::{Endpoint, Policy},
    wire::{Method, put_short},
};
use crate::common::client::TUNE;
use dope::manifold::timing;
use dope_amqp091::failure::{Error, wire};
use dope_amqp091::message::field::Table;
use dope_amqp091::protocol::wire::reader;
use dope_amqp091_fiber::channel::queue;
use dope_test::alloc::Tracker;
use dope_test::harness::peer::TcpScript;

#[derive(Debug, Clone, Copy)]
enum Reason<'a> {
    Server(&'a str),
    Utf8,
    Nul,
    Short(usize, usize),
    Trailing,
}

#[test]
fn close_reason() {
    let max = "x".repeat(255);
    let valid = ["", "αβ", &max].map(|text| {
        let mut args = Vec::with_capacity(7 + text.len());
        args.extend_from_slice(&320_u16.to_be_bytes());
        put_short(&mut args, text).expect("reason");
        args.extend_from_slice(&[0; 4]);
        args
    });
    let cases: [(Reason<'_>, &[u8]); 8] = [
        (Reason::Server(""), &valid[0]),
        (Reason::Server("αβ"), &valid[1]),
        (Reason::Server(&max), &valid[2]),
        (Reason::Utf8, &[1, 64, 2, b'a', 0xff, 0, 0, 0, 0]),
        (Reason::Nul, &[1, 64, 3, b'a', 0, b'b', 0, 0, 0, 0]),
        (Reason::Short(3, 3), &[1, 64, 3, b'a']),
        (Reason::Short(4, 2), &[1, 64, 1, b'a', 0]),
        (Reason::Trailing, &[1, 64, 1, b'a', 0, 0, 0, 0, 0]),
    ];
    let counts = cases.map(|(case, args)| {
        TcpScript::with(
            move |stream| -> Result<(), amqp::Error> {
                Peer::new(stream).open(TUNE)?;
                Method::read(stream)?.check(1, 20, 10)?;
                Method::write(stream, 0, 10, 50, args)?;
                while stream.read(&mut [0; 256])? != 0 {}
                Ok(())
            },
            |broker| {
                let policy = Policy::new(1, 8, Duration::from_secs(5));
                let count = Endpoint::guest(broker.addr())
                    .expect("guest")
                    .try_run::<timing::Throughput, _>(policy, |rt| {
                        let conn = rt.connection();
                        rt.block_on(conn.observe().ready())
                            .expect("fiber")
                            .expect("ready");
                        let track = Tracker::begin();
                        rt.block_on(dope_fiber::fiber!('_ => async move {
                            let error = conn.channels().open(1).await.err().expect("server close");
                            match (case, error.error()) {
                                (Reason::Server(text), Error::Server {
                                    reply_code: 320, reply_text, class_id: 0, method_id: 0,
                                }) => assert_eq!(reply_text.as_ref(), text),
                                (Reason::Utf8, Error::Decode(reader::Fault {
                                    offset: 3, error: reader::Error::Utf8 { offset: 0, error },
                                })) => {
                                    assert_eq!(error.valid_up_to(), 1);
                                    assert_eq!(error.error_len(), Some(1));
                                }
                                (Reason::Nul, Error::Protocol(wire::Fault::TextNul {
                                    kind: wire::Encoding::Short, offset: 4,
                                })) => {}
                                (Reason::Short(offset, requested), Error::Decode(actual)) => {
                                    assert_eq!(*actual, reader::Fault {
                                        offset, error: reader::Error::Read {
                                            offset: 0, requested, remaining: 1,
                                        },
                                    });
                                }
                                (Reason::Trailing, Error::Field(wire::field::Fault::Trailing {
                                    offset: 8, remaining: 1,
                                })) => {}
                                _ => panic!("{case:?} {error:?}"),
                            }
                        }))
                        .expect("fiber");
                        track.finish().allocations
                    })
                    .expect("endpoint");
                broker.finish().expect("broker").expect("protocol");
                count
            },
        )
        .expect("script")
    });
    assert_eq!(counts[1], counts[0] + 1);
}

#[test]
fn rejects_empty_queue() {
    TcpScript::with(
        |stream| -> Result<(), amqp::Error> {
            Peer::new(stream).open(TUNE)?;
            assert_eq!(Peer::new(stream).channel()?, 1);
            Method::read(stream)?.check(1, 50, 10)?;
            Method::write(stream, 1, 50, 11, &[0; 9])?;
            while stream.read(&mut [0; 256])? != 0 {}
            Ok(())
        },
        |broker| {
            Endpoint::guest(broker.addr()).expect("guest")
                .check::<timing::Throughput>(Policy::CLIENT, |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        conn.observe().ready().await.expect("ready");
                        let channel = conn.channels().open(1).await.expect("channel");
                        let error = channel.queue().declare(queue::Declare {
                            queue: "",
                            durable: false,
                            exclusive: true,
                            auto_delete: true,
                            arguments: &Table::new(),
                        }).await.err().expect("empty broker queue");
                        assert!(matches!(error.error(), Error::Protocol(wire::Fault::QueueNameEmpty)));
                    })).expect("fiber");
                });
            broker.finish().expect("broker").expect("protocol");
        },
    ).expect("script");
}
