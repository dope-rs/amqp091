use crate::common::amqp::{
    self, Peer,
    app::{Endpoint, Policy},
    wire::{Frame, Method},
};
use crate::common::basic::{self, returned};
use dope::manifold::timing;
use dope_amqp091::failure::{Error, wire::Fault};
use dope_amqp091::message::property::Properties;
use dope_amqp091::{adapter, config};
use dope_test::harness::peer::TcpScript;

#[derive(Clone, Copy)]
enum Invalid {
    Partial,
    Class,
    Duplicate,
    Unbound,
}

#[test]
fn rejects_content() {
    for (case, route, body, code, fault) in [
        (
            Invalid::Partial,
            "official.incomplete",
            b"xy".as_slice(),
            505,
            Fault::ContentInterrupted,
        ),
        (
            Invalid::Class,
            "official.wrong-class",
            b"",
            501,
            Fault::ContentClass { actual: 50 },
        ),
        (
            Invalid::Duplicate,
            "official.duplicate-header",
            b"x",
            505,
            Fault::ContentHeaderDuplicate {
                properties: true,
                body: true,
            },
        ),
        (
            Invalid::Unbound,
            "official.unbound-body",
            b"x",
            505,
            Fault::ContentBodyUnbound { actual: 1 },
        ),
    ] {
        TcpScript::with(
            move |stream| -> Result<(), amqp::Error> {
                Peer::new(stream).open(basic::TUNE)?;
                let id = Peer::new(stream).channel()?;
                Peer::new(stream).mandatory(id, basic::EXCHANGE, route, body, None)?;
                stream.write_all(&returned::method(id, basic::EXCHANGE, route)?)?;
                match case {
                    Invalid::Partial => {
                        stream.write_all(&basic::content_header(id, body.len() as u64)?)?;
                        stream.write_all(&Frame::try_encode(3, id, b"x")?)?;
                        Method::write(stream, id, 20, 20, &[1])?;
                    }
                    Invalid::Class => {
                        let mut header = [0; 14];
                        header[1] = 50;
                        stream.write_all(&Frame::try_encode(2, id, &header)?)?;
                    }
                    Invalid::Duplicate => {
                        let header = basic::content_header(id, 1)?;
                        stream.write_all(&header)?;
                        stream.write_all(&header)?;
                    }
                    Invalid::Unbound => stream.write_all(&Frame::try_encode(3, id, b"x")?)?,
                }
                Peer::new(stream).check_close(code)
            },
            move |broker| {
                let endpoint = if matches!(case, Invalid::Duplicate) {
                    let limits = config::Capacity::default()
                        .channels(1)
                        .channel(config::Channel::default().methods(1).returns(1))
                        .body(config::Body::default().buffer(1))
                        .egress(config::Egress::new(4, 4096));
                    let config = config::Config::new("guest", "guest").expect("config");
                    Endpoint::new(broker.addr(), config.capacity(limits))
                } else {
                    Endpoint::returns(broker.addr()).expect("config")
                };
                let policy = match case {
                    Invalid::Partial | Invalid::Class => basic::POLICY,
                    Invalid::Duplicate | Invalid::Unbound => Policy::CLIENT,
                };
                endpoint.check::<timing::Throughput>(policy, move |rt| {
                    let conn = rt.connection();
                    rt.block_on(dope_fiber::fiber!('_ => async move {
                        let ready = conn.observe().ready().await.expect("ready");
                        let channel = conn.channels().open(1).await.expect("channel");
                        let props = Properties::default();
                        channel.basic().publish(adapter::publish::Request {
                            exchange: basic::EXCHANGE,
                            routing_key: route,
                            mandatory: true,
                            properties: &props,
                            body,
                        }).await.expect("mandatory publish");
                        let error = channel.next_return().await.err().expect("invalid content");
                        let Error::Protocol(actual) = error.error() else {
                            panic!("{route} {error:?}")
                        };
                        assert_eq!(*actual, fault, "{route}");
                        conn.observe().retired(ready.epoch()).await.expect("retired");
                    }))
                    .expect("fiber");
                });
                broker.finish().expect("broker").expect("protocol");
            },
        )
        .expect("script");
    }
}
