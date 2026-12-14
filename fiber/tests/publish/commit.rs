use dope::manifold::timing;
use dope_amqp091::adapter::Adapter;
use dope_amqp091::message::property::Properties;
use dope_amqp091::protocol::{Confirmation, method::confirm};
use dope_fiber::task::Task;
use dope_test::harness::peer::TcpScript;

use crate::common::amqp::app::{Endpoint, Policy};
use crate::common::amqp::wire::{Frame, Method};
use crate::common::amqp::{Error, Peer};
use crate::common::publish::{TUNE, commit::Commit};
use crate::common::wake::Open;

#[test]
fn commits_without_alloc() {
    TcpScript::with(
        |stream| -> Result<(), Error> {
            Peer::new(stream).open(TUNE)?;
            Peer::new(stream).open_channel(1)?;
            Peer::new(stream).confirm(1)?;
            Method::receive(stream, 1, 60, 40)?;
            let header = Frame::read(stream)?;
            header.check(2, 1)?;
            assert_eq!(&header.payload()[4..12], &4089u64.to_be_bytes());
            for expected in [[b'x'; 4088].as_slice(), b"y"] {
                let frame = Frame::read(stream)?;
                frame.check(3, 1)?;
                assert_eq!(frame.payload(), expected);
            }
            Method::write_parts(stream, 1, 60, 80, &[&1u64.to_be_bytes(), &[0]])
        },
        |broker| {
            Endpoint::publishing(broker.addr())
                .expect("endpoint configuration")
                .check::<timing::Throughput>(Policy::PUBLISH, |app| {
                    let props = Properties::default();
                    let mut body = [b'x'; 4089];
                    body[4088] = b'y';
                    let amqp = Adapter::new(app.port());
                    let client = app.connection();
                    let target = app
                        .block_on(client.observe().ready())
                        .expect("fiber drive")
                        .expect("ready");
                    let lease = app
                        .block_on(Open::Reserve(amqp, target))
                        .expect("fiber drive")
                        .expect("channel open");
                    app.block_on(amqp.call(target, lease, confirm::Select))
                        .expect("fiber drive")
                        .expect("confirm select");
                    let send = amqp.publish().confirm(
                        target,
                        lease,
                        Endpoint::request("", "committed", &props, &body),
                    );
                    let outcome = app
                        .block_on(Commit(Task::new(send)))
                        .expect("fiber drive")
                        .expect("allocation-free confirmed publish");
                    assert_eq!(outcome, Confirmation::Ack);
                });
            broker.finish().expect("broker completion").expect("commit");
        },
    )
    .expect("broker");
}
