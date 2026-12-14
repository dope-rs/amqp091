use std::pin::Pin;

use dope::core::driver::life::Core;
use dope::core::driver::schedule;
use dope::core::driver::schedule::ready::wake::fanout;
use dope::core::executor::session::PROPAGATE;
use dope::manifold::app::env::Bundle;
use dope::manifold::network::wire::Identity;
use dope::manifold::service::sync;
use dope::manifold::timing;
use dope::net::tcp::Tcp;
use dope_amqp091::adapter;
use dope_amqp091::config::{Capacity, Channel};
use dope_amqp091::message::ack;
use dope_amqp091::message::field::Table;
use dope_amqp091::message::property::Properties;
use dope_amqp091::protocol::method::basic;
use dope_amqp091::protocol::wire::text::short;
use dope_amqp091::service::Port;
use dope_amqp091_fiber::conn::Connection;
use dope_fiber::session::Drive as _;
use dope_fiber::task::Task;
use dope_test::alloc::Tracker;
use dope_test::harness::GUARD;
use dope_test::harness::peer::TcpScript;
use dope_test::reclaim::Events;
use dope_test::turn::TEST;

use crate::common::amqp::Peer;
use crate::common::amqp::app::{Endpoint, Policy, Setup};
use crate::common::amqp::io::Duplex;
use crate::common::amqp::wire::{Frame, Method};
use crate::common::basic::{POLICY, TUNE, delivery};
use crate::common::cancel::{Binding, FlowWaits, Split};
use crate::common::wake::{Open, PURGE};
use crate::common::{Probe as _, Yield};

#[test]
fn orphan_preempts_owned() {
    const OWNED: Binding = Binding(1, "owned-cancel");
    const ORPHAN: Binding = Binding(1, "orphan-cancel");

    TcpScript::with(
        |stream| {
            Peer::new(stream).open(TUNE).expect("handshake");
            Peer::new(stream).open_channel(1).expect("channel");
            OWNED.accept(stream).expect("owned consume");
            Method::read(stream)
                .expect("orphan consume")
                .consumer(1, ORPHAN.1)
                .expect("tag");
            Peer::new(stream)
                .open_channel(2)
                .expect("observation channel");
            Method::receive(stream, 2, 20, 40).expect("consumer drop close");
            ORPHAN.send(stream, 21, &[]).expect("orphan consume-ok");
            ORPHAN.cancel(stream).expect("orphan cancel");
            OWNED.cancel(stream).expect("owned cancel");
            Method::write(stream, 2, 20, 41, &[]).expect("consumers retired reply");
        },
        |broker| {
            Endpoint::capacity(broker.addr(), delivery::capacity(2, 1, 2, 1, 2))
                .expect("config")
                .check::<timing::Throughput>(POLICY, |rt| {
                    let conn = rt.connection();
                    rt.block_on(conn.observe().ready())
                        .expect("drive")
                        .expect("ready");
                    let channel = rt
                        .block_on(conn.channels().open(1))
                        .expect("drive")
                        .expect("channel");
                    let args = Table::new();
                    let owned = rt
                        .block_on(channel.basic().consume(OWNED.request(&args)))
                        .expect("drive")
                        .expect("owned consumer");
                    let mut orphan =
                        Box::pin(Task::new(channel.basic().consume(ORPHAN.request(&args))));
                    assert!(
                        rt.block_on(TEST.poll_once(orphan.as_mut()))
                            .expect("orphan consume")
                            .is_none()
                    );
                    let barrier = rt
                        .block_on(conn.channels().open(2))
                        .expect("drive")
                        .expect("orphan request observed");
                    let (_, alloc) = Tracker::usage(|| {
                        drop(owned);
                        drop(orphan);
                    });
                    assert_eq!(alloc, (0, 0));
                    rt.block_on(barrier.close(200, ""))
                        .expect("drive")
                        .expect("consumers retired");
                });
            broker.finish().expect("broker completion");
        },
    )
    .expect("broker");
}

#[test]
fn resumes_after_quota() {
    const ROOT: Binding = Binding(1, "shared-quota");
    const CANCELLED: usize = schedule::LIMIT;

    for control in [false, true] {
        TcpScript::with(
            move |stream| {
                Peer::new(stream).open(TUNE).expect("handshake");
                Peer::new(stream).open_channel(1).expect("channel");
                Method::read(stream)
                    .expect("basic.consume")
                    .consumer(1, ROOT.1)
                    .expect("tag");
                Method::receive(stream, 2, 20, 10).expect("observation channel");

                let mut batch = Duplex {
                    input: [],
                    output: [0; 64],
                    read: 0,
                    written: 0,
                    read_max: 0,
                    write_max: 64,
                    writes: 0,
                    vectors: [0; 3],
                };
                ROOT.send(&mut batch, 21, &[]).expect("consume-ok");
                Method::write(&mut batch, 2, 20, 11, &[0; 4]).expect("observation open-ok");
                if control {
                    let beat = Frame::try_encode(8, 0, &[]).expect("heartbeat fixture");
                    let end = batch.written + 2;
                    batch.output[batch.written..end].copy_from_slice(&beat[..2]);
                    stream
                        .write_all(&batch.output[..end])
                        .expect("consume with heartbeat prefix");
                    Peer::new(stream)
                        .publish(2, "suffix", &[])
                        .expect("input release publish");
                    stream.write_all(&beat[2..]).expect("heartbeat suffix");
                } else {
                    stream
                        .write_all(&batch.output[..batch.written])
                        .expect("consume response barrier");
                }
                ROOT.cancel(stream).expect("cancel after shared quota");
                Binding::retire(stream).expect("retirement after cancel-ok");
            },
            |broker| {
                let cap = Capacity::default()
                    .channels(2)
                    .channel(Channel::default().methods(CANCELLED + 1).consumers(1));
                let policy = Policy::new(1, CANCELLED, GUARD);
                Endpoint::capacity(broker.addr(), cap)
                    .expect("config")
                    .try_open::<timing::Throughput, _, _>(policy, control, step)
                    .expect("AMQP storage and native runtime");
                broker.finish().expect("broker completion");
            },
        )
        .expect("broker");
    }

    fn step<'d>(
        port: &Port<'_, '_, '_, 'd>,
        core: &mut Core<'_, 'd, (), Events>,
        Setup(plan, peers, control): Setup<'d, bool>,
    ) {
        type Env = Bundle<Tcp, Identity, timing::Throughput>;
        let (limits, failure, app) = port.bind(());
        let host = plan
            .prepare::<_, _, _, sync::Preserve, _, Env, 1>(
                limits,
                failure,
                app,
                peers,
                core.driver(),
            )
            .expect("connector installation");
        PROPAGATE
            .run(core, Split::new(host), (), |app| {
                let conn = Connection::new(app.client(Split::primary));
                let amqp = adapter::Adapter::new(port);
                let target = TEST
                    .try_run(app, conn.observe().ready())
                    .expect("ready drive")
                    .expect("connection ready");
                let lease = TEST
                    .try_run(app, Open::Reserve(amqp, target))
                    .expect("open drive")
                    .expect("channel open");
                let table = Table::new();
                let mut consume = Task::new(amqp.call(
                    target,
                    lease,
                    basic::Consume {
                        queue: short::Name::EMPTY,
                        consumer_tag: short::Short::new(ROOT.1).expect("consumer tag"),
                        no_local: false,
                        ack: ack::Manual,
                        exclusive: false,
                        arguments: &table,
                    },
                ));
                assert!(
                    TEST.try_run(app, TEST.poll_once(Pin::new(&mut consume)))
                        .expect("consume send")
                        .is_none()
                );
                let mut calls = Vec::with_capacity(CANCELLED);
                {
                    let calls = &mut calls;
                    TEST.try_run(
                        app,
                        dope_fiber::fiber!('_ => async move {
                            for _ in 0..CANCELLED {
                                calls.push(Task::new(amqp.call(target, lease, PURGE)));
                                let call = calls.last_mut().expect("queued method");
                                assert!(TEST.poll_once(Pin::new(call)).await.is_none());
                            }
                        }),
                    )
                    .expect("queue methods behind sent consume");
                }
                let barrier = TEST
                    .try_run(app, conn.channels().open(2))
                    .expect("consume observation drive")
                    .expect("completed consume observation");
                let mut waits = [const { fanout::Registration::new() }; CANCELLED];
                drop(calls);
                drop(consume);
                if control {
                    TEST.try_run(
                        app,
                        dope_fiber::fiber!('_ => async move {
                            for _ in 0..=CANCELLED {
                                Yield::new().await;
                            }
                        }),
                    )
                    .expect("queue cancellation");
                    TEST.try_run(
                        app,
                        FlowWaits {
                            channels: amqp.channels(),
                            waits: &mut waits,
                        },
                    )
                    .expect("retired wake targets")
                    .expect("flow subscription");
                    let props = Properties::default();
                    TEST.try_run(
                        app,
                        barrier
                            .basic()
                            .publish(Endpoint::request("", "suffix", &props, &[])),
                    )
                    .expect("input release drive")
                    .expect("input release publish");
                }
                app.drive(
                    GUARD,
                    dope_fiber::fiber!('_ => async move {
                        conn.observe().retired(target.epoch()).await
                            .expect("broker retirement wake");
                    }),
                )
                .unwrap_or_else(|error| panic!("shared quota control={control}: {error:?}"));
            })
            .expect("application lifecycle");
    }
}
