use dope::core::driver::schedule::clock;
use dope::manifold::client::close::Request as _;
use dope::manifold::client::{close, conn::Closing};
use dope::manifold::network::conn::egress::metadata::Queue;
use o3::base::cell::region;

use crate::RouteId;
use crate::failure::{self, recovery, wire};
use crate::protocol::method::Encode;
use crate::protocol::method::conn::CloseRef;
use crate::protocol::method::conn::{self, Open, Start, StartOk, Tune, TuneOk};
use crate::protocol::wire::text::{resident, short};
use crate::protocol::wire::{Writer, frame};
use crate::service::content::ops::FailureOwner;
use crate::state::channel;
use crate::state::conn::{Change, Transport, phase, status};
use crate::state::shared;
use crate::{config, protocol, service};

fn writer<const ID: u8>(
    port: &service::Domain<'_, '_, '_, '_, ID>,
) -> Result<Writer, failure::Error> {
    port.acquire()
        .ok_or_else(|| failure::Error::Capacity(wire::Capacity::OutboundBuffer))
}

pub(in crate::service) fn send<'d, S: Encode, const ID: u8>(
    port: &service::Domain<'_, '_, '_, 'd, ID>,
    out: &mut Queue<'_, 'd, service::Frame>,
    region: &mut region::Token<region::Identity<'d>>,
    id: u16,
    m: &S,
) -> Result<(), failure::Error> {
    let mut output = writer(port)?;
    m.write(&mut output, id);
    enqueue(port, out, region, output)
}

fn enqueue<'d, const ID: u8>(
    port: &service::Domain<'_, '_, '_, 'd, ID>,
    out: &mut Queue<'_, 'd, service::Frame>,
    region: &mut region::Token<region::Identity<'d>>,
    output: Writer,
) -> Result<(), failure::Error> {
    let frame = port.encode(output, None)?;
    match out.try_enqueue(region, frame) {
        Ok(()) => Ok(()),
        Err(reject) => {
            let (frame, error) = reject.into_parts();
            drop(frame);
            port.sync();
            Err(failure::Error::Egress(error))
        }
    }
}

pub(in crate::service) fn start_close<'b, 'd, const ID: u8>(
    logic: &mut service::Logic<'_, '_, '_, 'b, 'd, ID>,
    close: &Closing,
    epoch: RouteId<'d, ID>,
    error: failure::Error<resident::Short<'b, 'd>>,
    reply: wire::Reply,
    sink: &mut Queue<'_, 'd, service::Frame>,
    region: &mut region::Token<region::Identity<'d>>,
) {
    let frame = matches!(&error, failure::Error::Frame(_));
    let stores = logic.port().content.stores();
    let freed = {
        let shared = logic.shared(region);
        shared.try_fail(epoch, error, stores)
    };
    let freed = match freed {
        Ok(freed) => freed,
        Err(error) => {
            FailureOwner::Immediate(epoch).fail(
                logic,
                close,
                recovery::Fault::terminal(error),
                region,
            );
            return;
        }
    };
    logic.port().wake_all();
    if let Err(error) = logic.port().content.wake_route(epoch, freed) {
        FailureOwner::Immediate(epoch).fail(
            logic,
            close,
            recovery::Fault::terminal(error.into()),
            region,
        );
        return;
    }
    let (code, text) = match reply {
        wire::Reply::Frame => (
            501,
            crate::short_literal!(short::Short::try_new("frame error")),
        ),
        wire::Reply::Syntax => (
            502,
            crate::short_literal!(short::Short::try_new("syntax error")),
        ),
        wire::Reply::Command => (
            503,
            crate::short_literal!(short::Short::try_new("command invalid")),
        ),
        wire::Reply::Channel => (
            504,
            crate::short_literal!(short::Short::try_new("channel error")),
        ),
        wire::Reply::Unexpected => (
            505,
            crate::short_literal!(short::Short::try_new("unexpected frame")),
        ),
    };
    if let Err(error) = send(
        logic.port(),
        sink,
        region,
        0,
        &CloseRef {
            reply_code: code,
            reply_text: text,
            class_id: 0,
            method_id: 0,
        },
    ) {
        FailureOwner::Immediate(epoch).fail(logic, close, recovery::Fault::session(error), region);
    } else if frame {
        close.request(status::Retirement::Permanent.drain(close::Reason::Protocol));
    }
}

pub(in crate::service) fn connect<'d, const ID: u8>(
    logic: &mut service::Logic<'_, '_, '_, '_, 'd, ID>,
    epoch: RouteId<'d, ID>,
    state: &mut Transport,
    close: &Closing,
    sink: &mut Queue<'_, 'd, service::Frame>,
    until: Option<clock::Deadline<'d>>,
    region: &mut region::Token<region::Identity<'d>>,
) {
    let Some(slot) = logic.port().causes().reserve() else {
        let failed = logic.shared(region).reject(None);
        close.request(
            status::Retirement::Permanent
                .abort(close::Reason::Capacity(close::Capacity::Transport)),
        );
        match failed {
            Change::Applied => {
                logic.port().coordination.waiters().wake_state();
                logic.port().coordination.waiters().wake_closed();
            }
            Change::Ignored => {}
        }
        return;
    };
    let stores = logic.port().content.stores();
    match logic.shared(region).begin(epoch, slot, until, stores) {
        shared::Start::Ignored => {
            close.request(
                status::Retirement::Permanent
                    .abort(close::Reason::Local(close::LocalOrigin::Superseded)),
            );
            return;
        }
        shared::Start::Applied => {}
        shared::Start::Route { epoch } => {
            if let Err(error) = logic
                .port()
                .content
                .wake_route(epoch, channel::Freed::Route)
            {
                FailureOwner::Immediate(epoch).fail(
                    logic,
                    close,
                    recovery::Fault::terminal(error.into()),
                    region,
                );
                return;
            }
        }
    }
    logic.port().coordination.waiters().renewal.restart();
    logic.codec.set_max(logic.config.tune.frame.get());
    let admit = match writer(logic.port()) {
        Ok(mut output) => {
            frame::preface(&mut output);
            enqueue(logic.port(), sink, region, output)
        }
        Err(error) => Err(error),
    };
    if let Err(error) = admit {
        FailureOwner::Immediate(epoch).fail(logic, close, recovery::Fault::session(error), region);
        return;
    }
    state.phase = phase::Phase::Start;
}

pub(in crate::service) fn disconnect<'d, const ID: u8>(
    logic: &mut service::Logic<'_, '_, '_, '_, 'd, ID>,
    epoch: RouteId<'d, ID>,
    reason: close::Reason,
    region: &mut region::Token<region::Identity<'d>>,
) {
    let stores = logic.port().content.stores();
    let change = logic
        .shared(region)
        .disconnect(epoch, reason.into(), stores);
    if change == Change::Ignored {
        return;
    }
    if let Err(error) = logic.port().content.cancel(epoch) {
        logic.port().fail(region, epoch, error);
    }
    logic.port().wake_all();
}

fn start<'d, const ID: u8>(
    logic: &service::Logic<'_, '_, '_, '_, 'd, ID>,
    start: &Start,
    state: &mut Transport,
    out: &mut Queue<'_, 'd, service::Frame>,
    region: &mut region::Token<region::Identity<'d>>,
) -> Result<(), failure::Error> {
    let config = logic.config;
    if (start.version_major, start.version_minor) != (0, 9) {
        return Err(failure::Error::Version {
            major: start.version_major,
            minor: start.version_minor,
        });
    }
    let auth = config.auth.name();
    if !start
        .mechanisms()
        .split(' ')
        .any(|item| item == auth.value())
    {
        return Err(failure::Error::UnsupportedMechanism);
    }
    if !start
        .locales()
        .split(' ')
        .any(|locale| !locale.is_empty() && locale == config.auth.locale.as_ref())
    {
        return Err(failure::Error::UnsupportedLocale);
    }
    let locale = config.auth.locale.as_short();
    let response = config.auth.response.as_long();
    send(
        logic.port(),
        out,
        region,
        0,
        &StartOk {
            client_properties: &config.properties,
            mechanism: auth,
            response,
            locale,
        },
    )?;
    state.phase = phase::Phase::Tune;
    Ok(())
}

fn tune<'d, const ID: u8>(
    logic: &mut service::Logic<'_, '_, '_, '_, 'd, ID>,
    tune: &Tune,
    state: &mut Transport,
    out: &mut Queue<'_, 'd, service::Frame>,
    region: &mut region::Token<region::Identity<'d>>,
) -> Result<(), failure::Error> {
    let config = logic.config;
    if tune.frame_max != 0 && tune.frame_max < config::Frame::MIN {
        return Err(failure::Error::Protocol(wire::Fault::TuneFrame {
            actual: tune.frame_max,
            min: config::Frame::MIN,
        }));
    }
    let agreed = protocol::Negotiated {
        channel_max: match (config.tune.channel_max, tune.channel_max) {
            (0, server) => server,
            (client, 0) => client,
            (client, server) => client.min(server),
        },
        frame_max: match (config.tune.frame.get(), tune.frame_max) {
            (client, 0) => client,
            (client, server) => client.min(server),
        },
        heartbeat: match (config.tune.heartbeat, tune.heartbeat) {
            (0, server) => server,
            (client, 0) => client,
            (client, server) => client.min(server),
        },
    };
    state.negotiated = agreed;
    logic.codec.set_max(agreed.frame_max);
    logic.shared(region).connection.set_tune(agreed);
    let mut output = writer(logic.port())?;
    TuneOk {
        channel_max: agreed.channel_max,
        frame_max: agreed.frame_max,
        heartbeat: agreed.heartbeat,
    }
    .write(&mut output, 0);
    Open {
        virtual_host: config.auth.virtual_host.as_short(),
    }
    .write(&mut output, 0);
    enqueue(logic.port(), out, region, output)?;
    state.phase = phase::Phase::Open;
    Ok(())
}

pub(in crate::service) fn receive<'d, const ID: u8>(
    logic: &mut service::Logic<'_, '_, '_, '_, 'd, ID>,
    server: conn::Event<'_, 'd>,
    epoch: RouteId<'d, ID>,
    state: &mut Transport,
    close: &Closing,
    out: &mut Queue<'_, 'd, service::Frame>,
    region: &mut region::Token<region::Identity<'d>>,
) -> Result<(), failure::Error> {
    use conn::{CloseOk, SecureOk};

    let config = logic.config;
    match server {
        conn::Event::Start(hello) => start(logic, &hello, state, out, region),
        conn::Event::Secure(_) => send(
            logic.port(),
            out,
            region,
            0,
            &SecureOk {
                response: config.auth.response.as_long(),
            },
        ),
        conn::Event::Tune(agreed) => tune(logic, &agreed, state, out, region),
        conn::Event::Open(_) => {
            state.phase = phase::Phase::Ready;
            logic.shared(region).mark_open(epoch)?;
            logic.port().coordination.waiters().wake_state();
            Ok(())
        }
        conn::Event::Close(remote) => {
            let failure = recovery::Fault::connection(failure::Error::Server {
                reply_code: remote.reply_code,
                reply_text: remote.reply_text.into(),
                class_id: remote.class_id,
                method_id: remote.method_id,
            });
            let owner = FailureOwner::reply(epoch, send(logic.port(), out, region, 0, &CloseOk));
            owner.fail(logic, close, failure, region);
            Ok(())
        }
        conn::Event::CloseOk(_) => {
            let stores = logic.port().content.stores();
            let shared = logic.shared(region);
            let freed = shared.finish_close(epoch, close, stores)?;
            logic.port().content.wake_route(epoch, freed)?;
            logic.port().coordination.waiters().wake_closed();
            Ok(())
        }
        conn::Event::Blocked(b) => {
            logic.shared(region).connection.block(b.reason);
            Ok(())
        }
        conn::Event::Unblocked(_) => {
            logic.shared(region).connection.unblock();
            logic.port().coordination.waiters().wake_flow();
            Ok(())
        }
        conn::Event::UpdateOk(_) => {
            let waiters = logic.port().coordination.waiters();
            waiters.renewal.complete();
            waiters.wake_flow();
            Ok(())
        }
    }
}
