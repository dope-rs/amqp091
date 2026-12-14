use std::task::Poll;

use dope::core::driver::schedule::app;
use dope::manifold::client::close;
use o3::base::cell::region;
use o3::depot::arena::slab::key;

use crate::adapter::channel;
use crate::service::cancel::Registry;
use crate::state::channel::cancel::Outcome;
use crate::state::channel::cancel::lanes;
use crate::state::channel::methods;
use crate::{failure, service};

pub(super) fn run<'d, const ID: u8>(
    endpoint: &mut service::Logic<'_, '_, '_, '_, 'd, ID>,
    work: app::Work<'_, 'd>,
    region: &mut region::Token<region::Identity<'d>>,
) {
    'turn: loop {
        let shared = endpoint.shared(region);
        let target = if shared.connection.input.is_ready() {
            shared.connection.lifecycle.status().epoch()
        } else {
            None
        };
        let cancels = &endpoint.port().coordination.cancellations;
        let Some(work) = work.lease() else {
            if target.is_some() && cancels.has_control() {
                work.defer();
            }
            return;
        };
        let mut kind = cancels.cursor.get();
        let mut left = lanes::Kind::COUNT;
        let (lease, kind, id) = loop {
            if kind == lanes::Kind::Control
                && let Some(target) = target
                && let Some(retry) = cancels.control()
            {
                cancels.cursor.set(Registry::<ID>::advance(kind));
                let _turn = work.commit();
                let lease = retry.lease();
                let next = endpoint
                    .shared(region)
                    .routes
                    .project(lease)
                    .and_then(|view| view.channel.method_state().methods.next::<false>().1);
                let result = match next {
                    Some(next) => endpoint.port().send_control(region, target, lease, next),
                    None => Ok(Poll::Ready(())),
                };
                match result {
                    Ok(Poll::Pending) => return,
                    Ok(Poll::Ready(())) => retry.complete(),
                    Err(cause) => {
                        retry.complete();
                        endpoint.port().fail(region, target, cause);
                    }
                }
                continue 'turn;
            }
            let next = match kind {
                lanes::Kind::Control => None,
                kind => cancels.next(kind),
            };
            if let Some(active) = next {
                cancels.cursor.set(Registry::<ID>::advance(kind));
                break (active.lease, kind, active.identity);
            }
            kind = Registry::<ID>::advance(kind);
            left -= 1;
            if left == 0 {
                return;
            }
        };
        let _turn = work.commit();
        let shared = endpoint.shared(region);
        let Some(view) = shared.routes.project(lease) else {
            continue;
        };
        let Some(out) = view.channel.cancel().reap(kind, id) else {
            continue;
        };
        if matches!(&out, Outcome::Method(_)) {
            endpoint.port().admission().wake_channel(view.lane);
        }
        let ready = shared.connection.lifecycle.status().ready();
        match out {
            Outcome::Method(Err(failure::Error::Method(cause)))
                if matches!(
                    cause.error(),
                    key::Observation::Free { .. }
                        | key::Observation::Generation { .. }
                        | key::Observation::Retired { .. }
                ) =>
            {
                shared.routes.collect(lease);
            }
            Outcome::Method(Err(error)) => match ready {
                Some(target) => endpoint.port().fail(region, target, error),
                None => shared.routes.collect(lease),
            },
            Outcome::Method(Ok(result)) => {
                if let Some((next, target)) = result.control.zip(ready)
                    && let Err(cause) = endpoint.port().send_control(region, target, lease, next)
                {
                    endpoint.port().fail(region, target, cause);
                    continue;
                }
                match result.action {
                    methods::DetachAction::RetireConsumer(key) => {
                        endpoint
                            .port()
                            .retire(region, channel::Lease::from_raw(lease), key);
                    }
                    methods::DetachAction::CloseAbandonedOpen => {
                        endpoint
                            .port()
                            .close(region, channel::Lease::from_raw(lease));
                    }
                    methods::DetachAction::None => endpoint.shared(region).routes.collect(lease),
                }
            }
            Outcome::Consumer(key) => {
                endpoint
                    .port()
                    .retire(region, channel::Lease::from_raw(lease), key);
            }
            Outcome::Publish => match ready {
                Some(target) => {
                    let retire = shared.retire(
                        target,
                        failure::Reason::Local(close::LocalOrigin::OperationCancelled),
                    );
                    endpoint
                        .port()
                        .transport
                        .close(target, retire.abort(close::Reason::Protocol));
                    endpoint.port().coordination.waiters().wake_all();
                }
                None => shared.routes.collect(lease),
            },
            Outcome::Confirm | Outcome::Reservation => shared.routes.collect(lease),
        }
    }
}
