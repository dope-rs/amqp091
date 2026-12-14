use dope_fiber::session::Drive as _;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::time;

use dope::core::driver::route::KeyTag;
use dope::core::driver::schedule::clock::timer;
use dope::core::driver::settings;
use dope::core::executor::{self, drive, session};
use dope::manifold::app::env::Bundle;
use dope::manifold::client::conn::engine;
use dope::manifold::client::side;
use dope::manifold::network::wire::Identity;
use dope::manifold::service::bindings::failures;
use dope::manifold::service::{self, discover, sync};
use dope::manifold::timing;
use dope::net::tcp::Tcp;
use dope_amqp091::service::{Logic, Port};
use dope_amqp091_fiber::conn::Connection;
use dope_fiber::task::{Fiber, context::PollCall};
use dope_test::reclaim::Events;
use std::task;

type Installed<'app, 'env, 'o, 'r, 'c, 'b, 'd, const ID: u8, P, Q> = session::App<
    'app,
    'env,
    'd,
    engine::Machine<
        'd,
        'd,
        engine::Bundle<
            KeyTag<ID>,
            Logic<'o, 'r, 'c, 'b, 'd, ID>,
            service::Pool<'d, KeyTag<ID>, Tcp, sync::Preserve, SocketAddr, 1, discover::Silent<1>>,
            Bundle<Tcp, Identity, P>,
            side::Disabled,
            failures::External<()>,
        >,
    >,
    Events,
    Q,
>;

struct Shutdown;

impl<'d> Fiber<'d> for Shutdown {
    type Output = Infallible;

    fn poll(_: PollCall<'_, '_, 'd, Self>) -> task::Poll<Infallible> {
        task::Poll::Pending
    }
}

/// One installed AMQP application whose handles cannot outlive its driver domain.
pub struct Scope<
    'borrow,
    'app: 'borrow,
    'env: 'd,
    'o: 'app,
    'r: 'o,
    'c: 'r,
    'b: 'c,
    'd: 'b,
    const ID: u8,
    P,
    Q = (),
> where
    P: settings::Profile + timing::Policy,
{
    app: &'borrow mut Installed<'app, 'env, 'o, 'r, 'c, 'b, 'd, ID, P, Q>,
    port: &'o Port<'r, 'c, 'b, 'd, ID>,
    deadline: time::Duration,
}

impl<'borrow, 'app, 'env, 'o, 'r, 'c, 'b, 'd, const ID: u8, P, Q>
    Scope<'borrow, 'app, 'env, 'o, 'r, 'c, 'b, 'd, ID, P, Q>
where
    P: settings::Profile + timing::Policy,
    Q: executor::Startup,
{
    pub(super) const fn new(
        app: &'borrow mut Installed<'app, 'env, 'o, 'r, 'c, 'b, 'd, ID, P, Q>,
        port: &'o Port<'r, 'c, 'b, 'd, ID>,
        deadline: time::Duration,
    ) -> Self {
        Self {
            app,
            port,
            deadline,
        }
    }

    pub fn connection(
        &mut self,
    ) -> Connection<'app, 'o, 'r, 'c, 'b, 'd, &'o Port<'r, 'c, 'b, 'd, ID>, ID> {
        Connection::new(self.app.root_client())
    }

    pub const fn port(&self) -> &'o Port<'r, 'c, 'b, 'd, ID> {
        self.port
    }

    pub fn timer(&self) -> timer::Timer<'d> {
        self.port.timer()
    }

    pub fn block_on<F>(&mut self, fiber: F) -> Result<F::Output, drive::Error>
    where
        F: Fiber<'d>,
    {
        self.app.drive(self.deadline, fiber)
    }

    pub fn shutdown<F>(&mut self, fiber: F) -> Result<Option<F::Output>, drive::Error>
    where
        F: Fiber<'d>,
    {
        let mut output = None;
        let target = &mut output;
        let result = self.block_on(dope_fiber::fiber!('d => async move {
            *target = Some(fiber.await);
            Shutdown.await
        }));
        match result {
            Err(drive::Error::Shutdown) => Ok(output),
            Err(error) => Err(error),
            Ok(never) => match never {},
        }
    }
}
