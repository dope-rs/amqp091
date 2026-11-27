use dope::core::driver::route::KeyTag;
use dope::core::driver::schedule::clock;
use dope::manifold::client::close;
use dope::manifold::network::connection::egress;
use dope::manifold::service::bindings::endpoint::State;
use o3::base::cell::{local, region};
use o3::buffer::pool;

use crate::failure::{self, recovery, wire};
use crate::protocol::method;
use crate::protocol::method::conn::CloseRef;
use crate::protocol::wire::frame;
use crate::protocol::wire::text::{resident, short};
use crate::service::content::ops::{FailureOwner, Ops as _};
use crate::service::{self, port};
use crate::state::channel;
use crate::state::conn::{self, phase, status};
use crate::state::{channels, epoch, shared};

pub(crate) trait SessionOps<'o, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, const ID: u8> {
    fn port(&self) -> &'o port::Domain<'r, 'c, 'b, 'd, ID>;
    fn with_shared<R>(
        &self,
        region: &mut region::Token<region::Identity<'d>>,
        f: impl for<'a> FnOnce(&'a mut shared::Edit<'_, 'r, 'c, 'b, 'd, ID>) -> R,
    ) -> R;
    fn with_lease<R>(
        &self,
        region: &mut region::Token<region::Identity<'d>>,
        lease: channels::Lease<'d, ID>,
        f: impl for<'a> FnOnce(&'a mut channel::Session<'r, 'c, 'b, 'd, ID>) -> R,
    ) -> Option<R>;
    fn send_method<S: method::Encode>(
        &self,
        out: &mut egress::Queue<'_, 'd, pool::Cursor>,
        region: &mut region::Token<region::Identity<'d>>,
        id: u16,
        method: &S,
    ) -> Result<(), failure::Error>;
    fn send_pair<A: method::Encode, B: method::Encode>(
        &self,
        out: &mut egress::Queue<'_, 'd, pool::Cursor>,
        region: &mut region::Token<region::Identity<'d>>,
        id: u16,
        first: &A,
        second: &B,
    ) -> Result<(), failure::Error>;
    fn enqueue(
        &self,
        out: &mut egress::Queue<'_, 'd, pool::Cursor>,
        region: &mut region::Token<region::Identity<'d>>,
        frame: pool::Cursor,
    ) -> Result<(), failure::Error> {
        match out.try_enqueue(region, frame) {
            Ok(()) => Ok(()),
            Err(reject) => {
                let (frame, error) = reject.into_parts();
                drop(frame);
                service::Admission::new(self.port()).sync();
                Err(failure::Error::Egress(error))
            }
        }
    }
    fn start_close(
        &mut self,
        close: &mut impl FnMut(close::Directive),
        epoch: epoch::Id<'d, ID>,
        error: failure::Error<resident::Short<'b, 'd>>,
        reply: wire::Reply,
        sink: &mut egress::Queue<'_, 'd, pool::Cursor>,
        region: &mut region::Token<region::Identity<'d>>,
    );
    fn connect(
        &mut self,
        epoch: epoch::Id<'d, ID>,
        state: &mut conn::Transport,
        close: &mut impl FnMut(close::Directive),
        sink: &mut egress::Queue<'_, 'd, pool::Cursor>,
        until: Option<clock::Deadline<'d>>,
        region: &mut region::Token<region::Identity<'d>>,
    );
    fn disconnect(
        &mut self,
        epoch: epoch::Id<'d, ID>,
        reason: close::Reason,
        region: &mut region::Token<region::Identity<'d>>,
    );
}

impl<'o, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, const ID: u8> SessionOps<'o, 'r, 'c, 'b, 'd, ID>
    for State<'o, 'd, service::Port<'r, 'c, 'b, 'd, ID>, service::Logic<'o, 'd, ID>, KeyTag<ID>, 1>
{
    fn port(&self) -> &'o port::Domain<'r, 'c, 'b, 'd, ID> {
        self.root().domain()
    }

    fn with_shared<R>(
        &self,
        region: &mut region::Token<region::Identity<'d>>,
        f: impl for<'a> FnOnce(&'a mut shared::Edit<'_, 'r, 'c, 'b, 'd, ID>) -> R,
    ) -> R {
        self.port().session.write(local::Access::new(region), f)
    }

    fn with_lease<R>(
        &self,
        region: &mut region::Token<region::Identity<'d>>,
        lease: channels::Lease<'d, ID>,
        f: impl for<'a> FnOnce(&'a mut channel::Session<'r, 'c, 'b, 'd, ID>) -> R,
    ) -> Option<R> {
        self.with_shared(region, |shared| {
            shared.routes.project(lease, |view| f(view.channel))
        })
    }

    fn send_method<S: method::Encode>(
        &self,
        out: &mut egress::Queue<'_, 'd, pool::Cursor>,
        region: &mut region::Token<region::Identity<'d>>,
        id: u16,
        m: &S,
    ) -> Result<(), failure::Error> {
        let frame = self.port().encode(|frame| m.write(frame, id))?;
        self.enqueue(out, region, frame)
    }

    fn send_pair<A: method::Encode, B: method::Encode>(
        &self,
        out: &mut egress::Queue<'_, 'd, pool::Cursor>,
        region: &mut region::Token<region::Identity<'d>>,
        id: u16,
        first: &A,
        second: &B,
    ) -> Result<(), failure::Error> {
        let frame = self.port().encode(|frame| {
            first.write(frame, id);
            second.write(frame, id);
        })?;
        self.enqueue(out, region, frame)
    }

    fn start_close(
        &mut self,
        close: &mut impl FnMut(close::Directive),
        epoch: epoch::Id<'d, ID>,
        error: failure::Error<resident::Short<'b, 'd>>,
        reply: wire::Reply,
        sink: &mut egress::Queue<'_, 'd, pool::Cursor>,
        region: &mut region::Token<region::Identity<'d>>,
    ) {
        let broken_frame = matches!(&error, failure::Error::Frame(_));
        let stores = self.port().content.stores();
        let freed = match self.with_shared(region, |shared| {
            shared.connection.try_fail(epoch, error).map(|cause| {
                shared.recovery.reset();
                shared.routes.transport_ended(cause, stores)
            })
        }) {
            Ok(freed) => freed,
            Err(error) => {
                self.fail_session(
                    close,
                    FailureOwner::Immediate(epoch),
                    recovery::Fault::terminal(error),
                    region,
                );
                return;
            }
        };
        self.port().wake_all();
        if let Err(error) = self.wake_route(epoch, freed) {
            self.fail_session(
                close,
                FailureOwner::Immediate(epoch),
                recovery::Fault::terminal(error.into()),
                region,
            );
            return;
        }
        let (code, text) = match reply {
            wire::Reply::Frame => (
                501,
                short::literal!(short::Short::try_new("frame too large")),
            ),
            wire::Reply::Syntax => (502, short::literal!(short::Short::try_new("syntax error"))),
            wire::Reply::Command => (
                503,
                short::literal!(short::Short::try_new("command invalid")),
            ),
            wire::Reply::Channel => (504, short::literal!(short::Short::try_new("channel error"))),
            wire::Reply::Unexpected => (
                505,
                short::literal!(short::Short::try_new("unexpected frame")),
            ),
        };
        if let Err(error) = self.send_method(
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
            self.fail_session(
                close,
                FailureOwner::Immediate(epoch),
                recovery::Fault::session(error),
                region,
            );
        } else if broken_frame {
            close(status::Retirement::Permanent.drain(close::Reason::Protocol));
        }
    }

    fn connect(
        &mut self,
        epoch: epoch::Id<'d, ID>,
        state: &mut conn::Transport,
        close: &mut impl FnMut(close::Directive),
        sink: &mut egress::Queue<'_, 'd, pool::Cursor>,
        until: Option<clock::Deadline<'d>>,
        region: &mut region::Token<region::Identity<'d>>,
    ) {
        let Some(slot) = self.port().causes().reserve() else {
            let failed = self.with_shared(region, |shared| shared.reject(None));
            close(
                status::Retirement::Permanent
                    .abort(close::Reason::Capacity(close::Capacity::Transport)),
            );
            match failed {
                conn::Change::Applied => {
                    self.port().coordination().waiters().wake_state();
                    self.port().coordination().waiters().wake_closed();
                }
                conn::Change::Ignored => {}
            }
            return;
        };
        let stores = self.port().content.stores();
        match self.with_shared(region, |shared| shared.begin(epoch, slot, until, stores)) {
            shared::Start::Ignored => {
                close(
                    status::Retirement::Permanent
                        .abort(close::Reason::Local(close::LocalOrigin::Superseded)),
                );
                return;
            }
            shared::Start::Applied => {}
            shared::Start::Route { epoch } => {
                if let Err(error) = self.wake_route(epoch, channel::Freed::Route) {
                    self.fail_session(
                        close,
                        FailureOwner::Immediate(epoch),
                        recovery::Fault::terminal(error.into()),
                        region,
                    );
                    return;
                }
            }
        }
        let logic = self.logic();
        logic.codec.set_max(logic.config.tune.frame.get());
        let admit = self
            .port()
            .encode(|frame| frame::Encoder::new(frame).preface())
            .and_then(|frame| self.enqueue(sink, region, frame));
        if let Err(error) = admit {
            self.fail_session(
                close,
                FailureOwner::Immediate(epoch),
                recovery::Fault::session(error),
                region,
            );
            return;
        }
        state.phase = phase::Phase::Start;
    }

    fn disconnect(
        &mut self,
        epoch: epoch::Id<'d, ID>,
        reason: close::Reason,
        region: &mut region::Token<region::Identity<'d>>,
    ) {
        let change = self.with_shared(region, |shared| {
            shared.disconnect(epoch, reason.into(), self.port().content.stores())
        });
        if change == conn::Change::Ignored {
            return;
        }
        if let Err(error) = self.port().content.cancel(epoch) {
            self.port().fail(local::Access::new(region), epoch, error);
        }
        self.port().wake_all();
    }
}
