use std::{mem, task};

use dope_fiber::task::{Fiber, context::PollCall};

use dope::core::driver::schedule::ready::wake;
use dope::core::driver::schedule::ready::wake::fanout;
use dope::manifold::client::port::{Slot, error::Write};
use dope::net::link::egress::Rejection;
use o3::base::cell::region;

use crate::adapter::conn::{Epoch, Ready};
use crate::adapter::{Gate, Wait};
use crate::failure::{self, terminal};
use crate::protocol::method::{Encode, Spec, conn};
use crate::service;
use crate::state::conn::Release;
use crate::state::conn::status::CloseResult;

enum State<'o, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, M, const ID: u8> {
    Send {
        gate: Gate<'o, 'r, 'c, 'b, 'd, ID>,
        method: M,
        credit: Wait<'o, 'c, 'd>,
    },
    Wait {
        core: &'o crate::service::Domain<'r, 'c, 'b, 'd, ID>,
        target: Epoch<'d, ID>,
        wait: fanout::Registration<'o, 'd>,
    },
    Error(failure::Error),
    Done,
}

#[must_use = "a connection command must be polled or dropped"]
pub struct Command<
    'o,
    'r: 'o,
    'c: 'r,
    'b: 'c,
    'd: 'b,
    M: Encode,
    const ID: u8,
    const WAIT: bool = true,
> {
    state: State<'o, 'r, 'c, 'b, 'd, M, ID>,
}

impl<'o, 'r, 'c, 'b, 'd, M: Encode, const ID: u8, const WAIT: bool>
    Command<'o, 'r, 'c, 'b, 'd, M, ID, WAIT>
{
    const RENEW: bool = M::ID.method() == conn::UpdateSecret::ID.method();

    pub(super) fn new(
        core: &'o crate::service::Domain<'r, 'c, 'b, 'd, ID>,
        ready: Ready<'d, ID>,
        method: Result<M, failure::Error>,
    ) -> Self {
        let state = match method {
            Ok(method) => State::Send {
                gate: Gate::new(core, ready),
                method,
                credit: Wait::new(),
            },
            Err(error) => State::Error(error),
        };
        Self { state }
    }

    pub fn poll(
        &mut self,
        access: &mut region::Token<region::Identity<'d>>,
        wake: wake::Address<'d>,
    ) -> task::Poll<Result<(), failure::Runtime<'c, 'b, 'd, ID>>> {
        let error = 'failed: loop {
            match &mut self.state {
                State::Send {
                    gate,
                    method,
                    credit,
                } => {
                    let gate = *gate;
                    let core = gate.core();
                    let target = gate.epoch();
                    let waiters = core.coordination.waiters();
                    match gate.read(access) {
                        service::EpochAccess::Live(state)
                            if state.connection.input.is_ready()
                                && (!Self::RENEW || waiters.renewal.is_idle()) => {}
                        service::EpochAccess::Live(_) => {
                            match credit.input(core.admission(), waiters, &wake) {
                                Ok(()) => return task::Poll::Pending,
                                Err(error) => break 'failed failure::Runtime::from(error),
                            }
                        }
                        service::EpochAccess::Terminal(cause) => break 'failed cause.branded(),
                        service::EpochAccess::Unknown => {
                            break 'failed failure::Runtime::from(failure::Error::Closed);
                        }
                    }
                    'credit: {
                        let Some(mut output) = core.acquire() else {
                            break 'credit;
                        };
                        method.write(&mut output, 0);
                        let frame = match core.encode(output, None) {
                            Ok(frame) => frame,
                            Err(error) => {
                                break 'failed gate.error(access, error.into());
                            }
                        };
                        let error = 'reserve: {
                            let mut storage = mem::MaybeUninit::uninit();
                            let mut slot = match core.reserve(
                                &mut *access,
                                target.raw(),
                                frame,
                                None,
                                &mut storage,
                            ) {
                                Ok(slot) => slot,
                                Err(error) => break 'reserve error,
                            };
                            let result = 'commit: {
                                let (bytes, token) = slot.get_mut().parts();
                                let state = token.borrow_mut(&core.session);
                                if let Err(error) = state.connection.try_frame(bytes.as_ref().len())
                                {
                                    break 'commit Err(error);
                                }
                                if Self::RENEW {
                                    waiters.renewal.start();
                                    Ok(())
                                } else {
                                    state.connection.start_close(target.raw())
                                }
                            };
                            match result {
                                Ok(()) => {
                                    Slot::publish(slot);
                                    if !Self::RENEW {
                                        waiters.wake_flow();
                                    }
                                    if WAIT {
                                        self.state = State::Wait {
                                            core,
                                            target,
                                            wait: fanout::Registration::new(),
                                        };
                                        continue 'failed;
                                    }
                                    self.state = State::Done;
                                    return task::Poll::Ready(Ok(()));
                                }
                                Err(error) => {
                                    drop(slot);
                                    core.sync();
                                    break 'failed gate.error(access, error.into());
                                }
                            }
                        };
                        match error {
                            Write::Rejected(Rejection::Capacity { .. }) => {
                                break 'credit;
                            }
                            Write::Unknown | Write::Inactive => {
                                break 'failed gate.error(access, failure::Error::Closed);
                            }
                            Write::Rejected(cause) => {
                                break 'failed gate.error(access, failure::Error::Egress(cause));
                            }
                        }
                    }
                    match core.admission().wait_credit(credit.credit(), &wake) {
                        Ok(()) => return task::Poll::Pending,
                        Err(error) => break 'failed failure::Runtime::from(error),
                    }
                }
                State::Wait { core, target, wait } => {
                    let waiters = core.coordination.waiters();
                    let status = access.borrow(&core.session).connection.lifecycle.status();
                    let result = if !Self::RENEW {
                        status.close_result(target.raw())
                    } else if waiters.renewal.is_accepted() {
                        CloseResult::Complete
                    } else if status.ready() == Some(target.raw())
                        && core.transport.is_active(target.raw())
                    {
                        CloseResult::Pending
                    } else {
                        status
                            .terminal(target.raw())
                            .map_or(CloseResult::Unknown, CloseResult::Terminal)
                    };
                    match result {
                        CloseResult::Pending => {}
                        CloseResult::Complete => {
                            if Self::RENEW {
                                waiters.renewal.finish();
                                waiters.wake_flow();
                            }
                            self.state = State::Done;
                            return task::Poll::Ready(Ok(()));
                        }
                        CloseResult::Terminal(cause) => {
                            break 'failed terminal::Outcome::retain(cause).branded();
                        }
                        CloseResult::Unknown => {
                            break 'failed failure::Runtime::from(failure::Error::Closed);
                        }
                    }
                    let watch = if Self::RENEW {
                        waiters.watch_flow(wait, &wake)
                    } else {
                        waiters.watch_close(wait, &wake)
                    };
                    match watch {
                        Ok(()) => return task::Poll::Pending,
                        Err(error) => break 'failed failure::Runtime::from(error),
                    }
                }
                State::Error(error) => {
                    break 'failed failure::Runtime::from(mem::replace(
                        error,
                        failure::Error::Polled,
                    ));
                }
                State::Done => break 'failed failure::Runtime::from(failure::Error::Polled),
            }
        };
        *self = Self { state: State::Done };
        task::Poll::Ready(Err(error))
    }
}

impl<'c, 'b, 'd, M: Encode + Unpin, const ID: u8, const WAIT: bool> Fiber<'d>
    for Command<'_, '_, 'c, 'b, 'd, M, ID, WAIT>
{
    type Output = Result<(), failure::Runtime<'c, 'b, 'd, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let wake = context.completion();
        let access = context.region_token();
        Self::poll(this.get_mut(), access, wake)
    }
}

impl<M: Encode, const ID: u8, const WAIT: bool> Drop for Command<'_, '_, '_, '_, '_, M, ID, WAIT> {
    fn drop(&mut self) {
        match &mut self.state {
            State::Send { gate, credit, .. } => credit.cancel(gate.core().admission()),
            State::Wait { core, .. } if Self::RENEW => {
                let waiters = core.coordination.waiters();
                if let Release::Idle = waiters.renewal.release() {
                    waiters.wake_flow();
                }
            }
            _ => {}
        }
    }
}

const _: () = assert!(
    mem::size_of::<Command<'_, '_, '_, '_, '_, conn::CloseRef<'_>, 0>>()
        == 9 * mem::size_of::<usize>()
);
