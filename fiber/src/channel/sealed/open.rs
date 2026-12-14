use std::{pin::Pin, task};

use dope_amqp091::adapter::channel::Reservation;
use dope_amqp091::adapter::{Handle, conn, method};
use dope_amqp091::failure;
use dope_amqp091::protocol::method::{Op, channel};
use dope_fiber::task::{Fiber, context::PollCall};

use crate::channel::Channel;

#[pin_project::pin_project(project_replace = Retired)]
enum State<'o, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, const ID: u8, A: conn::Scope<'d, ID>> {
    Ready {
        id: u16,
        wait: A::Wait<'o>,
    },
    Method {
        slot: Reservation<'o, 'c, 'd, ID>,
        #[pin]
        call: method::Call<'o, 'r, 'c, 'b, 'd, ID, channel::Open>,
    },
    Done,
}

#[pin_project::pin_project]
pub(crate) struct Open<
    'app,
    'o: 'app,
    'r: 'o,
    'c: 'r,
    'b: 'c,
    'd: 'b,
    B: ?Sized,
    const ID: u8,
    A: conn::Scope<'d, ID>,
    const EXACT: bool,
> {
    handle: Handle<'app, 'o, 'r, 'c, 'b, 'd, B, ID>,
    scope: A,
    state: State<'o, 'r, 'c, 'b, 'd, ID, A>,
}

impl<'app, 'o, 'r, 'c, 'b, 'd, B: ?Sized, const ID: u8, A: conn::Scope<'d, ID>, const EXACT: bool>
    Open<'app, 'o, 'r, 'c, 'b, 'd, B, ID, A, EXACT>
{
    pub(crate) fn new(handle: Handle<'app, 'o, 'r, 'c, 'b, 'd, B, ID>, scope: A, id: u16) -> Self {
        Self {
            handle,
            scope,
            state: State::Ready {
                id,
                wait: A::Wait::default(),
            },
        }
    }
}

impl<'app, 'o, 'r, 'c, 'b, 'd, B: ?Sized, const ID: u8, A: conn::Scope<'d, ID>, const EXACT: bool>
    Fiber<'d> for Open<'app, 'o, 'r, 'c, 'b, 'd, B, ID, A, EXACT>
{
    type Output =
        Result<Channel<'app, 'o, 'r, 'c, 'b, 'd, B, ID, A>, failure::Runtime<'c, 'b, 'd, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let this = this.project();
        let stage = this.state;
        let amqp = this.handle.adapter();
        let wake = context.completion();
        let token = context.region_token();
        let error = loop {
            match stage {
                State::Ready { id, wait } => {
                    let target = match task::ready!(this.scope.poll(
                        amqp.connection().observe(),
                        wait,
                        &mut *token,
                        wake
                    )) {
                        Ok(target) => target,
                        Err(error) => break error,
                    };
                    let slot = if EXACT {
                        amqp.channels().reserve(token, target, *id)
                    } else {
                        amqp.channels().next(token, target)
                    };
                    let slot = match slot {
                        Ok(slot) => slot,
                        Err(error) => break error,
                    };
                    let call = amqp.call(target, slot.lease(), channel::Open);
                    *stage = State::Method { slot, call };
                }
                State::Method { call, .. } => {
                    let result = task::ready!(Op::poll(call, token, wake));
                    let Retired::Method { slot, .. } = Pin::new(stage).project_replace(State::Done)
                    else {
                        unreachable!("method");
                    };
                    return task::Poll::Ready(match result {
                        Ok(()) => Ok(Channel {
                            handle: *this.handle,
                            lease: slot.commit(),
                            access: *this.scope,
                        }),
                        Err(error) => {
                            amqp.channels().release(token, slot);
                            Err(error)
                        }
                    });
                }
                State::Done => break failure::Runtime::from(failure::Error::Polled),
            }
        };
        *stage = State::Done;
        task::Poll::Ready(Err(error))
    }
}
