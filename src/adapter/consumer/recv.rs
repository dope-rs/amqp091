use std::{mem, task};

use dope_fiber::task::{Fiber, context::PollCall};

use dope::core::driver::schedule::ready::wake;
use dope::core::driver::schedule::ready::wake::fanout;
use o3::base::cell::region;

use crate::adapter::{Gate, conn, consumer};
use crate::state::channel::{Freed, Phase, consumer::delivery::Next};
use crate::{failure, service};

/// One allocation-free receive bound to a logical consumer lease.
pub struct Recv<'recv, 'o, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, const ID: u8, M: consumer::Mode> {
    lease: Option<&'recv mut consumer::Consumer<'o, 'r, 'c, 'b, 'd, ID, M>>,
    wait: fanout::Registration<'o, 'd>,
}

impl<'o, 'r, 'c, 'b, 'recv, 'd, const ID: u8, M: consumer::Mode>
    Recv<'recv, 'o, 'r, 'c, 'b, 'd, ID, M>
{
    pub(super) const fn new(
        lease: &'recv mut consumer::Consumer<'o, 'r, 'c, 'b, 'd, ID, M>,
    ) -> Self {
        Self {
            lease: Some(lease),
            wait: fanout::Registration::new(),
        }
    }

    pub fn poll(
        &mut self,
        access: &mut region::Token<region::Identity<'d>>,
        wake: wake::Address<'d>,
    ) -> task::Poll<
        Result<
            Option<consumer::Delivery<'o, 'r, 'c, 'b, 'd, ID, M>>,
            failure::Runtime<'c, 'b, 'd, ID>,
        >,
    > {
        loop {
            let Some(lease) = self.lease.as_deref_mut() else {
                return task::Poll::Ready(Err(failure::Runtime::from(failure::Error::Polled)));
            };
            let Some(key) = lease.key.occupied() else {
                self.lease = None;
                return task::Poll::Ready(Ok(None));
            };
            let Some(ready) = lease.ready else {
                let watch = conn::Observe { core: lease.core };
                match watch.poll_ready(access, &mut self.wait, wake) {
                    task::Poll::Pending => return task::Poll::Pending,
                    task::Poll::Ready(Ok(ready)) => {
                        lease.ready = Some(ready);
                        continue;
                    }
                    task::Poll::Ready(Err(error)) => {
                        self.lease = None;
                        return task::Poll::Ready(Err(error));
                    }
                }
            };
            let polled = 'delivery: {
                let origin =
                    consumer::Origin(consumer::Receipt::new(lease.core, ready, lease.channel));
                let stores = lease.core.content.stores().deliveries();
                let session = match Gate::new(lease.core, ready).with(access) {
                    service::EpochAccess::Live(state) => state,
                    service::EpochAccess::Terminal(cause) => break 'delivery Err(cause.branded()),
                    service::EpochAccess::Unknown => {
                        break 'delivery Err(failure::Runtime::from(failure::Error::Closed));
                    }
                };
                let Some(route) = session.routes.project(lease.channel.raw()) else {
                    break 'delivery Err(failure::Runtime::from(failure::Error::Closed));
                };
                let (poll, freed) =
                    match route
                        .channel
                        .consumers()
                        .next(key.get().raw(), wake, stores)
                    {
                        Next::Unavailable => {
                            break 'delivery Err(failure::Runtime::from(failure::Error::Closed));
                        }
                        Next::Pending => (task::Poll::Pending, Freed::Available),
                        Next::Closed => {
                            if route.channel.control().phase == Phase::Closed {
                                break 'delivery Err(failure::Runtime::from(
                                    failure::Error::Closed,
                                ));
                            }
                            let freed = route.channel.consumers().detach(key.get().raw(), stores);
                            (task::Poll::Ready(None), freed)
                        }
                        Next::Delivery { delivery, freed } => (
                            task::Poll::Ready(Some(consumer::Delivery::new(delivery, origin, ()))),
                            freed,
                        ),
                    };
                if let Err(error) = lease.core.content.wake_route(ready.epoch().raw(), freed) {
                    break 'delivery Err(failure::Runtime::from(error));
                }
                Ok(poll)
            };
            match polled {
                Ok(task::Poll::Pending) => return task::Poll::Pending,
                Ok(task::Poll::Ready(item)) => {
                    if item.is_none() {
                        let (key, _) = key.take();
                        key.complete();
                    }
                    self.lease = None;
                    return task::Poll::Ready(Ok(item));
                }
                Err(error) => {
                    lease.ready = None;
                    let watch = conn::Observe { core: lease.core };
                    match watch.poll_ready(access, &mut self.wait, wake) {
                        task::Poll::Pending => return task::Poll::Pending,
                        task::Poll::Ready(Ok(live)) => {
                            if live != ready {
                                lease.ready = Some(live);
                            } else {
                                self.lease = None;
                                return task::Poll::Ready(Err(error));
                            }
                        }
                        task::Poll::Ready(Err(error)) => {
                            self.lease = None;
                            return task::Poll::Ready(Err(error));
                        }
                    }
                }
            }
        }
    }
}

impl<'o, 'r, 'c, 'b, 'd, const ID: u8, M: consumer::Mode> Fiber<'d>
    for Recv<'_, 'o, 'r, 'c, 'b, 'd, ID, M>
{
    type Output = Result<
        Option<consumer::Delivery<'o, 'r, 'c, 'b, 'd, ID, M>>,
        failure::Runtime<'c, 'b, 'd, ID>,
    >;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let wake = context.completion();
        let access = context.region_token();
        Self::poll(this.get_mut(), access, wake)
    }
}

const _: () = {
    assert!(
        mem::size_of::<
            Option<&mut consumer::Consumer<'static, 'static, 'static, 'static, 'static, 0>>,
        >() == mem::size_of::<usize>()
    );
    assert!(
        mem::size_of::<
            Recv<
                'static,
                'static,
                'static,
                'static,
                'static,
                'static,
                0,
                crate::message::ack::Manual,
            >,
        >() == 3 * mem::size_of::<usize>()
    );
};
