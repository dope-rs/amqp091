use std::task;

use dope_fiber::task::{Fiber, Task, context::PollCall};
use dope_test::alloc::Tracker;

#[pin_project::pin_project]
pub struct Commit<F>(#[pin] pub Task<F>);

impl<'d, F: Fiber<'d>> Fiber<'d> for Commit<F> {
    type Output = F::Output;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, admit) = call.into_admit();
        Tracker::no_alloc(|| admit.poll(this.project().0).0)
    }
}

#[pin_project::pin_project]
pub struct Cancel<F> {
    #[pin]
    pub(crate) send: Task<F>,
    pub(crate) first: bool,
}

impl<'d, F: Fiber<'d>> Fiber<'d> for Cancel<F> {
    type Output = ();

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<()> {
        let (this, admit) = call.into_admit();
        let this = this.project();
        if *this.first {
            *this.first = false;
            let (result, _) = admit.poll(this.send);
            assert!(result.is_pending(), "pending method must block publish");
            task::Poll::Pending
        } else {
            task::Poll::Ready(())
        }
    }
}

#[pin_project::pin_project]
pub struct Release<F, G> {
    #[pin]
    pub(crate) send: Task<F>,
    pub(crate) guard: Option<G>,
}

impl<'d, F: Fiber<'d>, G> Fiber<'d> for Release<F, G> {
    type Output = F::Output;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, admit) = call.into_admit();
        let this = this.project();
        let (result, _) = admit.poll(this.send);
        if let Some(guard) = this.guard.take() {
            assert!(result.is_pending(), "pending method must block publish");
            drop(guard);
        }
        result
    }
}
