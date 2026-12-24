use crate::{
    conn::call,
    lane::{limits, query},
    wire,
};
use dope::queue;
use dope_fiber::ask;

/// a method whose reply says no more than that it was done
pub(super) struct Told<M>(pub(super) call::Call<M>);

impl<M: wire::Frame> ask::Shape<query::Amqp> for Told<M> {
    type Up = ask::Noted;
    type View<'l> = ();
    type Owned = ();
    type Error = crate::Error;

    fn view(
        reply: Result<Option<limits::Limits>, crate::Error>,
        _: &[u8],
    ) -> Result<(), crate::Error> {
        reply?;
        Ok(())
    }

    fn to_owned((): ()) -> Result<(), crate::Error> {
        Ok(())
    }

    fn is_kept(&self) -> bool {
        false
    }
}

impl<M: wire::Frame> ask::Note<crate::Error> for Told<M> {
    fn note(
        &self,
        from: usize,
        space: &mut queue::Space<'_>,
    ) -> Result<Option<usize>, crate::Error> {
        self.0.note(from, space)
    }
}
