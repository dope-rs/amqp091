use o3::alloc;
use o3::depot::arena::pool::{self, recycle, shared};
use o3::depot::capacity;

use crate::failure;
use crate::protocol::wire::text::resident;

mod lease;
mod outcome;
mod payload;
mod state;

pub use lease::Lease;
pub use outcome::Outcome;
pub(super) use payload::Payload;
pub(crate) use state::State;

#[repr(transparent)]
pub struct Pool<'b, 'd>(recycle::Store<shared::Resident<Payload<'b, 'd>>>);

impl<'b, 'd> Pool<'b, 'd> {
    pub fn try_new(capacity: capacity::Count) -> Result<Self, alloc::Error> {
        recycle::Store::try_new(capacity).map(Self)
    }

    pub fn reserve(&self) -> Option<Reservation<'_, 'b, 'd>> {
        let vacancy = self.0.vacancies().vacancy()?;
        Some(Reservation(vacancy.reserve()))
    }
}

#[repr(transparent)]
pub struct Reservation<'c, 'b, 'd>(pool::raw::Unique<'c, shared::Resident<Payload<'b, 'd>>>);

impl<'c, 'b, 'd> Reservation<'c, 'b, 'd> {
    pub fn commit(
        self,
        version: u64,
        error: failure::Error<resident::Short<'b, 'd>>,
    ) -> Lease<'c, 'b, 'd> {
        Lease::new(self.0.commit(Payload {
            generation: version,
            error,
        }))
    }
}
