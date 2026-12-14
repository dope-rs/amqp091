use crate::service::content::pending::Lease;
use crate::state::channel::Freed;

#[must_use]
pub(crate) enum Next<'c, 'b, 'd> {
    Unavailable,
    Pending,
    Closed,
    Delivery {
        delivery: Lease<'c, 'b, 'd>,
        freed: Freed,
    },
}
