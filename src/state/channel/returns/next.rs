use crate::adapter::channel::Returned;
use crate::state::channel::Freed;

pub(crate) enum Next<'c, 'b, 'd> {
    Pending,
    Closed,
    Item {
        returned: Returned<'c, 'b, 'd>,
        freed: Freed,
    },
}
