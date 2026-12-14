use o3::mem::slot;

use crate::adapter::channel::Returned;
use crate::protocol::method::pulls;
use crate::service::content::pending::{Pending, Route};
use crate::service::content::{Store, entry};
use crate::state::channel::{
    consumer::{self, delivery},
    returns,
};

mod lease;

pub(crate) use lease::Lease;

pub(crate) fn publish<'r, 'c, 'b, 'd, const ID: u8>(
    pending: slot::Occupied<'_, Pending<'r, 'c, 'b, 'd>, (), slot::Tagged>,
    store: &Store<'r, 'c, 'b, 'd, ID>,
    inbox: &mut consumer::Set<'b, 'd, ID>,
    returns: &mut returns::Queue<'c>,
    returned: &'r returns::Store<'c, 'b, 'd>,
) -> Option<pulls::Message<'c, 'b, 'd>> {
    let content: &entry::Content<'_, '_> = match &pending.get().0 {
        Route::Push(slot, _) | Route::Pull(slot, _) => slot.get(),
        Route::Return(slot, _) => slot.get(),
        _ => return None,
    };
    let release = content.body.release();
    if !release.complete {
        return None;
    }
    store.wait.wake().complete(
        release.bytes,
        release.fragments,
        content.resident || release.resident,
    );
    let (Pending(route), place) = pending.take();
    match route {
        Route::Push(slot, route) => {
            if let delivery::Route::Queue(vacant) = route {
                inbox.route(vacant, Lease(slot));
            }
        }
        Route::Pull(slot, count) => {
            return Some(pulls::Message {
                content: Lease(slot),
                count,
            });
        }
        Route::Return(slot, route) => {
            route.publish(Returned::from_lease(Lease(slot)), returns, returned);
        }
        pending => {
            place.insert(Pending(pending));
        }
    }
    None
}
