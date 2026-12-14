use o3::depot::queue::indexed::keyed;

use crate::failure::wire::turn::Request;
use crate::protocol::wire::text::resident;
use crate::state::channel::consumer;
use crate::state::channel::methods::entries::{Origin, Pending, Ready};
use crate::state::channel::methods::{MethodKey, send};

/// An exact method-storage vacancy whose queue link lives in the inserted operation.
#[must_use = "dropping a vacancy releases its reservation"]
pub(crate) struct Vacant<'a, 'c, 'b, 'd>(
    pub(super) keyed::Vacant<'a, Pending<'b, 'd>, Ready<'c, 'b, 'd>, Request>,
);

impl<'c, 'b, 'a, 'd> Vacant<'a, 'c, 'b, 'd> {
    fn prepend(self, state: Pending<'b, 'd>) -> send::Next {
        let member = self.0.push::<true>(state);
        send::Next::new(MethodKey::from_raw(member.key()))
    }

    pub(super) fn retire(self, consumer: consumer::Key, ready: bool) -> Option<send::Next> {
        let member = self.0.push::<false>(Pending::consumer(consumer));
        if ready && member.is_front() {
            Some(send::Next::new(MethodKey::from_raw(member.key())))
        } else {
            None
        }
    }

    pub(crate) fn abandon(self, consumer: consumer::Key, blocked: bool) -> Option<send::Next> {
        (!blocked).then_some(self.prepend(Pending::consumer(consumer)))
    }

    pub(crate) fn orphan(self, tag: resident::Short<'b, 'd>, blocked: bool) -> Option<send::Next> {
        (!blocked).then_some(self.prepend(Pending::orphan(tag, Origin::Detached)))
    }

    pub(crate) fn retry(self, tag: resident::Short<'b, 'd>, blocked: bool) -> Option<send::Next> {
        (!blocked).then_some(self.prepend(Pending::orphan(tag, Origin::Replay)))
    }

    pub(crate) fn close(self) -> send::Next {
        self.prepend(Pending::close())
    }
}
