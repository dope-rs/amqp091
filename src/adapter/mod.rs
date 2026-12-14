//! Driver-branded semantic capabilities for external runtime adapters.

use std::mem;

use crate::protocol::method::Op;
use crate::service;

mod gate;
use gate::Gate;
mod handle;

pub use handle::Handle;
mod wait;
use wait::Wait;

pub mod channel;
pub mod conn;
pub mod consumer;
pub mod method;
pub mod publish;

/// One-pointer entry capability for the adapter surface.
///
/// Pre-encoded frames are not exposed, and the driver lifetime cannot be widened.
#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Adapter<'o, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, const ID: u8> {
    core: &'o crate::service::Domain<'r, 'c, 'b, 'd, ID>,
}

impl<'o, 'r, 'c, 'b, 'd, const ID: u8> Adapter<'o, 'r, 'c, 'b, 'd, ID> {
    pub const fn new(port: &'o service::Port<'r, 'c, 'b, 'd, ID>) -> Self {
        Self {
            core: port.domain(),
        }
    }

    pub const fn connection(self) -> conn::Connection<'o, 'r, 'c, 'b, 'd, ID> {
        conn::Connection::new(self.core)
    }

    pub const fn channels(self) -> channel::Channels<'o, 'r, 'c, 'b, 'd, ID> {
        channel::Channels::new(self.core)
    }

    pub fn call<M: Op<'d, ID>, A: conn::Scope<'d, ID>>(
        self,
        scope: A,
        lease: channel::Lease<'c, 'd, ID>,
        method: M,
    ) -> method::Call<'o, 'r, 'c, 'b, 'd, ID, M, A> {
        method::Call::new(self.core, scope, lease, method)
    }

    pub const fn publish(self) -> publish::Publish<'o, 'r, 'c, 'b, 'd, ID> {
        publish::Publish::new(self.core)
    }
}

const _: () = assert!(mem::size_of::<Adapter<'_, '_, '_, '_, '_, 0>>() == mem::size_of::<usize>());
const _: () =
    assert!(mem::align_of::<Adapter<'_, '_, '_, '_, '_, 0>>() == mem::align_of::<usize>());
