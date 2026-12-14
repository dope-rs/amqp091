use std::mem;

use crate::adapter::channel;
use crate::adapter::conn;
use crate::protocol::wire::frame;

mod confirm;
mod limit;
mod request;
mod send;

pub use confirm::Confirm;
pub use request::Request;
pub use send::Send;

pub(super) const FRAME_OVERHEAD: usize = frame::OVERHEAD;
pub(super) const METHOD_FIXED_SIZE: usize = frame::OVERHEAD + 9;

#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Publish<'o, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, const ID: u8> {
    core: &'o crate::service::Domain<'r, 'c, 'b, 'd, ID>,
}

impl<'o, 'r, 'c, 'b, 'd, const ID: u8> Publish<'o, 'r, 'c, 'b, 'd, ID> {
    pub(super) const fn new(core: &'o crate::service::Domain<'r, 'c, 'b, 'd, ID>) -> Self {
        Self { core }
    }

    pub fn send<'exchange, 'key, 'properties, 'body, A: conn::Scope<'d, ID>>(
        self,
        scope: A,
        lease: channel::Lease<'c, 'd, ID>,
        draft: Request<'exchange, 'key, 'properties, 'body>,
    ) -> Send<'exchange, 'key, 'properties, 'body, 'o, 'r, 'c, 'b, 'd, ID, A> {
        Send::new(self.core, scope, lease, draft)
    }

    pub fn confirm<'exchange, 'key, 'properties, 'body, A: conn::Scope<'d, ID>>(
        self,
        scope: A,
        lease: channel::Lease<'c, 'd, ID>,
        draft: Request<'exchange, 'key, 'properties, 'body>,
    ) -> Confirm<'exchange, 'key, 'properties, 'body, 'o, 'r, 'c, 'b, 'd, ID, A> {
        Confirm::new(self.core, scope, lease, draft)
    }
}

const _: () = assert!(mem::size_of::<Publish<'_, '_, '_, '_, '_, 0>>() == mem::size_of::<usize>());
