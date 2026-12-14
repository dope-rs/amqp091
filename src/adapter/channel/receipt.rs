use o3::base::cell::region;

use crate::adapter::channel::Lease;
use crate::adapter::conn;

/// Post-send authority that resolves a committed channel result before EOF retirement.
pub struct Receipt<'o, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, const ID: u8> {
    core: &'o crate::service::Domain<'r, 'c, 'b, 'd, ID>,
    pub(in crate::adapter) ready: conn::Ready<'d, ID>,
    lease: Lease<'c, 'd, ID>,
}

impl<const ID: u8> Copy for Receipt<'_, '_, '_, '_, '_, ID> {}

impl<const ID: u8> Clone for Receipt<'_, '_, '_, '_, '_, ID> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<'o, 'r, 'c, 'b, 'd, const ID: u8> Receipt<'o, 'r, 'c, 'b, 'd, ID> {
    pub(in crate::adapter) const fn new(
        core: &'o crate::service::Domain<'r, 'c, 'b, 'd, ID>,
        ready: conn::Ready<'d, ID>,
        lease: Lease<'c, 'd, ID>,
    ) -> Self {
        Self { core, ready, lease }
    }

    pub(in crate::adapter) const fn core(self) -> &'o crate::service::Domain<'r, 'c, 'b, 'd, ID> {
        self.core
    }

    pub(in crate::adapter) const fn lease(self) -> Lease<'c, 'd, ID> {
        self.lease
    }

    pub(in crate::adapter) fn collect(self, access: &mut region::Token<region::Identity<'d>>) {
        access
            .borrow_mut(&self.core.session)
            .routes
            .collect(self.lease.raw());
    }
}

const _: () = assert!(
    std::mem::size_of::<Receipt<'static, 'static, 'static, 'static, 'static, 0>>()
        == std::mem::size_of::<
            &'static crate::service::Domain<'static, 'static, 'static, 'static, 0>,
        >() + std::mem::size_of::<conn::Ready<'static, 0>>()
            + std::mem::size_of::<Lease<'static, 'static, 0>>()
);
