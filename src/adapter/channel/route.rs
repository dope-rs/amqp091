use crate::adapter::channel::{Lease, receipt};
use crate::adapter::{Gate, conn};

#[derive(Clone, Copy)]
pub(crate) struct Route<'o, 'r: 'o, 'c: 'r, 'b: 'c, 'd: 'b, const ID: u8> {
    pub(in crate::adapter) gate: Gate<'o, 'r, 'c, 'b, 'd, ID>,
    pub(in crate::adapter) lease: Lease<'c, 'd, ID>,
}

impl<'o, 'r, 'c, 'b, 'd, const ID: u8> Route<'o, 'r, 'c, 'b, 'd, ID> {
    pub(in crate::adapter) const fn new(
        core: &'o crate::service::Domain<'r, 'c, 'b, 'd, ID>,
        target: conn::Ready<'d, ID>,
        lease: Lease<'c, 'd, ID>,
    ) -> Self {
        Self {
            gate: Gate::new(core, target),
            lease,
        }
    }

    pub(in crate::adapter) const fn core(self) -> &'o crate::service::Domain<'r, 'c, 'b, 'd, ID> {
        self.gate.core()
    }

    pub(in crate::adapter) const fn epoch(self) -> conn::Epoch<'d, ID> {
        self.gate.epoch()
    }

    pub(in crate::adapter) const fn lease(self) -> Lease<'c, 'd, ID> {
        self.lease
    }

    /// Finishes active routing and retains only result-resolution authority.
    pub(in crate::adapter) const fn receipt(self) -> receipt::Receipt<'o, 'r, 'c, 'b, 'd, ID> {
        receipt::Receipt::new(self.core(), self.gate.ready, self.lease)
    }
}

const _: () = assert!(
    std::mem::size_of::<Route<'static, 'static, 'static, 'static, 'static, 0>>()
        == 4 * std::mem::size_of::<usize>()
);
