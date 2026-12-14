use dope_amqp091::failure;
use dope_amqp091::state::channel::publish::confirms::{Key, Ledger};

pub trait Publish<'d> {
    fn batch<const N: usize>(&mut self) -> Result<[Key<'d>; N], failure::Error>;
}

impl<'d> Publish<'d> for Ledger<'_, '_, 'd> {
    fn batch<const N: usize>(&mut self) -> Result<[Key<'d>; N], failure::Error> {
        const { assert!(N > 0) }
        let mut keys = [self.vacancy()?.commit(); N];
        for key in keys.iter_mut().skip(1) {
            *key = self.vacancy()?.commit();
        }
        Ok(keys)
    }
}
