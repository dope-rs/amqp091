use std::num::NonZero;

use o3::alloc;
use o3::buffer::write::{Reserved, Sink};

use crate::failure::{self, wire};
use crate::protocol::wire::text::long::Long;

pub struct Buf(Vec<u8>);

impl Buf {
    pub fn new(value: Vec<u8>) -> Result<Self, failure::Error> {
        Long::new(&value)?;
        Ok(Self(value))
    }

    pub fn as_long(&self) -> Long<'_> {
        Long(self.0.as_slice())
    }

    pub(crate) fn as_mut_slice(&mut self) -> &mut [u8] {
        self.0.as_mut_slice()
    }

    pub(crate) fn try_plain(user: &str, password: &str) -> Result<Self, failure::Error> {
        let parts: [&[u8]; 4] = [b"\0", user.as_bytes(), b"\0", password.as_bytes()];
        let target = wire::Allocation::Authentication;
        let len = (user.len() + password.len())
            .checked_add(2)
            .ok_or_else(|| failure::Error::Allocation {
                target,
                error: alloc::Error::Overflow,
            })?;
        Long::check_len(len)?;
        for (base, value) in [(1, user), (user.len() + 2, password)] {
            if let Some(offset) = value.find('\0') {
                return Err(failure::Error::InvalidConfig(
                    wire::Config::AuthenticationNul {
                        offset: NonZero::<usize>::MIN.saturating_add(base - 1 + offset),
                    },
                ));
            }
        }
        let mut value = alloc::Global
            .try_vec(len)
            .map_err(|error| failure::Error::Allocation { target, error })?;
        let mut staged = Reserved::from(&mut value).into_staged();
        if staged.write_slices(parts).is_err() {
            unreachable!("plain")
        }
        staged.commit();
        Ok(Self(value))
    }
}
