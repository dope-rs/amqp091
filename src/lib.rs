use dope::{core::driver::route, manifold::client::conn};

type RouteId<'d, const ID: u8> = conn::Id<'d, route::KeyTag<ID>>;

#[doc(hidden)]
pub mod adapter;
pub mod config;
pub mod failure;
pub mod message;
mod permits;
pub mod protocol;
pub mod service;
#[doc(hidden)]
pub mod state;

#[macro_export]
macro_rules! short_literal {
    ($value:expr $(,)?) => {
        const {
            match $value {
                ::core::result::Result::Ok(value) => value,
                ::core::result::Result::Err(_) => ::core::panic!("short"),
            }
        }
    };
}
