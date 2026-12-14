use std::net::SocketAddr;

use dope::core::driver::route::KeyTag;
use dope::core::driver::settings::Resource;
use dope::manifold::network::client;
use dope::manifold::network::client::topology::plan::{External, Grant, Input, Plan, Standard};
use dope::manifold::network::wire::Identity;
use dope::manifold::service;
use dope_amqp091::service::app;

pub mod rabbit;

mod endpoint;
pub use endpoint::Endpoint;
mod policy;
pub use policy::Policy;
mod scope;
pub use scope::Scope;

type Staging = <app::Plan<0> as Resource>::Domains;
type Binding<'d> = (
    Grant<'d, KeyTag<0>, <External as Input>::Authority>,
    &'d mut Staging,
);
type Bound<'d> = Plan<KeyTag<0>, 1, Standard, External, client::Config<Identity, Binding<'d>>>;
type Peers = service::Snapshot<service::Endpoint<SocketAddr, SocketAddr>, 1>;

pub(crate) struct Setup<'d, I>(pub Bound<'d>, pub Peers, pub I);
