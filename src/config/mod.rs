use crate::invalid;
use dope_fiber::resource;
use dope_sys::ring;
use std::{num, time};

pub(crate) mod address;
pub(crate) mod login;

/// where the broker is and how to log in
///
/// ```no_run
/// use amqp091::{Broker, Config, Error};
///
/// struct App;
///
/// #[dope_fiber::service]
/// impl App {
///     async fn serve(&mut self, broker: Broker) -> Result<(), Error> {
///         let connection = broker.connection().await?;
///         let channel = connection.channel().await?;
///         channel.close().await?;
///         connection.close(200, "bye").await
///     }
/// }
///
/// let config = Config::new("localhost", "guest", "guest");
/// match config.run(App) {
///     Ok(result) => println!("{result:?}"),
///     Err(error) => eprintln!("cannot start: {error}"),
/// }
/// ```
#[derive(Clone)]
pub struct Config {
    pub address: crate::Address,
    pub tls: Option<dope_tls::Client>,
    /// shown in the list of connections of the broker
    pub name: Option<String>,
    /// further client properties sent at login
    pub properties: Vec<(String, String)>,
    /// whole seconds; the smaller of this and that of the broker counts, 0 leaves it to the broker
    pub heartbeat: time::Duration,
    /// limit of open connections
    pub max_connections: Option<num::NonZeroU32>,
}

impl Config {
    /// vhost `/`, no TLS, a heartbeat of 60 s
    pub fn new(
        host: impl Into<String>,
        user: impl Into<String>,
        password: impl Into<String>,
    ) -> Self {
        use crate::Login;
        use zeroize::Zeroizing;
        Self {
            address: crate::Address {
                host: host.into(),
                port: None,
                vhost: "/".into(),
                login: Login {
                    user: user.into(),
                    password: Zeroizing::new(password.into()),
                },
            },
            tls: None,
            name: None,
            properties: Vec::new(),
            heartbeat: time::Duration::from_secs(60),
            max_connections: None,
        }
    }

    /// runs `service` until it returns
    pub fn run<T: dope_fiber::Service<Input = crate::Broker>>(
        &self,
        service: T,
    ) -> Result<T::Output, resource::Error<invalid::Config>> {
        use dope::native::Engine;
        self.serve::<Engine, _>(service)
    }

    /// `run` on a chosen kernel interface
    pub fn serve<K: ring::raw::Kernel, T: dope_fiber::Service<Input = crate::Broker>>(
        &self,
        service: T,
    ) -> Result<T::Output, resource::Error<invalid::Config>> {
        use crate::lane::query::DEPTH;
        use dope_manifold::log::Stderr;
        service.run::<K, Stderr, DEPTH>(self)
    }
}
