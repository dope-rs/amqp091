use std::num;

#[derive(Clone)]
pub struct Address {
    pub host: String,
    /// 5672 if `None`, 5671 with TLS
    pub port: Option<num::NonZeroU16>,
    pub vhost: String,
    pub login: crate::Login,
}
