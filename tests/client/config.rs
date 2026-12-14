use crate::common::settings::Driver;
use dope_amqp091::config::{self, Capacity, Channel, Egress, Frame, Topology};
use dope_amqp091::failure::Error;
use dope_amqp091::failure::wire::{Config, Limit, Route};
use dope_amqp091::service::Spec;

#[test]
fn checks_plain_credentials() {
    for user in ["", "token"] {
        assert!(config::Config::new(user, "").is_ok());
    }
    for (user, password, expected) in [("u\0", "\0", 2), ("α", "β\0", 6)] {
        let error = config::Config::new(user, password)
            .err()
            .expect("authentication nul");
        std::assert_matches!(
            error,
            Error::InvalidConfig(Config::AuthenticationNul { offset })
                if offset.get() == expected
        );
    }
}

#[test]
fn validates_frame_minimum() {
    std::assert_matches!(
        Frame::new(Frame::MIN),
        Ok(frame) if frame.get() == Frame::MIN
    );
    std::assert_matches!(
        Frame::new(Frame::MIN - 1),
        Err(Error::InvalidConfig(Config::FrameMinimum {
            actual,
            minimum: Frame::MIN,
        })) if actual == Frame::MIN - 1
    );
}

#[test]
fn accepts_max_channels() {
    let config = config::Config::new("guest", "guest")
        .expect("valid credentials")
        .tune(config::Tune::default().channel_max(u16::MAX))
        .capacity(
            Capacity::default()
                .channels(usize::from(u16::MAX))
                .channel(Channel::new(1, 1, 1, 1, 1)),
        );
    Spec::<0>::try_new(config, 1, 1).expect("maximum channel plan");
}

#[test]
fn topology_retains_limits() {
    let defaults = Topology::default();
    assert_eq!(defaults.get(), 16 * 1024 * 1024);
    assert_eq!(defaults.identity_cap(), 8192);
    let topology = Topology::new(7)
        .bytes(11)
        .identities(13)
        .exchanges(17)
        .queues(19)
        .routes(23)
        .links(29);
    assert_eq!(topology.get(), 11);
    assert_eq!(topology.identity_cap(), 13);
    assert_eq!(topology.exchange_cap(), 17);
    assert_eq!(topology.queue_cap(), 19);
    assert_eq!(topology.route_cap(), 23);
    assert_eq!(topology.link_cap(), 29);
}

#[test]
fn rejects_cancel_overflow() {
    let each = u32::MAX / 2;
    let channel = Channel::default()
        .methods(0)
        .consumers(0)
        .confirms(usize::try_from(each).expect("confirm capacity"));
    let config = config::Config::new("guest", "guest")
        .expect("valid credentials")
        .tune(config::Tune::default().channel_max(2))
        .capacity(Capacity::default().channels(2).channel(channel));
    assert!(matches!(
        Spec::<0>::try_new(config, 1, 1),
        Err(Error::InvalidConfig(Config::CancellationEntryCapacity {
            channels: 2, slots,
        })) if slots == each + 3
    ));
}

#[test]
fn bounds_content_slots() {
    let queued = u32::MAX as usize;
    let base = Channel::default();
    for (channel, expected) in [
        (base.deliveries(queued), Route::Delivery),
        (base.returns(queued), Route::Returned),
    ] {
        assert!(matches!(
            Driver::plan(Capacity::default().channels(1).channel(channel)),
            Err(Error::InvalidConfig(Config::ContentCount { route, error }))
                if route == expected && error.requested() == queued + 1
        ));
    }
}

#[test]
fn bounds_topology_slots() {
    let base = Topology::default();
    let capacity = Capacity::default();
    assert!(matches!(
        Driver::plan(capacity.topology(base.identities(usize::MAX))),
        Err(Error::InvalidConfig(Config::TopologyIdentities { error }))
            if error.requested() == usize::MAX
    ));
    for (topology, expected) in [
        (base.exchanges(usize::MAX), Limit::Exchange),
        (base.queues(usize::MAX), Limit::Queue),
        (base.routes(usize::MAX), Limit::QueueBind),
        (base.links(usize::MAX), Limit::ExchangeBind),
    ] {
        assert!(matches!(
            Driver::plan(capacity.topology(topology)),
            Err(Error::InvalidConfig(Config::TopologyCount { target, error }))
                if target == expected && error.requested() == usize::MAX
        ));
    }
}

#[test]
fn rejects_bad_capacity() {
    let base = Capacity::default();
    for (capacity, expected) in [
        (base.causes(0), Config::TerminalCausesZero),
        (base.channels(0), Config::CancellationChannelZero),
        (base.egress(Egress::new(0, 4096)), Config::OutboundZero),
        (
            base.egress(Egress::new(2, u32::MAX as usize)),
            Config::OutboundResident {
                frames: 2,
                bytes: u32::MAX,
            },
        ),
    ] {
        assert!(
            matches!(
                Driver::plan(capacity),
                Err(Error::InvalidConfig(actual)) if actual == expected
            ),
            "{expected:?}"
        );
    }
    assert!(matches!(
        Driver::plan(base.causes(usize::MAX)),
        Err(Error::InvalidConfig(Config::TerminalCauses {
            actual: usize::MAX,
            ..
        }))
    ));
}
