pub mod common;

use common::settings::Driver;
use dope_amqp091::config::Config;
use dope_amqp091::failure;
use dope_amqp091::failure::wire::{Allocation, Encode, Encoding};
use dope_amqp091::message::field::view;
use dope_amqp091::message::property::Properties;
use dope_amqp091::message::{Builder, field};
use dope_test::alloc::Tracker;
use o3::alloc;
use o3::buffer::storage::{AllocError, alloc::Error};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn config_build_is_fallible() {
    let (_, attempts) = Tracker::count(|| drop(Config::new("guest", "guest").expect("config")));
    let mut auth = false;
    for index in 0..attempts {
        let (result, activity) =
            Tracker::activity(|| Tracker::fail_after(index, || Config::new("guest", "guest")));
        match result {
            Err(failure::Error::Allocation {
                target,
                error: alloc::Error::Exhausted,
            }) => auth |= matches!(target, Allocation::Authentication),
            Err(
                failure::Error::Exhausted { .. }
                | failure::Error::Storage {
                    error: AllocError::Alloc(Error::Allocation(_)),
                    ..
                },
            ) => {}
            _ => panic!("config allocation {index} was not propagated"),
        }
        assert_eq!(activity.allocated_bytes, activity.deallocated_bytes);
    }
    assert!(auth, "authentication allocation was not exercised");
}

#[test]
fn retains_config() {
    let mut counted = Config::new("guest", "guest").expect("config");
    let value = b"value".to_vec();
    let (result, attempts) = Tracker::count(|| counted.try_property("custom", value));
    result.expect("count property insertion");
    drop(counted);
    let last = attempts.checked_sub(1).expect("new property owns a key");

    let (_, activity) = Tracker::activity(|| {
        let mut config = Config::new("guest", "guest").expect("config");
        let value = b"value".to_vec();
        let failed = Tracker::fail_after(last, || config.try_property("custom", value));
        assert!(matches!(
            failed,
            Err(failure::Error::Storage {
                target: Allocation::Short,
                error: AllocError::Alloc(Error::Allocation(alloc::Exhausted)),
            })
        ));
        config
            .try_property("custom", b"retry".to_vec())
            .expect("property retry retains config");

        let rejected = "x".repeat(128);
        assert!(matches!(
            config.try_vhost(&rejected),
            Err(failure::Error::Encoding(Encode::Length {
                kind: Encoding::VirtualHost,
                actual: 128,
                max: 127,
            }))
        ));
        config.try_vhost("/valid").expect("vhost validation retry");
        let failed = Tracker::fail_after(0, || config.try_vhost("/allocation"));
        assert!(matches!(
            failed,
            Err(failure::Error::Storage {
                target: Allocation::VirtualHost,
                error: AllocError::Alloc(Error::Allocation(alloc::Exhausted)),
            })
        ));
        config.try_vhost("/retry").expect("vhost allocation retry");

        let config = config
            .property("custom", b"legacy".to_vec())
            .expect("consuming property builder");
        drop(config.vhost("/legacy").expect("consuming vhost builder"));
    });
    assert_eq!(activity.allocations, activity.deallocations);
    assert_eq!(activity.allocated_bytes, activity.deallocated_bytes);
}

#[test]
fn port_build_is_atomic() {
    let ((result, attempts), state) = Driver::build(None).expect("port driver teardown");
    assert_eq!(result.expect("counting build"), 1);
    assert!(attempts > 0, "port build must exercise the allocator");
    assert_eq!(
        state.allocations, state.deallocations,
        "completed port storage must release"
    );
    assert_eq!(state.allocated_bytes, state.deallocated_bytes);

    for index in 0..attempts {
        let ((result, _), state) = Driver::build(Some(index)).expect("port driver teardown");
        assert!(result.is_err(), "allocation {index} was not propagated");
        assert_eq!(
            state.allocated_bytes, state.deallocated_bytes,
            "allocation {index} leaked partially built storage"
        );
    }
}

#[test]
fn text_storage_is_bounded() {
    let empty = Properties::default();
    assert!(empty.content_type().is_none());

    for initial in [None, Some("x")] {
        let (failed, activity) = Tracker::activity(|| {
            let mut builder = Builder::default();
            if let Some(value) = initial {
                builder = builder.content_type(value).expect("initial content type");
            }
            Tracker::fail_after(0, || builder.content_type("application/json")).err()
        });
        assert!(
            matches!(
                failed,
                Some(failure::Error::Allocation {
                    target: Allocation::Property,
                    error: alloc::Error::Exhausted,
                })
            ),
            "property allocation must fail after {initial:?}"
        );
        assert_eq!(activity.allocated_bytes, activity.deallocated_bytes);
    }
}

#[test]
fn table_update_is_atomic() {
    let mut table = field::Table::new();
    assert!(Tracker::fail_after(0, || table.insert("", field::Value::from(1i32))).is_err());
    let value = field::Value::table(table).expect("valid table length");
    assert!(matches!(value.view(), view::Value::Table(table) if table.is_empty()));
    drop(value);

    let mut table = field::Table::new();
    table
        .insert("key", field::Value::from(1i32))
        .expect("initial field");
    Tracker::fail_after(0, || table.insert("key", field::Value::from(true)))
        .expect("existing field replacement");
    let value = field::Value::table(table).expect("valid replacement length");
    let view::Value::Table(table) = value.view() else {
        panic!("expected table");
    };
    let mut entries = table.iter();
    assert!(matches!(
        entries.next(),
        Some(("key", view::Value::Bool(true)))
    ));
    assert!(entries.next().is_none());
}
