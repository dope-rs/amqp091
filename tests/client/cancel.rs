use crate::common::rounds::Turns;
use dope_amqp091::service::cancel::rounds::Rounds;
use dope_amqp091::state::channel::cancel::lanes::Kind;
use o3::depot::queue::round::Bounds;
use std::iter;

fn drain(rounds: &Rounds<u32>, kind: Kind, expected: impl IntoIterator<Item = u32>) {
    assert!(iter::from_fn(|| rounds.next(kind)).eq(expected));
}

#[test]
fn alternates_fifo_channels() -> Result<(), Bounds> {
    let rounds = Rounds::try_new(3, 4).expect("rounds allocation");
    for node in 0..4 {
        rounds.raise(0, Kind::Method, node)?;
    }
    rounds.raise(2, Kind::Method, 1)?;
    rounds.raise(1, Kind::Method, 3)?;
    rounds.raise(1, Kind::Method, 0)?;
    drain(&rounds, Kind::Method, [0, 201, 103, 1, 100, 2, 3]);
    assert!(rounds.head(Kind::Method).is_none());
    Ok(())
}

#[test]
fn serves_late_channel() -> Result<(), Bounds> {
    let rounds = Rounds::try_new(2, 8).expect("rounds allocation");
    for node in 0..8 {
        rounds.raise(0, Kind::Confirm, node)?;
    }
    assert_eq!(rounds.next(Kind::Confirm), Some(0));
    rounds.raise(1, Kind::Confirm, 5)?;
    rounds.raise(0, Kind::Confirm, 0)?;
    drain(&rounds, Kind::Confirm, [1, 105, 2, 3, 4, 5, 6, 7, 0]);
    Ok(())
}

#[test]
fn kinds_are_independent() -> Result<(), Bounds> {
    let rounds = Rounds::try_new(2, 4).expect("rounds allocation");
    rounds.raise(1, Kind::Reservation, 2)?;
    rounds.raise(0, Kind::Control, 3)?;
    assert!(rounds.head(Kind::Method).is_none());
    assert_eq!(rounds.head(Kind::Control).map(|head| head.1), Some(3));
    drain(&rounds, Kind::Reservation, [102]);
    assert_eq!(rounds.head(Kind::Control).map(|head| head.1), Some(3));
    drain(&rounds, Kind::Control, [3]);
    Ok(())
}

#[test]
fn skips_removed_turns() -> Result<(), Bounds> {
    let rounds = Rounds::try_new(3, 4).expect("rounds allocation");
    let seat = rounds.seat(0, Kind::Method, 1, 1)?;
    seat.raise(1);
    rounds.raise(1, Kind::Method, 2)?;
    rounds.raise(2, Kind::Method, 0)?;
    seat.take();
    assert_eq!(seat.get(), None);
    let lane = rounds.lane(1, Kind::Method)?;
    assert_eq!(lane.front(), Some(102));
    assert_eq!(lane.pop_front(), Some(102));
    assert_eq!(rounds.head(Kind::Method).map(|head| head.1), Some(200));
    seat.raise(7);
    drain(&rounds, Kind::Method, [200, 7]);
    Ok(())
}

#[test]
fn admits_idle_seats() {
    let rounds = Rounds::try_new(2, 2).expect("rounds allocation");
    let seat = rounds.seat(1, Kind::Publish, 1, 9).expect("seat admission");
    assert_eq!(seat.get(), Some(9));
    assert!(rounds.head(Kind::Publish).is_none());
    seat.raise(9);
    seat.raise(9);
    drain(&rounds, Kind::Publish, [9]);
    assert!(rounds.seat(2, Kind::Publish, 0, 0).is_err());
    assert!(rounds.seat(0, Kind::Publish, 2, 0).is_err());
    assert!(rounds.lane(2, Kind::Publish).is_err());
}
