use crate::common::ledger::Publish;
use dope_amqp091::failure::{self, terminal, wire::Capacity};
use dope_amqp091::protocol::Confirmation::{self, Ack};
use dope_amqp091::state::channel::publish::confirms::{Found, Key, Ledger, Reap};
use o3::depot::capacity::Count;

const NACK: Confirmation = Confirmation::Nack { requeue: true };

fn ack(book: &mut Ledger<'_, '_, '_>, tag: u64, many: bool, out: Confirmation) {
    assert!(book.complete(book.published(), tag, many, out).is_ok());
}

fn check<'d, const N: usize>(
    book: &mut Ledger<'_, '_, 'd>,
    keys: [Key<'d>; N],
    want: [Option<Confirmation>; N],
) {
    for (key, reply) in keys.into_iter().zip(want) {
        match book.take(key).expect("live publication") {
            Found::Pending(_) => assert_eq!(reply, None),
            Found::Ready(Ok(out)) => assert_eq!(reply, Some(out)),
            Found::Ready(Err(_)) => panic!("terminal reply"),
        }
    }
}

#[test]
fn settles_exact_prefix() {
    let mut book = Ledger::try_new(Count::new(8)).expect("ledger");
    let [a, b, c, d, e] = book.batch().expect("publish");
    ack(&mut book, 3, true, Ack);
    check(&mut book, [a, b, c], [Some(Ack); 3]);
    for key in [a, b, c] {
        assert!(book.take(key).is_none());
    }
    check(&mut book, [d, e], [None; 2]);
    assert_eq!(book.len(), 2);
}

#[test]
fn keeps_single_settlement() {
    let mut book = Ledger::try_new(Count::new(4)).expect("ledger");
    let [a, b, c, d] = book.batch().expect("publish");
    ack(&mut book, 2, false, NACK);
    ack(&mut book, 3, true, Ack);
    check(
        &mut book,
        [a, b, c, d],
        [Some(Ack), Some(NACK), Some(Ack), None],
    );
    ack(&mut book, 3, true, NACK);
    ack(&mut book, 1, false, NACK);
    check(&mut book, [d], [None]);
    ack(&mut book, 4, false, NACK);
    check(&mut book, [d], [Some(NACK)]);
    assert!(book.is_empty());
}

#[test]
fn checks_zero_and_unknown() {
    let mut book = Ledger::try_new(Count::new(4)).expect("ledger");
    ack(&mut book, 0, true, Ack);
    assert!(book.complete(0, 1, false, Ack).is_err());
    let keys = book.batch().expect("publish");
    for (tag, many) in [(4, true), (0, false)] {
        assert!(book.complete(3, tag, many, Ack).is_err());
    }
    ack(&mut book, 0, true, NACK);
    check(&mut book, keys, [Some(NACK); 3]);
    assert!(book.is_empty());
}

#[test]
fn frees_cancelled_rows() {
    let mut book = Ledger::try_new(Count::new(4)).expect("ledger");
    let [a, b, c] = book.batch().expect("publish");
    assert!(matches!(book.reap(a.into()), Reap::Applied));
    assert_eq!(book.len(), 3);
    ack(&mut book, 2, true, Ack);
    assert_eq!(book.len(), 2);
    assert!(book.take(a).is_none());
    assert!(matches!(book.reap(a.into()), Reap::Stale));
    assert!(matches!(book.reap(b.into()), Reap::Applied));
    assert_eq!(book.len(), 1);
    check(&mut book, [c], [None]);
}

#[test]
fn rejects_occupied_slots() {
    let mut book = Ledger::try_new(Count::new(2)).expect("ledger");
    let [first, second] = book.batch().expect("publish");
    assert!(matches!(
        book.vacancy(),
        Err(failure::Error::Capacity(Capacity::PublishConfirm { .. }))
    ));
    ack(&mut book, 2, false, Ack);
    check(&mut book, [second], [Some(Ack)]);
    assert!(matches!(
        book.vacancy(),
        Err(failure::Error::Capacity(Capacity::ConfirmSlot {
            next: 3,
            occupied: 1,
            index: 0
        }))
    ));
    ack(&mut book, 1, true, NACK);
    check(&mut book, [first], [Some(NACK)]);
    for round in 0..9 {
        let key = book.batch().expect("publish");
        if round == 0 {
            ack(&mut book, 1, false, NACK);
        }
        let last = book.published();
        ack(&mut book, last, round % 2 == 0, Ack);
        check(&mut book, key, [Some(Ack)]);
        assert!(book.is_empty());
    }
    let pair = book.batch().expect("publish");
    ack(&mut book, 0, true, NACK);
    check(&mut book, pair, [Some(NACK); 2]);
}

#[test]
fn retires_epoch_and_tags() {
    let mut book = Ledger::try_new(Count::new(4)).expect("ledger");
    let old = book.batch::<3>().expect("publish");
    ack(&mut book, 1, false, Ack);
    book.retire_epoch();
    assert!(book.is_empty());
    assert_eq!(book.published(), 0);
    for key in old {
        assert!(book.take(key).is_none());
    }
    let keys = book.batch().expect("publish");
    assert_eq!(book.published(), 3);
    ack(&mut book, 2, true, Ack);
    check(&mut book, keys, [Some(Ack), Some(Ack), None]);
}

#[test]
fn keeps_replies_on_close() {
    let mut book = Ledger::try_new(Count::new(4)).expect("ledger");
    let [a, b, c] = book.batch().expect("publish");
    ack(&mut book, 2, false, NACK);
    book.close();
    assert!(book.take(a).is_none());
    check(&mut book, [b], [Some(NACK)]);
    assert!(book.take(c).is_none());
    assert!(book.is_empty());
}

#[test]
fn replaces_parked_causes() {
    let pool = terminal::Pool::try_new(Count::new(2)).expect("cause pool");
    let (Some(first), Some(second)) = (pool.reserve(), pool.reserve()) else {
        panic!("cause slots");
    };
    let first = first.commit(7, failure::Error::Closed);
    let second = second.commit(7, failure::Error::Closed);
    let mut book = Ledger::try_new(Count::new(4)).expect("ledger");
    let [a, b, c] = book.batch().expect("publish");
    ack(&mut book, 1, false, Ack);
    assert!(matches!(book.reap(c.into()), Reap::Applied));
    book.fail_all(&first);
    let [d] = book.batch().expect("publish");
    book.fail_all(&second);
    check(&mut book, [a], [Some(Ack)]);
    for key in [b, d] {
        let Some(Found::Ready(Err(terminal::Outcome::Terminal(cause)))) = book.take(key) else {
            panic!("terminal reply")
        };
        assert!(cause.is_same(&second));
        assert_eq!(cause.generation(), 7);
    }
    assert!(book.take(c).is_none());
    assert!(book.is_empty());
}
