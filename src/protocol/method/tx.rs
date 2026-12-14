use crate::protocol::{class, method};

pub(super) const SELECT: method::Id = method::Id::new(class::TX, 10);
pub(super) const SELECT_OK: method::Id = method::Id::new(class::TX, 11);
pub(super) const COMMIT: method::Id = method::Id::new(class::TX, 20);
pub(super) const COMMIT_OK: method::Id = method::Id::new(class::TX, 21);
pub(super) const ROLLBACK: method::Id = method::Id::new(class::TX, 30);
pub(super) const ROLLBACK_OK: method::Id = method::Id::new(class::TX, 31);

pub struct Select;

impl method::Spec for Select {
    const ID: method::Id = SELECT;
}

impl method::Encode for Select {}

impl method::Request for Select {
    type Response = SelectOk;
}

pub struct SelectOk;

impl method::Spec for SelectOk {
    const ID: method::Id = SELECT_OK;
}

impl method::Unit for SelectOk {
    const KIND: method::Kind = method::Kind::TxSelect;
}

pub(crate) struct Commit;

impl method::Spec for Commit {
    const ID: method::Id = COMMIT;
}

impl method::Encode for Commit {}

impl method::Request for Commit {
    type Response = CommitOk;
}

pub(crate) struct CommitOk;

impl method::Spec for CommitOk {
    const ID: method::Id = COMMIT_OK;
}

impl method::Unit for CommitOk {
    const KIND: method::Kind = method::Kind::TxCommit;
}

pub(crate) struct Rollback;

impl method::Spec for Rollback {
    const ID: method::Id = ROLLBACK;
}

impl method::Encode for Rollback {}

impl method::Request for Rollback {
    type Response = RollbackOk;
}

pub(crate) struct RollbackOk;

impl method::Spec for RollbackOk {
    const ID: method::Id = ROLLBACK_OK;
}

impl method::Unit for RollbackOk {
    const KIND: method::Kind = method::Kind::TxRollback;
}
