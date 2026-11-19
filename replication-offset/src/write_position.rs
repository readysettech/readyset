//! Where committed writes are in the upstream's change log, so a writer can wait for the
//! replicator to apply them.

use readyset_errors::{ReadySetResult, internal_err};
use serde::{Deserialize, Serialize};

use crate::GtidSet;
use crate::postgres::Lsn;

/// The position a writer waits for the replicator to apply.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WritePosition {
    /// A Postgres write marker, logged after the commits it follows.
    Lsn(Lsn),
    /// MySQL transactions, applied once the replicator has applied each of them.
    Gtids(GtidSet),
}

impl WritePosition {
    /// Whether the writes at `self` include every write at `other`. Positions of different kinds
    /// include none of each other's writes.
    pub fn covers(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Lsn(cur), Self::Lsn(lsn)) => cur >= lsn,
            (Self::Gtids(cur), Self::Gtids(gtids)) => cur.is_superset_of(gtids),
            _ => false,
        }
    }

    /// Extends `self` to cover every write at `other` too. Fails, leaving `self` as it was, when
    /// `other` is a position of another kind.
    pub fn union_with(&mut self, other: &Self) -> ReadySetResult<()> {
        match (self, other) {
            (Self::Lsn(cur), Self::Lsn(lsn)) => *cur = (*cur).max(*lsn),
            (Self::Gtids(cur), Self::Gtids(gtids)) => cur.union_with(gtids),
            (cur, other) => return Err(internal_err!("Cannot combine {cur:?} with {other:?}")),
        }
        Ok(())
    }
}

/// How a wait for the replicator to apply a [`WritePosition`] ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WriteWait {
    /// The replicator applied every write at the position.
    Applied,
    /// The wait reached its timeout first.
    TimedOut,
    /// The replicator does not publish positions of that kind, as a MySQL stream that does not
    /// track GTIDs does not, so waiting would not help.
    Untracked,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn union_with_rejects_another_kind() {
        let gtids = GtidSet::parse("3e11fa47-71ca-11e1-9e33-c80aa9429562:1").unwrap();
        let mut position = WritePosition::Lsn(1.into());
        position
            .union_with(&WritePosition::Gtids(gtids))
            .unwrap_err();
        assert_eq!(position, WritePosition::Lsn(1.into()));
    }
}
