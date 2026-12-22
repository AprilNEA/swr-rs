//! Counters from different domains must never be interchangeable. A wrapped
//! counter could make an old completion look current, so never reuse an ID.

use crate::QueryKey;

macro_rules! counter {
    ($name:ident) => {
        #[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq, PartialOrd, Ord)]
        pub(crate) struct $name(pub(super) u64);

        impl $name {
            pub(super) fn advance(&mut self) -> Self {
                self.0 = self
                    .0
                    .checked_add(1)
                    .expect(concat!(stringify!($name), " exhausted"));
                *self
            }
        }
    };
}

counter!(Incarnation);
counter!(Sequence);
counter!(SubscriptionId);
counter!(IdleOrder);
counter!(GcGeneration);
counter!(RefreshGeneration);
counter!(SnapshotVersion);

impl Sequence {
    pub(crate) fn get(self) -> u64 {
        self.0
    }

    /// A read blocked behind a write must wait for a *later* commit.
    pub(super) fn successor(mut self) -> Self {
        self.advance()
    }
}

/// A key can disappear and be recreated while its asynchronous work is pending.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct EntryId {
    pub(super) key: QueryKey,
    pub(super) incarnation: Incarnation,
}
