//! Path summaries (§2.3): the effect of a path through the dataflow graph on
//! the timestamps that travel along it.

use crate::app::Semiring;
use crate::types::{Timestamp, TimestampAction};

/// The effect of a path through the graph on a timestamp: the composition of
/// the timestamp actions of the ingress, egress and feedback vertices on it
/// (§2.3). `Ψ[l1, l2]` is the minimal summary over all paths from `l1` to
/// `l2`.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Default)]
pub struct PathSummary {
    /// Actions in path order. Empty is the identity.
    pub actions: Vec<TimestampAction>,
}

impl PathSummary {
    /// `ψ(t)`: the timestamp `t` becomes after following the path.
    pub fn apply(&self, _t: &Timestamp) -> Timestamp {
        unimplemented!()
    }

    /// The summary of following `self` and then `next`.
    pub fn then(&self, _next: &PathSummary) -> PathSummary {
        unimplemented!()
    }
}

impl Semiring for PathSummary {
    fn zero() -> Self {
        unimplemented!()
    }
}
