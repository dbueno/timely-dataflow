//! Path summaries (§2.3): the effect of a path through the dataflow graph on
//! the timestamps that travel along it.

use crate::app::{Semiring, ZeroClosed};
use crate::types::{Timestamp, TimestampAction};

/// The effect of a path through the graph on a timestamp: the composition of
/// the timestamp actions of the ingress, egress and feedback vertices on it
/// (§2.3). `Ψ[l1, l2]` is the minimal summary over all paths from `l1` to
/// `l2`. Path summaries are maintained in canonical form.
#[derive(Clone, Debug, Default, Eq, PartialEq, Hash)]
pub struct PathSummary {
    actions: Option<Vec<TimestampAction>>,
}

impl PathSummary {
    /// `ψ(t)`: the timestamp `t` becomes after following the path.
    pub fn apply(&self, t: &Timestamp) -> Timestamp {
        let actions = self
            .actions
            .as_ref()
            .expect("apply on zero summary (no path)");
        let mut out = t.clone();
        for a in actions {
            out = out.next(a);
        }
        out
    }

    /// The summary of following `self` and then `next`.
    pub fn then(&self, next: &PathSummary) -> PathSummary {
        match (&self.actions, &next.actions) {
            (None, _) | (_, None) => PathSummary::zero(),
            (Some(x), Some(y)) => PathSummary {
                actions: Some(PathSummary::simplify(x.iter().chain(y.iter()).copied())),
            },
        }
    }

    pub fn from_action(a: TimestampAction) -> Self {
        PathSummary {
            actions: Some(vec![a]),
        }
    }

    /// Simplify actions into canonical form
    fn simplify(actions: impl IntoIterator<Item = TimestampAction>) -> Vec<TimestampAction> {
        use TimestampAction::*;
        let mut out = Vec::new();
        for a in actions {
            if a == Egress {
                while out.last() == Some(&Feedback) {
                    out.pop();
                }
                if out.last() == Some(&Ingress) {
                    out.pop();
                    continue;
                }
            }
            out.push(a);
        }
        out
    }
}

impl ZeroClosed for PathSummary {}

impl Semiring for PathSummary {
    fn zero() -> Self {
        PathSummary { actions: None }
    }

    fn one() -> Self {
        PathSummary {
            actions: Some(vec![]),
        }
    }

    // Needs to return `self` on a tie
    fn plus(&self, other: &Self) -> Self {
        match (&self.actions, &other.actions) {
            (None, _) => other.clone(),
            (_, None) => self.clone(),
            (Some(x), Some(y)) => {
                if x == y {
                    return self.clone();
                } else {
                    panic!("not equal shape")
                }
            }
        }
    }

    fn times(&self, other: &Self) -> Self {
        self.then(other)
    }
}
