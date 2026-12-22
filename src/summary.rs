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

    /// `(k, a, b)` for canonical `actions`: leave `k` loops, add `a` to the
    /// innermost counter left, then append the counters `b`. Between summaries
    /// that `plus` accepts, the lesser key gives the earlier timestamp.
    fn key(actions: &[TimestampAction]) -> (usize, usize, Vec<usize>) {
        let (mut k, mut a, mut b) = (0, 0, vec![]);
        for action in actions {
            match action {
                TimestampAction::Egress => k += 1,
                TimestampAction::Ingress => b.push(0),
                TimestampAction::Feedback => *b.last_mut().unwrap_or(&mut a) += 1,
            }
        }
        (k, a, b)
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

    /// The summary that gives the earlier timestamp; `self` on a tie. Panics
    /// if neither is earlier for every timestamp, which takes a malformed
    /// graph or a path that re-enters a loop without an outer feedback.
    fn plus(&self, other: &Self) -> Self {
        match (&self.actions, &other.actions) {
            (None, _) => other.clone(),
            (_, None) => self.clone(),
            (Some(x), Some(y)) => {
                let (p, q) = (Self::key(x), Self::key(y));
                let (min, lo, hi) = if q < p { (other, q, p) } else { (self, p, q) };
                assert_eq!(
                    lo.2.len() + hi.0,
                    hi.2.len() + lo.0,
                    "paths end at different loop depths: {x:?}, {y:?}"
                );
                assert!(
                    lo.0 == hi.0 || hi.1 > 0,
                    "path leaves and re-enters a loop without feedback: {x:?}, {y:?}"
                );
                min.clone()
            }
        }
    }

    fn times(&self, other: &Self) -> Self {
        self.then(other)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use TimestampAction::*;

    fn path(actions: &[TimestampAction]) -> PathSummary {
        actions.iter().fold(PathSummary::one(), |s, &a| {
            s.then(&PathSummary::from_action(a))
        })
    }

    #[test]
    fn plus_keeps_the_earlier_summary() {
        for (lo, hi) in [
            // once around a loop
            (path(&[]), path(&[Feedback])),
            (path(&[Ingress]), path(&[Ingress, Feedback])),
            // once around the outer loop, from inside the inner one
            (path(&[]), path(&[Egress, Feedback, Ingress])),
            (path(&[Feedback]), path(&[Egress, Feedback, Ingress])),
            // the outer counter decides, whatever the inner one is
            (
                path(&[Egress, Feedback, Ingress, Feedback]),
                path(&[Egress, Feedback, Feedback, Ingress]),
            ),
        ] {
            assert_eq!(lo.plus(&hi), lo);
            assert_eq!(hi.plus(&lo), lo);
        }
    }

    #[test]
    #[should_panic(expected = "without feedback")]
    fn plus_rejects_reentry_without_feedback() {
        path(&[]).plus(&path(&[Egress, Ingress]));
    }

    #[test]
    #[should_panic(expected = "different loop depths")]
    fn plus_rejects_different_depths() {
        path(&[]).plus(&path(&[Ingress]));
    }
}
