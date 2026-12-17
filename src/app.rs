//! A generic solver for the algebraic path problem.
//!
//! Given a graph whose arcs carry weights from a semiring `(S, ⊕, ⊗, 0, 1)`,
//! the weight of a path is the `⊗`-product of its arc weights in path order,
//! and the solution for a pair `(u, v)` is the `⊕`-sum over all paths from `u`
//! to `v`. Shortest paths (min, +), reachability (∨, ∧) and widest paths
//! (max, min) are all instances.
//!
//! The solver handles 0-closed semirings, where `1 ⊕ c = 1` for the weight
//! `c` of every cycle in the graph: going around a cycle never improves a
//! solution, so only simple paths matter and the worklist reaches a fixpoint.
//! It is the generic single-source shortest-distance algorithm of Mohri,
//! "Semiring frameworks and algorithms for shortest-distance problems"
//! (2002), which keeps a residual per node so that `⊕` need not be
//! idempotent and `⊗` need not be commutative.

use std::collections::{HashMap, HashSet, VecDeque};
use std::hash::Hash;

/// A semiring `(S, ⊕, ⊗, 0, 1)`: `⊕` is associative and commutative with
/// identity `0`; `⊗` is associative with identity `1` and annihilator `0`,
/// and distributes over `⊕` on both sides.
pub trait Semiring: Clone + Eq {
    /// Identity for `⊕`: no path.
    fn zero() -> Self;
    /// Identity for `⊗`: the empty path.
    fn one() -> Self;
    /// `self ⊕ other`: combine alternative paths.
    fn plus(&self, other: &Self) -> Self;
    /// `self ⊗ other`: extend a path of weight `self` by one of weight
    /// `other`.
    fn times(&self, other: &Self) -> Self;

    fn is_zero(&self) -> bool {
        *self == Self::zero()
    }
}

/// A semiring in which `1 ⊕ c = 1` for every cycle weight `c` that can occur
/// in the graphs it is used with. Implementing it asserts that property; the
/// solver may not terminate without it.
pub trait ZeroClosed: Semiring {}

/// A directed graph with semiring-weighted arcs.
pub trait WeightedGraph {
    type Node: Copy + Eq + Hash;
    type Weight: ZeroClosed;

    fn nodes(&self) -> impl Iterator<Item = Self::Node>;

    /// The arcs leaving `n`, as `(target, weight)`.
    fn successors(&self, n: Self::Node) -> impl Iterator<Item = (Self::Node, Self::Weight)>;
}

/// The `⊕`-sum of the weights of all paths from `source` to each node.
/// Nodes with no path from `source` (weight `0`) are absent. `source` maps
/// to `1` (the empty path).
pub fn single_source<G: WeightedGraph>(g: &G, source: G::Node) -> HashMap<G::Node, G::Weight> {
    // d[n]: best weight found so far. r[n]: weight added to d[n] since n
    // was last relaxed, still to be propagated to n's successors.
    let mut d: HashMap<G::Node, G::Weight> = HashMap::new();
    let mut r: HashMap<G::Node, G::Weight> = HashMap::new();
    let mut queue = VecDeque::new();
    let mut queued = HashSet::new();

    d.insert(source, G::Weight::one());
    r.insert(source, G::Weight::one());
    queue.push_back(source);
    queued.insert(source);

    while let Some(q) = queue.pop_front() {
        queued.remove(&q);
        let residual = r
            .insert(q, G::Weight::zero())
            .unwrap_or_else(G::Weight::zero);
        for (n, w) in g.successors(q) {
            let extended = residual.times(&w);
            if extended.is_zero() {
                continue;
            }
            let old = d.get(&n).cloned().unwrap_or_else(G::Weight::zero);
            let new = old.plus(&extended);
            if new == old {
                continue;
            }
            d.insert(n, new);
            let rn = r.get(&n).cloned().unwrap_or_else(G::Weight::zero);
            r.insert(n, rn.plus(&extended));
            if queued.insert(n) {
                queue.push_back(n);
            }
        }
    }

    d.retain(|_, w| !w.is_zero());
    d
}

/// [`single_source`] from every node: the solution for `(u, v)` is at key
/// `(u, v)`, absent when there is no path.
pub fn all_pairs<G: WeightedGraph>(g: &G) -> HashMap<(G::Node, G::Node), G::Weight> {
    let mut out = HashMap::new();
    for u in g.nodes() {
        for (v, w) in single_source(g, u) {
            out.insert((u, v), w);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Adjacency lists over nodes `0..n`.
    struct Adj<W>(Vec<Vec<(usize, W)>>);

    impl<W: ZeroClosed> WeightedGraph for Adj<W> {
        type Node = usize;
        type Weight = W;

        fn nodes(&self) -> impl Iterator<Item = usize> {
            0..self.0.len()
        }

        fn successors(&self, n: usize) -> impl Iterator<Item = (usize, W)> {
            self.0[n].iter().cloned()
        }
    }

    /// (min, +) over non-negative weights; `None` is infinity.
    #[derive(Clone, Debug, PartialEq, Eq)]
    struct Tropical(Option<u64>);

    impl Semiring for Tropical {
        fn zero() -> Self {
            Tropical(None)
        }
        fn one() -> Self {
            Tropical(Some(0))
        }
        fn plus(&self, other: &Self) -> Self {
            match (self.0, other.0) {
                (Some(a), Some(b)) => Tropical(Some(a.min(b))),
                (a, b) => Tropical(a.or(b)),
            }
        }
        fn times(&self, other: &Self) -> Self {
            Tropical(self.0.zip(other.0).map(|(a, b)| a + b))
        }
    }

    impl ZeroClosed for Tropical {}

    /// (∨, ∧): reachability.
    #[derive(Clone, Debug, PartialEq, Eq)]
    struct Reach(bool);

    impl Semiring for Reach {
        fn zero() -> Self {
            Reach(false)
        }
        fn one() -> Self {
            Reach(true)
        }
        fn plus(&self, other: &Self) -> Self {
            Reach(self.0 || other.0)
        }
        fn times(&self, other: &Self) -> Self {
            Reach(self.0 && other.0)
        }
    }

    impl ZeroClosed for Reach {}

    fn t(w: u64) -> Tropical {
        Tropical(Some(w))
    }

    #[test]
    fn shortest_paths_with_cycle() {
        // 0 -1-> 1 -1-> 2, 0 -5-> 2, 2 -1-> 1 (cycle 1 -> 2 -> 1), 3 isolated.
        let g = Adj(vec![
            vec![(1, t(1)), (2, t(5))],
            vec![(2, t(1))],
            vec![(1, t(1))],
            vec![],
        ]);
        let d = single_source(&g, 0);
        assert_eq!(d.get(&0), Some(&t(0)));
        assert_eq!(d.get(&1), Some(&t(1)));
        assert_eq!(d.get(&2), Some(&t(2)));
        assert_eq!(d.get(&3), None);
    }

    #[test]
    fn improvement_found_late_is_propagated() {
        // FIFO order reaches 3 via the expensive arc first, then improves it
        // via 1 -> 2 -> 3, and must re-propagate to 4.
        let g = Adj(vec![
            vec![(1, t(1)), (3, t(10))],
            vec![(2, t(1))],
            vec![(3, t(1))],
            vec![(4, t(1))],
            vec![],
        ]);
        let d = single_source(&g, 0);
        assert_eq!(d.get(&3), Some(&t(3)));
        assert_eq!(d.get(&4), Some(&t(4)));
    }

    #[test]
    fn all_pairs_reachability() {
        // 0 -> 1 -> 2 -> 0, 2 -> 3.
        let g = Adj(vec![
            vec![(1, Reach(true))],
            vec![(2, Reach(true))],
            vec![(0, Reach(true)), (3, Reach(true))],
            vec![],
        ]);
        let ap = all_pairs(&g);
        for u in 0..3 {
            for v in 0..4 {
                assert_eq!(ap.get(&(u, v)), Some(&Reach(true)), "{u} -> {v}");
            }
        }
        assert_eq!(ap.get(&(3, 3)), Some(&Reach(true)));
        for v in 0..3 {
            assert_eq!(ap.get(&(3, v)), None);
        }
    }

    /// A semiring with non-commutative `⊗`: maps `x ↦ min(x + add, cap)`
    /// under pointwise min and composition, so `+1 then cap 0` differs from
    /// `cap 0 then +1`. Like path summaries, `⊗` is function composition.
    /// It is 0-closed only for cycles with `add = 0` and no cap; the test
    /// graphs are acyclic.
    #[derive(Clone, Debug, PartialEq, Eq)]
    enum AddCap {
        Never,
        /// `x ↦ min(x + add, cap)`.
        F {
            add: u64,
            cap: u64,
        },
    }

    impl Semiring for AddCap {
        fn zero() -> Self {
            AddCap::Never
        }
        fn one() -> Self {
            AddCap::F {
                add: 0,
                cap: u64::MAX,
            }
        }
        fn plus(&self, other: &Self) -> Self {
            match (self, other) {
                (AddCap::Never, x) | (x, AddCap::Never) => x.clone(),
                (AddCap::F { add: a1, cap: c1 }, AddCap::F { add: a2, cap: c2 }) => AddCap::F {
                    add: *a1.min(a2),
                    cap: *c1.min(c2),
                },
            }
        }
        fn times(&self, other: &Self) -> Self {
            match (self, other) {
                (AddCap::Never, _) | (_, AddCap::Never) => AddCap::Never,
                // min(min(x + a1, c1) + a2, c2) = min(x + a1 + a2, min(c1 + a2, c2))
                (AddCap::F { add: a1, cap: c1 }, AddCap::F { add: a2, cap: c2 }) => AddCap::F {
                    add: a1.saturating_add(*a2),
                    cap: c1.saturating_add(*a2).min(*c2),
                },
            }
        }
    }

    impl ZeroClosed for AddCap {}

    #[test]
    fn times_is_applied_in_path_order() {
        let plus1 = AddCap::F {
            add: 1,
            cap: u64::MAX,
        };
        let cap0 = AddCap::F { add: 0, cap: 0 };
        // 0 -(+1)-> 1 -(cap 0)-> 2: x ↦ min(x + 1, 0) = 0.
        let g = Adj(vec![
            vec![(1, plus1.clone())],
            vec![(2, cap0.clone())],
            vec![],
        ]);
        assert_eq!(
            single_source(&g, 0).get(&2),
            Some(&AddCap::F { add: 1, cap: 0 })
        );
        // 0 -(cap 0)-> 1 -(+1)-> 2: x ↦ min(x, 0) + 1 = 1.
        let g = Adj(vec![vec![(1, cap0)], vec![(2, plus1)], vec![]]);
        assert_eq!(
            single_source(&g, 0).get(&2),
            Some(&AddCap::F { add: 1, cap: 1 })
        );
    }
}
