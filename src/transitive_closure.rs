//! The transitive closure of a graph: every pair `(a, c)` with a path from `a`
//! to `c`. Iteration `i` finds the pairs whose shortest path has `i + 1` edges.
//!
//! ```text
//! input → ingress → extend → egress → output
//!                   ↑    ↓
//!                  feedback
//! ```
//!
//! This is semi-naive evaluation of
//!
//! ```text
//! path(a, b) :- edge(a, b).
//! path(a, c) :- path(a, b), edge(b, c).
//! ```
//!
//! with one round per iteration: only `Δpath`, the paths new in the last
//! round, is joined with `edge`.

use std::collections::{HashMap, HashSet};

use crate::{
    graph::{Graph, Node},
    scheduler::Scheduler,
    types::{Context, EdgeId, Message, Timestamp, TimestampAction, Vertex, VertexId},
};

/// Receives edges at iteration 0 and candidate paths after that. Once an
/// iteration is complete, sends its new paths out of the loop (output 1), and
/// sends each one extended by an edge around it (output 0).
#[derive(Default)]
struct ExtendPaths {
    /// The state for each run of the loop, by the time it was entered at.
    runs: HashMap<Timestamp, Run>,
}

#[derive(Default)]
struct Run {
    /// The targets of each node's edges.
    edges: HashMap<usize, Vec<usize>>,
    /// The full `path` relation, used only to drop duplicates.
    paths: HashSet<(usize, usize)>,
    /// `Δpath`: the paths first found in the current iteration.
    delta: Vec<(usize, usize)>,
    /// Whether a notification for the current iteration was asked for.
    asked: bool,
}

impl Vertex for ExtendPaths {
    fn on_recv(&mut self, ctx: &mut Context, _edge: EdgeId, msg: Message, time: Timestamp) {
        let Message::Pair(a, b) = msg else {
            panic!("unexpected message {msg}")
        };
        let run = self.runs.entry(time.egress()).or_default();
        // new Δpath = derived paths − path
        if run.paths.insert((a, b)) {
            run.delta.push((a, b));
        }
        if !run.asked {
            run.asked = true;
            ctx.notify_at(time);
        }
    }

    fn on_notify(&mut self, ctx: &mut Context, time: Timestamp) {
        let id = time.egress();
        let run = self.runs.get_mut(&id).expect("notified without a message");
        run.asked = false;
        let delta = std::mem::take(&mut run.delta);
        if time.iteration() == 0 {
            // all the edges have arrived, so paths can be extended from here on
            for &(a, b) in &delta {
                run.edges.entry(a).or_default().push(b);
            }
        }
        // Δpath ⋈ edge; if it is empty, nothing goes around and the loop ends
        let mut done = true;
        for (a, b) in delta {
            ctx.send_by(ctx.output(1), Message::Pair(a, b), time.clone());
            for &c in run.edges.get(&b).into_iter().flatten() {
                ctx.send_by(ctx.output(0), Message::Pair(a, c), time.clone());
                done = false;
            }
        }
        if done {
            self.runs.remove(&id);
        }
    }
}

/// A graph that computes the transitive closure of the edges pushed in each
/// epoch. Returns the scheduler and the input vertex.
fn closure_graph() -> (Scheduler, VertexId) {
    let mut g = Graph::new();
    let input = g.add_node(Node::Input);
    let ingress = g.add_node(Node::Loop(TimestampAction::Ingress));
    let extend = g.add_node(Node::Operator(Box::new(ExtendPaths::default())));
    let feedback = g.add_node(Node::Loop(TimestampAction::Feedback));
    let egress = g.add_node(Node::Loop(TimestampAction::Egress));
    let output = g.add_node(Node::Output);
    g.add_edge(input, ingress);
    g.add_edge(ingress, extend);
    g.add_edge(extend, feedback); // output 0
    g.add_edge(extend, egress); // output 1
    g.add_edge(feedback, extend);
    g.add_edge(egress, output);
    (Scheduler::new(g), input)
}

/// The pairs output for `epoch`, sorted.
fn pairs(s: &Scheduler, epoch: u64) -> Vec<(usize, usize)> {
    let mut pairs: Vec<_> = s
        .output
        .iter()
        .filter(|(_, _, time)| time.epoch == epoch)
        .map(|(_, msg, _)| match msg {
            Message::Pair(a, b) => (*a, *b),
            _ => panic!("unexpected output {msg}"),
        })
        .collect();
    pairs.sort();
    pairs
}

/// The transitive closure of `edges`, sorted.
fn transitive_closure(edges: &[(usize, usize)]) -> Vec<(usize, usize)> {
    let (mut s, input) = closure_graph();
    for &(a, b) in edges {
        s.push_input(input, Message::Pair(a, b));
    }
    s.close_input(input);
    s.run();
    pairs(&s, 0)
}

pub fn transitive_closure_example() {
    // 1 → 2 → 3 → 4, and 4 → 2 closes a cycle
    let edges = [(1, 2), (2, 3), (3, 4), (4, 2)];
    println!("transitive closure: {:?}", transitive_closure(&edges));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn closure_has_each_path_once() {
        assert_eq!(transitive_closure(&[]), []);
        // a chain, whatever order its edges arrive in
        let chain = [(1, 2), (1, 3), (1, 4), (2, 3), (2, 4), (3, 4)];
        assert_eq!(transitive_closure(&[(1, 2), (2, 3), (3, 4)]), chain);
        assert_eq!(transitive_closure(&[(3, 4), (2, 3), (1, 2)]), chain);
        // two paths from 1 to 4, and a repeated edge
        assert_eq!(
            transitive_closure(&[(1, 2), (1, 3), (2, 4), (3, 4), (1, 2)]),
            [(1, 2), (1, 3), (1, 4), (2, 4), (3, 4)]
        );
        // a cycle reaches everything on it, itself included
        assert_eq!(
            transitive_closure(&[(1, 2), (2, 1)]),
            [(1, 1), (1, 2), (2, 1), (2, 2)]
        );
    }

    #[test]
    fn epochs_are_separate_graphs() {
        let (mut s, input) = closure_graph();
        s.push_input(input, Message::Pair(1, 2));
        s.advance_epoch(input);
        s.push_input(input, Message::Pair(2, 3));
        s.push_input(input, Message::Pair(3, 4));
        s.close_input(input);
        s.run();
        assert_eq!(pairs(&s, 0), [(1, 2)]);
        assert_eq!(pairs(&s, 1), [(2, 3), (2, 4), (3, 4)]);
        assert!(s.active.is_empty());
    }
}
