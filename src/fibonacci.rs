//! The Fibonacci numbers, computed by going around a loop.
//!
//! ```text
//! input → ingress → step → egress → output
//!                   ↑  ↓
//!                 feedback
//! ```

use std::collections::HashMap;

use crate::{
    graph::{Graph, Node},
    scheduler::Scheduler,
    types::{Context, EdgeId, Message, Timestamp, TimestampAction, Vertex, VertexId},
};

/// Receives the `i`th Fibonacci number at iteration `i`, sends it out of the
/// loop (output 1), and sends the next one around (output 0). Stops after `n`.
struct FibonacciStep {
    n: u64,
    /// The number received at the previous iteration, for each epoch.
    prev: HashMap<u64, usize>,
}

impl Vertex for FibonacciStep {
    fn on_recv(&mut self, ctx: &mut Context, _edge: EdgeId, msg: Message, time: Timestamp) {
        let Message::Record(x) = msg else {
            panic!("unexpected message {msg}")
        };
        if time.counters[0] == self.n {
            self.prev.remove(&time.epoch);
            return;
        }
        // nothing comes before the first number, 0; a 1 there makes the next
        // one 1
        let prev = self.prev.insert(time.epoch, x).unwrap_or(1);
        ctx.send_by(ctx.output(1), Message::Record(x), time.clone());
        ctx.send_by(ctx.output(0), Message::Record(prev + x), time);
    }

    fn on_notify(&mut self, _ctx: &mut Context, _time: Timestamp) {
        unreachable!("never asks for a notification")
    }
}

/// A graph that computes `n` Fibonacci numbers in each epoch that `Record(0)`
/// is pushed. Returns the scheduler and the input vertex.
fn fibonacci_graph(n: u64) -> (Scheduler, VertexId) {
    let mut g = Graph::new();
    let input = g.add_node(Node::Input);
    let ingress = g.add_node(Node::Loop(TimestampAction::Ingress));
    let step = g.add_node(Node::Operator(Box::new(FibonacciStep {
        n,
        prev: HashMap::new(),
    })));
    let feedback = g.add_node(Node::Loop(TimestampAction::Feedback));
    let egress = g.add_node(Node::Loop(TimestampAction::Egress));
    let output = g.add_node(Node::Output);
    g.add_edge(input, ingress);
    g.add_edge(ingress, step);
    g.add_edge(step, feedback); // output 0
    g.add_edge(step, egress); // output 1
    g.add_edge(feedback, step);
    g.add_edge(egress, output);

    (Scheduler::new(g), input)
}

/// The first `n` Fibonacci numbers, starting from 0.
fn fibonacci(n: u64) -> Vec<usize> {
    let (mut s, input) = fibonacci_graph(n);
    s.push_input(input, Message::Record(0));
    s.close_input(input);
    s.run();
    s.output
        .into_iter()
        .map(|(_, msg, _)| match msg {
            Message::Record(x) => x,
            _ => panic!("unexpected output {msg}"),
        })
        .collect()
}

pub fn fibonacci_example() {
    println!("fibonacci: {:?}", fibonacci(10));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_fibonacci_numbers() {
        assert_eq!(fibonacci(0), []);
        assert_eq!(fibonacci(1), [0]);
        assert_eq!(fibonacci(10), [0, 1, 1, 2, 3, 5, 8, 13, 21, 34]);
    }

    #[test]
    fn epochs_in_the_loop_together_do_not_mix() {
        let (mut s, input) = fibonacci_graph(5);
        s.push_input(input, Message::Record(0));
        s.advance_epoch(input);
        s.push_input(input, Message::Record(0));
        s.close_input(input);
        s.run();
        for epoch in [0, 1] {
            let got: Vec<_> = s
                .output
                .iter()
                .filter(|(_, _, time)| time.epoch == epoch)
                .map(|(_, msg, _)| msg.clone())
                .collect();
            assert_eq!(got, [0, 1, 1, 2, 3].map(Message::Record), "epoch {epoch}");
        }
    }
}
