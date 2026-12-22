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
    /// The number received at the previous iteration, for each run of the
    /// loop, identified by the time it was entered at.
    prev: HashMap<Timestamp, usize>,
}

impl Vertex for FibonacciStep {
    fn on_recv(&mut self, ctx: &mut Context, _edge: EdgeId, msg: Message, time: Timestamp) {
        let Message::Record(x) = msg else {
            panic!("unexpected message {msg}")
        };
        let run = time.egress();
        if time.iteration() == self.n {
            self.prev.remove(&run);
            return;
        }
        // nothing comes before the first number, 0; a 1 there makes the next
        // one 1
        let prev = self.prev.insert(run, x).unwrap_or(1);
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

    /// Starts the inner loop (output 0) in outer iterations 0 and 1, going
    /// around the outer loop (output 1) in between.
    struct Twice;

    impl Vertex for Twice {
        fn on_recv(&mut self, ctx: &mut Context, _edge: EdgeId, msg: Message, time: Timestamp) {
            ctx.send_by(ctx.output(0), msg.clone(), time.clone());
            if time.iteration() == 0 {
                ctx.send_by(ctx.output(1), msg, time);
            }
        }

        fn on_notify(&mut self, _ctx: &mut Context, _time: Timestamp) {
            unreachable!()
        }
    }

    #[test]
    fn works_inside_an_outer_loop() {
        use TimestampAction::*;
        let mut g = Graph::new();
        let input = g.add_node(Node::Input);
        let outer_ingress = g.add_node(Node::Loop(Ingress));
        let twice = g.add_node(Node::Operator(Box::new(Twice)));
        let outer_feedback = g.add_node(Node::Loop(Feedback));
        let ingress = g.add_node(Node::Loop(Ingress));
        let step = g.add_node(Node::Operator(Box::new(FibonacciStep {
            n: 5,
            prev: HashMap::new(),
        })));
        let feedback = g.add_node(Node::Loop(Feedback));
        let egress = g.add_node(Node::Loop(Egress));
        let outer_egress = g.add_node(Node::Loop(Egress));
        let output = g.add_node(Node::Output);
        g.add_edge(input, outer_ingress);
        g.add_edge(outer_ingress, twice);
        g.add_edge(twice, ingress);
        g.add_edge(twice, outer_feedback);
        g.add_edge(outer_feedback, twice);
        g.add_edge(ingress, step);
        g.add_edge(step, feedback);
        g.add_edge(step, egress);
        g.add_edge(feedback, step);
        g.add_edge(egress, outer_egress);
        g.add_edge(outer_egress, output);
        let mut s = Scheduler::new(g);

        s.push_input(input, Message::Record(0));
        s.close_input(input);
        s.run();
        // the two runs overlap, so their numbers come out interleaved
        let mut got: Vec<_> = s
            .output
            .iter()
            .map(|(_, msg, _)| match msg {
                Message::Record(x) => *x,
                _ => panic!("unexpected output {msg}"),
            })
            .collect();
        got.sort();
        assert_eq!(got, [0, 0, 1, 1, 1, 1, 2, 2, 3, 3]);
        assert!(s.active.is_empty());
    }
}
