use std::collections::HashMap;

use crate::types::{
    self, Context, EdgeId,
    Message::{self, Count},
    Timestamp, Vertex,
};

use crate::{
    graph::{Graph, Node},
    scheduler::Scheduler,
};

#[derive(Default, PartialEq, Eq)]
pub struct DistinctCount {
    counts: HashMap<Timestamp, HashMap<Message, usize>>,
}

impl DistinctCount {
    pub fn new() -> Self {
        Self::default()
    }
}

impl Vertex for DistinctCount {
    /// `v.OnRecv(e, m, t)`: a message `msg` at `time` arrived on `edge`.
    fn on_recv(&mut self, ctx: &mut Context, _edge: EdgeId, msg: Message, time: Timestamp) {
        if !self.counts.contains_key(&time) {
            self.counts.insert(time.clone(), HashMap::new());
            ctx.notify_at(time.clone());
        }

        if !self.counts[&time].contains_key(&msg) {
            self.counts.get_mut(&time).unwrap().insert(msg.clone(), 0);
            ctx.send_by(ctx.output(0), msg.clone(), time.clone());
        }

        *self.counts.get_mut(&time).unwrap().get_mut(&msg).unwrap() += 1;
    }

    /// `v.OnNotify(t)`: no further `OnRecv` at any `t' ≤ time` will occur.
    fn on_notify(&mut self, ctx: &mut Context, time: Timestamp) {
        if let Some(counts) = self.counts.remove(&time) {
            for (msg, count) in counts {
                ctx.send_by(ctx.output(1), Count(Box::new(msg), count), time.clone());
            }
        }
    }
}

pub fn distinct_count_example() {
    let mut g = Graph::new();
    let inp = g.add_node(Node::Input);
    let cnt = g.add_node(Node::Operator(Box::new(DistinctCount::new())));
    let out1 = g.add_node(Node::Output);
    let out2 = g.add_node(Node::Output);
    g.add_edge(inp, cnt);
    g.add_edge(cnt, out1);
    g.add_edge(cnt, out2);
    let mut s = Scheduler::new(g);
    s.push_input(inp, types::Message::Record(0));
    s.push_input(inp, types::Message::Record(1));
    s.push_input(inp, types::Message::Record(0));
    s.close_input(inp);
    s.run();
    for (v, msg, time) in &s.output {
        println!("{v} {time}: {msg}");
    }
}
