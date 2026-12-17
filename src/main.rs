use crate::{
    distinct_count::DistinctCount,
    scheduler::Scheduler,
    types::{Graph, Node},
};

mod distinct_count;
#[allow(dead_code)]
mod app;
#[allow(dead_code)]
mod scheduler;
#[allow(dead_code)]
mod types;

fn distinct_count_example() {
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
    s.run();
}

fn main() {
    env_logger::init();
    distinct_count_example();
}
