//! A single-threaded timely dataflow scheduler (§2.3).

use std::collections::{HashMap, VecDeque};

use crate::{
    app::WeightedGraph,
    graph::Graph,
    summary::PathSummary,
    types::{Event, Location, Message, Pointstamp, Timestamp, VertexId},
};

/// The counts kept for each active pointstamp.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PointstampCounts {
    /// Outstanding events bearing the pointstamp.
    pub occurrence: i64,
    /// Active pointstamps that could-result-in this one. Zero means it is in
    /// the frontier.
    pub precursor: usize,
}

pub struct Scheduler {
    pub graph: Graph,
    /// `Ψ[l1, l2]`: the minimal path summary from `l1` to `l2`; absent when
    /// there is no path.
    pub summaries: HashMap<(Location, Location), PathSummary>,
    /// Pointstamps with at least one unprocessed event.
    pub active: HashMap<Pointstamp, PointstampCounts>,
    /// Events not yet delivered.
    pub queue: VecDeque<Event>,
    /// Each input's current epoch, or `None` once it is closed.
    pub input_epochs: HashMap<VertexId, Option<u64>>,
    /// Messages that reached an output vertex, for the external consumer.
    pub output: Vec<(VertexId, Message, Timestamp)>,
}

impl Scheduler {
    /// Computes `Ψ` and makes an active pointstamp at each input for epoch 0,
    /// with occurrence count one and precursor count zero.
    pub fn new(graph: Graph) -> Self {
        let summaries = Self::compute_summaries(&graph);
        Scheduler {
            graph,
            summaries,
            active: Default::default(),
            queue: Default::default(),
            input_epochs: Default::default(),
            output: Default::default(),
        }
    }

    /// Computes `Ψ[l1, l2]` for every pair of connected locations.
    pub fn compute_summaries(_graph: &Graph) -> HashMap<(Location, Location), PathSummary> {
        unimplemented!()
    }

    /// `(t1, l1)` could-result-in `(t2, l2)` iff `Ψ[l1, l2](t1) ≤ t2`.
    pub fn could_result_in(&self, _p1: &Pointstamp, _p2: &Pointstamp) -> bool {
        unimplemented!()
    }

    /// Adds `delta` to `p`'s occurrence count, updating precursor counts when
    /// `p` enters or leaves the active set.
    pub fn update(&mut self, _p: Pointstamp, _delta: i64) {
        unimplemented!()
    }

    /// Active pointstamps with precursor count zero.
    pub fn frontier(&self) -> Vec<Pointstamp> {
        unimplemented!()
    }

    /// Feeds `msg` into `input` at its current epoch, on each of its outgoing
    /// edges. Panics if the input is closed.
    pub fn push_input(&mut self, input: VertexId, msg: Message) {
        let epoch = self
            .input_epochs
            .entry(input)
            .or_insert_with(|| Some(0))
            .unwrap();
        for edge in self.graph.outgoing(input) {
            let e = Event::Message {
                edge: edge,
                msg: msg.clone(),
                time: Timestamp {
                    epoch,
                    counters: vec![0],
                },
            };
            log::trace!("push: {input} {e}");
            self.queue.push_back(e);
        }
    }

    /// Marks `input`'s current epoch complete: adds the pointstamp for the
    /// next epoch, then removes the one for the current epoch.
    pub fn advance_epoch(&mut self, _input: VertexId) {
        unimplemented!()
    }

    /// Removes any active pointstamps at `input`; it accepts no more messages.
    pub fn close_input(&mut self, _input: VertexId) {
        unimplemented!()
    }

    /// Delivers one event: a message, or a notification in the frontier.
    /// Returns false when nothing can be delivered.
    pub fn step(&mut self) -> bool {
        unimplemented!()
    }

    /// Steps until nothing can be delivered.
    pub fn run(&mut self) {
        while self.step() {}
    }
}
