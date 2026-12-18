//! A single-threaded timely dataflow scheduler (§2.3).

use std::{
    collections::{HashMap, VecDeque},
    env::set_var,
};

use crate::{
    app::all_pairs,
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
    pub fn compute_summaries(graph: &Graph) -> HashMap<(Location, Location), PathSummary> {
        all_pairs(graph)
    }

    /// `(t1, l1)` could-result-in `(t2, l2)` iff `Ψ[l1, l2](t1) ≤ t2`.
    pub fn could_result_in(&self, p1: &Pointstamp, p2: &Pointstamp) -> bool {
        let Some(summary) = self.summaries.get(&(p1.location, p2.location)) else {
            return false;
        };
        let sum_t1 = summary.apply(&p1.time);
        sum_t1 <= p2.time
    }

    /// Adds `delta` to `p`'s occurrence count, updating precursor counts when
    /// `p` enters or leaves the active set.
    pub fn update(&mut self, p: Pointstamp, delta: i64) {
        // 1. p isn't active => make it active
        if !self.active.contains_key(&p) {
            assert!(delta > 0, "{p}: decrement of inactive pointstamp");
            // initialize new active poinstamp's precursor count to the number of existing active
            // pointstamps that could-result-in p
            let precursor = self
                .active
                .keys()
                .filter(|q| self.could_result_in(q, &p))
                .count();
            // increment precursor count of any pointstamp that p could-result-in
            let succs: Vec<Pointstamp> = self
                .active
                .keys()
                .filter(|q| self.could_result_in(&p, q))
                .cloned()
                .collect();
            for q in succs {
                self.active.get_mut(&q).unwrap().precursor += 1;
            }
            let counts = PointstampCounts {
                occurrence: delta,
                precursor,
            };
            self.active.insert(p, counts);
            return;
        }

        let counts = self.active.get_mut(&p).unwrap();
        let new = counts.occurrence + delta;
        if new < 0 {
            panic!("{p}: delta makes occurrence negative");
        }

        if new > 0 {
            // 2. p is active and its count stays above zero
            counts.occurrence = new;
            return;
        }

        // 3. p's count drops to zero => leaves active
        self.active.remove(&p);
        let succs: Vec<Pointstamp> = self
            .active
            .keys()
            .filter(|q| self.could_result_in(&p, q))
            .cloned()
            .collect();
        for q in succs {
            let val = self.active.get_mut(&q).unwrap();
            val.precursor = val
                .precursor
                .checked_sub(1)
                .unwrap_or_else(|| panic!("{p} leaving: {q} has precursor count 0"))
        }
    }

    /// Active pointstamps with precursor count zero.
    pub fn frontier(&self) -> Vec<Pointstamp> {
        self.active
            .iter()
            .filter_map(|(p, counts)| {
                if counts.precursor == 0 {
                    Some(p.clone())
                } else {
                    None
                }
            })
            .collect()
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
    pub fn advance_epoch(&mut self, input: VertexId) {
        let slot = self.input_epochs.get_mut(&input).expect("not an input");
        let old = slot.unwrap_or_else(|| panic!("{input} is closed"));
        *slot = Some(old + 1);
        let at = |epoch| Pointstamp {
            time: Timestamp::new(epoch),
            location: Location::Vertex(input),
        };
        self.update(at(old + 1), 1); // first: the producer may still send in old + 1
        self.update(at(old), -1); // then: nothing more for old, so downstream can be notified
    }

    /// Removes any active pointstamps at `input`; it accepts no more messages.
    pub fn close_input(&mut self, input: VertexId) {
        let slot = self.input_epochs.get_mut(&input).expect("not an input");
        let epoch = slot
            .take()
            .unwrap_or_else(|| panic!("{input} is already closed"));
        self.update(
            Pointstamp {
                time: Timestamp::new(epoch),
                location: Location::Vertex(input),
            },
            -1,
        );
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
