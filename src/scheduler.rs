//! A single-threaded timely dataflow scheduler (§2.3).

use std::collections::{HashMap, VecDeque};

use crate::{
    app::all_pairs,
    graph::{Graph, Node},
    summary::PathSummary,
    types::{Context, EdgeId, Event, Location, Message, Pointstamp, Timestamp, VertexId},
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
        let inputs: Vec<_> = graph.inputs().collect();
        let input_epochs = inputs.iter().map(|&input| (input, Some(0))).collect();
        let mut s = Scheduler {
            graph,
            summaries,
            active: Default::default(),
            queue: Default::default(),
            input_epochs,
            output: Default::default(),
        };
        inputs.into_iter().for_each(|input| {
            s.update(
                Pointstamp {
                    time: Timestamp::new(0),
                    location: Location::Vertex(input),
                },
                1,
            )
        });
        s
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
            .get(&input)
            .expect("not an input")
            .unwrap_or_else(|| panic!("{input} is closed"));
        let edge_ids: Vec<_> = self.graph.outgoing(input).collect();
        for edge in edge_ids {
            let time = Timestamp::new(epoch);
            let e = Event::Message {
                edge: edge,
                msg: msg.clone(),
                time: time.clone(),
            };
            log::trace!("push: {input} {e}");
            self.queue.push_back(e);
            self.update(
                Pointstamp {
                    time,
                    location: Location::Edge(edge),
                },
                1,
            );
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

    fn deliver_message(&mut self, edge: EdgeId, msg: Message, time: Timestamp) -> Vec<Event> {
        let v = self.graph.edge(edge).dst;
        let outputs: Vec<_> = self.graph.outgoing(v).collect();
        let generated = match self.graph.node_mut(v) {
            Node::Operator(op) => {
                let mut ctx = Context::new(v, time.clone(), outputs);
                op.on_recv(&mut ctx, edge, msg, time);
                ctx.generated
            }
            Node::Loop(a) => {
                let t = a.apply(&time);
                outputs
                    .into_iter()
                    .map(|e| Event::Message {
                        edge: e,
                        msg: msg.clone(),
                        time: t.clone(),
                    })
                    .collect()
            }
            Node::Output => {
                self.output.push((v, msg, time));
                vec![]
            }
            Node::Input => panic!("message sent to input {v}"),
        };
        generated
    }

    fn deliver_notification(&mut self, vertex: VertexId, time: Timestamp) -> Vec<Event> {
        let outputs: Vec<_> = self.graph.outgoing(vertex).collect();
        match self.graph.node_mut(vertex) {
            Node::Operator(op) => {
                let mut ctx = Context::new(vertex, time.clone(), outputs);
                op.on_notify(&mut ctx, time);
                ctx.generated
            }
            // only operators can call `notify_at`
            Node::Loop(_) | Node::Output | Node::Input => {
                panic!("notification at non-operator {vertex}")
            }
        }
    }

    /// Delivers one event: a message, or a notification in the frontier.
    /// Returns false when nothing can be delivered.
    pub fn step(&mut self) -> bool {
        use Event::*;
        if let Some(i) = self
            .queue
            .iter()
            .position(|e| matches!(e, Event::Message { .. }))
        {
            let Message { edge, msg, time } = self.queue.remove(i).unwrap() else {
                unreachable!()
            };
            // deliver event
            self.deliver_message(edge, msg, time);
            return true;
        }
        if let Some(i) = self.queue.iter().position(|e| {
            matches!(e, Event::Notification { .. })
                && self
                    .active
                    .get(&e.pointstamp())
                    .is_some_and(|c| c.precursor == 0)
        }) {
            let Notification { vertex, time } = self.queue.remove(i).unwrap() else {
                unreachable!()
            };
            self.deliver_notification(vertex, time);
            return true;
        }
        return false;
    }

    /// Steps until nothing can be delivered.
    pub fn run(&mut self) {
        while self.step() {}
    }
}
