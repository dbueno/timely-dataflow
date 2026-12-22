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
    /// Messages not yet delivered, in the order they were sent.
    pub messages: VecDeque<(EdgeId, Message, Timestamp)>,
    /// Notifications asked for and not yet delivered, each at most once.
    pub notifications: Vec<(VertexId, Timestamp)>,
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
            messages: Default::default(),
            notifications: Default::default(),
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
            let e = Event::Message {
                edge,
                msg: msg.clone(),
                time: Timestamp::new(epoch),
            };
            log::trace!("push: {input} {e}");
            self.enqueue(e);
        }
    }

    /// Adds an event and counts its pointstamp. Asking again for a
    /// notification that is already waiting does nothing.
    fn enqueue(&mut self, e: Event) {
        let p = e.pointstamp();
        match e {
            Event::Message { edge, msg, time } => self.messages.push_back((edge, msg, time)),
            Event::Notification { vertex, time } => {
                let n = (vertex, time);
                if self.notifications.contains(&n) {
                    return;
                }
                self.notifications.push(n);
            }
        }
        self.update(p, 1);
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

    /// Queues the events a callback generated, then retires the event it
    /// handled. In that order, so the frontier never passes work still to come.
    fn finish(&mut self, delivered: Pointstamp, generated: Vec<Event>) {
        for e in generated {
            self.enqueue(e);
        }
        self.update(delivered, -1);
    }

    /// Delivers one event: a message, or a notification in the frontier.
    /// Returns false when nothing can be delivered.
    pub fn step(&mut self) -> bool {
        if let Some((edge, msg, time)) = self.messages.pop_front() {
            let delivered = Pointstamp {
                time: time.clone(),
                location: Location::Edge(edge),
            };
            let generated = self.deliver_message(edge, msg, time);
            self.finish(delivered, generated);
            return true;
        }
        for i in 0..self.notifications.len() {
            let (vertex, time) = &self.notifications[i];
            let delivered = Pointstamp {
                time: time.clone(),
                location: Location::Vertex(*vertex),
            };
            if self.active[&delivered].precursor == 0 {
                let (vertex, time) = self.notifications.remove(i);
                let generated = self.deliver_notification(vertex, time);
                self.finish(delivered, generated);
                return true;
            }
        }
        false
    }

    /// Steps until nothing can be delivered.
    pub fn run(&mut self) {
        while self.step() {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        distinct_count::DistinctCount,
        types::{TimestampAction, Vertex},
    };

    /// Input → distinct-count → two outputs. Returns the scheduler and the
    /// input, distinct and counts vertices.
    fn distinct_count_graph() -> (Scheduler, VertexId, VertexId, VertexId) {
        let mut g = Graph::new();
        let input = g.add_node(Node::Input);
        let count = g.add_node(Node::Operator(Box::new(DistinctCount::new())));
        let distinct = g.add_node(Node::Output);
        let counts = g.add_node(Node::Output);
        g.add_edge(input, count);
        g.add_edge(count, distinct);
        g.add_edge(count, counts);
        (Scheduler::new(g), input, distinct, counts)
    }

    #[test]
    fn counts_are_held_until_the_epoch_is_complete() {
        let (mut s, input, distinct, counts) = distinct_count_graph();
        let t = Timestamp::new(0);
        let record = Message::Record;
        for x in [0, 1, 0] {
            s.push_input(input, record(x));
        }
        s.run();
        assert_eq!(
            s.output,
            [
                (distinct, record(0), t.clone()),
                (distinct, record(1), t.clone()),
            ]
        );

        s.output.clear();
        s.close_input(input);
        s.run();
        // the counts come out in hash order
        assert_eq!(s.output.len(), 2);
        for (x, n) in [(0, 2), (1, 1)] {
            let msg = Message::Count(Box::new(record(x)), n);
            assert!(s.output.contains(&(counts, msg, t.clone())));
        }
        assert!(s.messages.is_empty());
        assert!(s.notifications.is_empty());
        assert!(s.active.is_empty());
    }

    #[test]
    fn epoch_completes_while_the_input_stays_open() {
        let (mut s, input, distinct, counts) = distinct_count_graph();
        let record = Message::Record(0);
        let count = |n| Message::Count(Box::new(Message::Record(0)), n);
        let (t0, t1) = (Timestamp::new(0), Timestamp::new(1));

        s.push_input(input, record.clone());
        s.push_input(input, record.clone());
        s.run();
        assert_eq!(s.output, [(distinct, record.clone(), t0.clone())]);

        s.output.clear();
        s.advance_epoch(input);
        s.push_input(input, record.clone());
        s.run();
        // messages are delivered before notifications
        assert_eq!(
            s.output,
            [(distinct, record, t1.clone()), (counts, count(2), t0)]
        );

        s.output.clear();
        s.close_input(input);
        s.run();
        assert_eq!(s.output, [(counts, count(1), t1)]);
        assert!(s.messages.is_empty());
        assert!(s.notifications.is_empty());
        assert!(s.active.is_empty());
    }

    /// Asks twice for the same notification, then once more from inside the
    /// first one. Sends the number of each notification.
    #[derive(Default)]
    struct AskAgain {
        notified: usize,
    }

    impl Vertex for AskAgain {
        fn on_recv(&mut self, ctx: &mut Context, _edge: EdgeId, _msg: Message, time: Timestamp) {
            ctx.notify_at(time.clone());
            ctx.notify_at(time);
        }

        fn on_notify(&mut self, ctx: &mut Context, time: Timestamp) {
            self.notified += 1;
            ctx.send_by(ctx.output(0), Message::Record(self.notified), time.clone());
            if self.notified == 1 {
                ctx.notify_at(time);
            }
        }
    }

    #[test]
    fn waiting_notification_is_not_added_twice() {
        let mut g = Graph::new();
        let input = g.add_node(Node::Input);
        let ask = g.add_node(Node::Operator(Box::new(AskAgain::default())));
        let output = g.add_node(Node::Output);
        g.add_edge(input, ask);
        g.add_edge(ask, output);
        let mut s = Scheduler::new(g);

        s.push_input(input, Message::Record(0));
        s.close_input(input);
        s.run();
        let nth = |n| (output, Message::Record(n), Timestamp::new(0));
        assert_eq!(s.output, [1, 2].map(nth));
        assert!(s.notifications.is_empty());
        assert!(s.active.is_empty());
    }

    /// Input → ingress → `body` → egress → output, with a feedback vertex from
    /// `body`'s output 0 back to it; output 1 leaves the loop. Returns the
    /// scheduler and the input and output vertices.
    fn loop_graph(body: impl Vertex + 'static) -> (Scheduler, VertexId, VertexId) {
        let mut g = Graph::new();
        let input = g.add_node(Node::Input);
        let ingress = g.add_node(Node::Loop(TimestampAction::Ingress));
        let body = g.add_node(Node::Operator(Box::new(body)));
        let feedback = g.add_node(Node::Loop(TimestampAction::Feedback));
        let egress = g.add_node(Node::Loop(TimestampAction::Egress));
        let output = g.add_node(Node::Output);
        g.add_edge(input, ingress);
        g.add_edge(ingress, body);
        g.add_edge(body, feedback);
        g.add_edge(body, egress);
        g.add_edge(feedback, body);
        g.add_edge(egress, output);
        (Scheduler::new(g), input, output)
    }

    /// Sends each message around the loop (output 0) three times, then out of
    /// it (output 1).
    struct ThreeTimes;

    impl Vertex for ThreeTimes {
        fn on_recv(&mut self, ctx: &mut Context, _edge: EdgeId, msg: Message, time: Timestamp) {
            let output = if time.counters[0] < 3 { 0 } else { 1 };
            ctx.send_by(ctx.output(output), msg, time);
        }

        fn on_notify(&mut self, _ctx: &mut Context, _time: Timestamp) {
            unreachable!()
        }
    }

    #[test]
    fn message_goes_around_a_loop() {
        let (mut s, input, output) = loop_graph(ThreeTimes);
        s.push_input(input, Message::Record(7));
        s.close_input(input);
        s.run();
        assert_eq!(s.output, [(output, Message::Record(7), Timestamp::new(0))]);
        assert!(s.messages.is_empty());
        assert!(s.notifications.is_empty());
        assert!(s.active.is_empty());
    }

    /// Asks for notifications at iterations 3, 2, 1, 0, in that order. Each
    /// one reports the messages received so far (output 1) and sends a message
    /// to the next iteration (output 0).
    #[derive(Default)]
    struct Countdown {
        received: usize,
    }

    impl Vertex for Countdown {
        fn on_recv(&mut self, ctx: &mut Context, _edge: EdgeId, _msg: Message, time: Timestamp) {
            self.received += 1;
            if time.counters[0] == 0 {
                for i in (0..=3).rev() {
                    ctx.notify_at(Timestamp {
                        epoch: time.epoch,
                        counters: vec![i],
                    });
                }
            }
        }

        fn on_notify(&mut self, ctx: &mut Context, time: Timestamp) {
            let i = time.counters[0];
            let report = Message::Count(Box::new(Message::Record(i as usize)), self.received);
            ctx.send_by(ctx.output(1), report, time.clone());
            if i < 3 {
                ctx.send_by(ctx.output(0), Message::Record(0), time);
            }
        }
    }

    #[test]
    fn iterations_are_notified_in_order() {
        let (mut s, input, output) = loop_graph(Countdown::default());

        s.push_input(input, Message::Record(0));
        s.run();
        assert_eq!(s.output, [], "the input can still send at epoch 0");

        s.close_input(input);
        s.run();
        // iteration i has seen the first message and one from each before it
        let report = |i| {
            let msg = Message::Count(Box::new(Message::Record(i)), i + 1);
            (output, msg, Timestamp::new(0))
        };
        assert_eq!(s.output, [0, 1, 2, 3].map(report));
        assert!(s.messages.is_empty());
        assert!(s.notifications.is_empty());
        assert!(s.active.is_empty());
    }
}
