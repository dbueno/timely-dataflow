//! Core types for timely dataflow, following Murray et al., "Naiad: A Timely
//! Dataflow System" (SOSP 2013), §2.

use std::cmp::Ordering;
use std::fmt;

/// Index of a vertex in the dataflow graph.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct VertexId(pub usize);

/// Index of an edge in the dataflow graph.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct EdgeId(pub usize);

/// A logical timestamp (§2.1): `(e ∈ N, ⟨c1, …, ck⟩ ∈ N^k)`, with one loop
/// counter for each of the `k` loop contexts that contain the edge the
/// timestamp travels on.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Timestamp {
    pub epoch: u64,
    /// Outermost loop first.
    pub counters: Vec<u64>,
}

impl Timestamp {
    /// The first timestamp of `epoch` outside any loop.
    pub fn new(epoch: u64) -> Self {
        Timestamp {
            epoch,
            counters: Vec::new(),
        }
    }

    /// The iteration of the innermost loop: `ck` in `(e, ⟨c1..ck⟩)`. Panics
    /// outside any loop. `egress` gives the rest of the timestamp, which
    /// identifies the run of that loop.
    pub fn iteration(&self) -> u64 {
        *self.counters.last().expect("not in a loop")
    }

    pub fn next(&self, action: &TimestampAction) -> Self {
        use TimestampAction::*;
        match action {
            Ingress => self.ingress(),
            Egress => self.egress(),
            Feedback => self.feedback(),
        }
    }

    /// Ingress: `(e, ⟨c1..ck⟩) -> (e, ⟨c1..ck, 0⟩)`.
    pub fn ingress(&self) -> Self {
        let mut r = self.clone();
        r.counters.push(0);
        r
    }

    /// Egress: `(e, ⟨c1..ck, ck+1⟩) -> (e, ⟨c1..ck⟩)`.
    pub fn egress(&self) -> Self {
        let mut r = self.clone();
        r.counters.pop();
        r
    }

    /// Feedback: `(e, ⟨c1..ck⟩) -> (e, ⟨c1..ck + 1⟩)`.
    pub fn feedback(&self) -> Self {
        let mut r = self.clone();
        *r.counters.last_mut().unwrap() += 1;
        r
    }
}

/// `t1 ≤ t2` iff they are in the same loop context (same number of counters),
/// `x1 ≤ x2`, and `c1 ≤ c2` lexicographically. This is a partial order:
/// `(0, ⟨1⟩)` and `(1, ⟨0⟩)` are incomparable, as are timestamps from
/// different loop contexts.
impl PartialOrd for Timestamp {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        if self.counters.len() != other.counters.len() {
            // different loop contexts are incomparable
            return None;
        }
        match (
            self.epoch.cmp(&other.epoch),
            self.counters.cmp(&other.counters),
        ) {
            (x, y) if x == y => Some(x),
            (Ordering::Equal, y) => Some(y),
            (x, Ordering::Equal) => Some(x),
            _ => None,
        }
    }
}

/// What a system-provided vertex does to the timestamps passing through it
/// (§2.1). User vertices leave timestamps unchanged.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TimestampAction {
    Ingress,
    Egress,
    Feedback,
}

impl TimestampAction {
    pub fn apply(self, t: &Timestamp) -> Timestamp {
        match self {
            TimestampAction::Ingress => t.ingress(),
            TimestampAction::Egress => t.egress(),
            TimestampAction::Feedback => t.feedback(),
        }
    }
}

/// Where an event happens: a message sits on an edge, a notification at a
/// vertex.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Location {
    Vertex(VertexId),
    Edge(EdgeId),
}

/// `(t ∈ Timestamp, l ∈ Edge ∪ Vertex)` (§2.3).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Pointstamp {
    pub time: Timestamp,
    pub location: Location,
}

/// The data carried on edges. Add a variant for each kind of record.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Message {
    Record(usize),
    Count(Box<Message>, usize),
    /// An edge or path from the first node to the second.
    Pair(usize, usize),
}

/// An unprocessed event: a queued `OnRecv` or `OnNotify` invocation.
#[derive(Clone, Debug)]
pub enum Event {
    /// From `u.SendBy(edge, msg, time)`; delivered as `v.OnRecv(edge, msg,
    /// time)` where `v` is `edge`'s destination.
    Message {
        edge: EdgeId,
        msg: Message,
        time: Timestamp,
    },
    /// From `v.NotifyAt(time)`; delivered as `v.OnNotify(time)`.
    Notification { vertex: VertexId, time: Timestamp },
}

impl Event {
    /// `(t, e)` for a message on `e`, `(t, v)` for a notification at `v`.
    pub fn pointstamp(&self) -> Pointstamp {
        use Event::*;
        let (time, location) = match self {
            Message { time, edge, .. } => (time, Location::Edge(*edge)),
            Notification { vertex, time } => (time, Location::Vertex(*vertex)),
        };
        Pointstamp {
            time: time.clone(),
            location,
        }
    }
}

/// The system-provided methods a vertex may call from inside its callbacks
/// (§2.2). One is built per callback invocation; it records the events the
/// callback generates for the scheduler to collect afterwards.
pub struct Context {
    /// The vertex whose callback is running.
    pub vertex: VertexId,
    /// The timestamp the callback was invoked with. `send_by` and `notify_at`
    /// may only use times `t' ≥ time`.
    pub time: Timestamp,
    /// The vertex's outgoing edges, in the order they were added to the graph.
    /// Output `i` is `outputs[i]`.
    pub outputs: Vec<EdgeId>,
    /// Events generated by this callback, in call order.
    pub generated: Vec<Event>,
}

impl Context {
    pub fn new(vertex: VertexId, time: Timestamp, outputs: Vec<EdgeId>) -> Self {
        Context {
            vertex,
            time,
            outputs,
            generated: Vec::new(),
        }
    }

    /// The edge for the vertex's output `i`, numbered from 0 in the order its
    /// outgoing edges were added. Panics if the vertex has no output `i`.
    pub fn output(&self, i: usize) -> EdgeId {
        match self.outputs.get(i) {
            Some(&e) => e,
            None => panic!(
                "{:?} has {} outputs, no output {i}",
                self.vertex,
                self.outputs.len()
            ),
        }
    }

    /// `this.SendBy(e, m, t)`. Panics if `time` is not `≥` the callback's time.
    pub fn send_by(&mut self, edge: EdgeId, msg: Message, time: Timestamp) {
        self.check_time("send_by", &time);
        self.generated.push(Event::Message { edge, msg, time });
    }

    /// `this.NotifyAt(t)`. Asking again while the notification is waiting does
    /// nothing. Panics if `time` is not `≥` the callback's time.
    pub fn notify_at(&mut self, time: Timestamp) {
        self.check_time("notify_at", &time);
        self.generated.push(Event::Notification {
            vertex: self.vertex,
            time,
        });
    }

    fn check_time(&self, method: &str, time: &Timestamp) {
        assert!(
            *time >= self.time,
            "{:?}: {method} at {time:?}, earlier than or incomparable to callback time {:?}",
            self.vertex,
            self.time,
        );
    }
}

/// A timely dataflow vertex (§2.2). Callbacks may modify arbitrary per-vertex
/// state, but may only send or request notification at times `≥` the time
/// they were invoked with.
pub trait Vertex {
    /// `v.OnRecv(e, m, t)`: a message `msg` at `time` arrived on `edge`.
    fn on_recv(&mut self, ctx: &mut Context, edge: EdgeId, msg: Message, time: Timestamp);

    /// `v.OnNotify(t)`: no further `OnRecv` at any `t' ≤ time` will occur.
    fn on_notify(&mut self, ctx: &mut Context, time: Timestamp);
}

impl fmt::Display for VertexId {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "v{}", self.0)
    }
}

impl fmt::Display for EdgeId {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "e{}", self.0)
    }
}

/// `(epoch, ⟨c1, …, ck⟩)`, as in the paper.
impl fmt::Display for Timestamp {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "({}, ⟨", self.epoch)?;
        for (i, c) in self.counters.iter().enumerate() {
            if i > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{c}")?;
        }
        write!(f, "⟩)")
    }
}

impl fmt::Display for Location {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Location::Vertex(v) => v.fmt(f),
            Location::Edge(e) => e.fmt(f),
        }
    }
}

/// `time@location`.
impl fmt::Display for Pointstamp {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}@{}", self.time, self.location)
    }
}

/// Same as `Debug`, so new variants need no change here.
impl fmt::Display for Message {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

impl fmt::Display for Event {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Event::Message { edge, msg, time } => write!(f, "msg {msg} at {time}@{edge}"),
            Event::Notification { vertex, time } => write!(f, "notify at {time}@{vertex}"),
        }
    }
}
