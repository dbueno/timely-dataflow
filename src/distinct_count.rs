use std::collections::HashMap;

use crate::types::{
    Context, EdgeId,
    Message::{self, Count},
    Timestamp, Vertex,
};

#[derive(Default)]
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
