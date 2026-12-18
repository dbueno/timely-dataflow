//! The structure of a timely dataflow graph (§2.1).

use crate::{
    app::{Semiring, WeightedGraph},
    summary::PathSummary,
    types::{EdgeId, Location, TimestampAction, Vertex, VertexId},
};

/// A directed edge from `src` to `dst`. Messages sent on it by `src` with
/// `SendBy` are delivered to `dst` with `OnRecv`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Edge {
    pub src: VertexId,
    pub dst: VertexId,
}

/// A vertex of the dataflow graph. Inputs, outputs, and the loop vertices are
/// system-provided (§2.1); only operators run user callbacks.
pub enum Node {
    /// Receives messages labeled with epochs from an external producer, which
    /// the scheduler injects on its outgoing edges.
    Input,
    /// Emits the messages it receives to an external consumer.
    Output,
    /// A user vertex.
    Operator(Box<dyn Vertex>),
    /// An ingress, egress or feedback vertex: forwards each message it
    /// receives with its timestamp adjusted by the action.
    Loop(TimestampAction),
}

/// A timely dataflow graph. Ids index `nodes` and `edges`.
#[derive(Default)]
pub struct Graph {
    pub nodes: Vec<Node>,
    pub edges: Vec<Edge>,
}

impl Graph {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add_node(&mut self, node: Node) -> VertexId {
        self.nodes.push(node);
        VertexId(self.nodes.len() - 1)
    }

    pub fn add_edge(&mut self, src: VertexId, dst: VertexId) -> EdgeId {
        self.edges.push(Edge { src, dst });
        EdgeId(self.edges.len() - 1)
    }

    pub fn node(&self, v: VertexId) -> &Node {
        &self.nodes[v.0]
    }

    pub fn node_mut(&mut self, v: VertexId) -> &mut Node {
        &mut self.nodes[v.0]
    }

    pub fn edge(&self, e: EdgeId) -> Edge {
        self.edges[e.0]
    }

    /// Edges leaving `v`, in the order they were added; the `i`th is `v`'s
    /// output `i`.
    pub fn outgoing(&self, v: VertexId) -> impl Iterator<Item = EdgeId> + '_ {
        self.edge_ids().filter(move |&e| self.edge(e).src == v)
    }

    /// Edges entering `v`.
    pub fn incoming(&self, v: VertexId) -> impl Iterator<Item = EdgeId> + '_ {
        self.edge_ids().filter(move |&e| self.edge(e).dst == v)
    }

    pub fn vertex_ids(&self) -> impl Iterator<Item = VertexId> {
        (0..self.nodes.len()).map(VertexId)
    }

    pub fn edge_ids(&self) -> impl Iterator<Item = EdgeId> {
        (0..self.edges.len()).map(EdgeId)
    }

    pub fn inputs(&self) -> impl Iterator<Item = VertexId> + '_ {
        self.vertex_ids()
            .filter(|&v| matches!(self.node(v), Node::Input))
    }

    pub fn outputs(&self) -> impl Iterator<Item = VertexId> + '_ {
        self.vertex_ids()
            .filter(|&v| matches!(self.node(v), Node::Output))
    }
}

impl WeightedGraph for Graph {
    type Node = Location;
    type Weight = PathSummary;

    fn nodes(&self) -> impl Iterator<Item = Location> {
        self.vertex_ids()
            .map(Location::Vertex)
            .chain(self.edge_ids().map(Location::Edge))
    }

    fn successors(&self, n: Location) -> impl Iterator<Item = (Location, PathSummary)> {
        match n {
            Location::Edge(id) => {
                let next = Location::Vertex(self.edge(id).dst);
                vec![(next, PathSummary::one())].into_iter()
            }
            Location::Vertex(id) => {
                let w = match self.node(id) {
                    Node::Loop(a) => PathSummary::from_action(*a),
                    _ => PathSummary::one(),
                };
                self.outgoing(id)
                    .map(|e| (Location::Edge(e), w.clone()))
                    .collect::<Vec<_>>()
                    .into_iter()
            }
        }
    }
}
