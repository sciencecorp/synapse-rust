use crate::api::{DeviceConfiguration, NodeConnection};
use crate::{Error, Node, Result};

/// A signal chain: nodes, and the connections between them.
///
/// ```
/// use synapse::api::{BroadbandSourceConfig, DiskWriterConfig};
/// use synapse::{Config, Node};
///
/// let mut config = Config::new();
/// let source = config.add(Node::broadband_source(BroadbandSourceConfig {
///     peripheral_id: 100,
///     sample_rate_hz: 30_000,
///     bit_width: 12,
///     ..Default::default()
/// }))?;
/// let writer = config.add(Node::disk_writer(DiskWriterConfig {
///     filename: "recording".into(),
///     ..Default::default()
/// }))?;
/// config.connect(source, writer)?;
/// # Ok::<(), synapse::Error>(())
/// ```
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Config {
    nodes: Vec<Node>,
    connections: Vec<(u32, u32)>,
}

impl Config {
    /// An empty configuration.
    pub fn new() -> Self {
        Self::default()
    }

    /// The nodes, in the order they were added.
    pub fn nodes(&self) -> &[Node] {
        &self.nodes
    }

    /// The connections, as `(source id, destination id)`.
    pub fn connections(&self) -> &[(u32, u32)] {
        &self.connections
    }

    /// The node with this id.
    pub fn node(&self, id: u32) -> Option<&Node> {
        self.nodes.iter().find(|n| n.id == Some(id))
    }

    /// Adds a node, gives it the next id (one more than the highest in use,
    /// so 1, 2, 3... in the usual case) and returns that id.
    pub fn add(&mut self, node: Node) -> Result<u32> {
        let id = self.next_id().ok_or_else(|| {
            Error::InvalidArgument("no node id is left above the highest in use".into())
        })?;
        self.add_with_id(node, id)
    }

    /// One more than the highest id in use, unless that is the last id there is.
    fn next_id(&self) -> Option<u32> {
        let highest = self.nodes.iter().filter_map(|n| n.id).max().unwrap_or(0);
        highest.checked_add(1)
    }

    /// Adds a node under an id of the caller's choosing, which must be
    /// non-zero and not in use.
    pub fn add_with_id(&mut self, mut node: Node, id: u32) -> Result<u32> {
        if node.id.is_some() {
            return Err(Error::InvalidArgument("node must not have an id".into()));
        }
        if id == 0 {
            return Err(Error::InvalidArgument("node id must not be 0".into()));
        }
        if self.node(id).is_some() {
            return Err(Error::InvalidArgument("node id must be unique".into()));
        }
        node.id = Some(id);
        self.nodes.push(node);
        Ok(id)
    }

    /// Connects the output of node `src` to the input of node `dst`. Both must
    /// already be in this configuration.
    pub fn connect(&mut self, src: u32, dst: u32) -> Result<()> {
        if self.node(src).is_none() || self.node(dst).is_none() {
            return Err(Error::InvalidArgument(
                "source and destination nodes must be in the config".into(),
            ));
        }
        self.connections.push((src, dst));
        Ok(())
    }

    /// The configuration as it is sent to the device.
    pub fn to_proto(&self) -> DeviceConfiguration {
        DeviceConfiguration {
            nodes: self.nodes.iter().map(Node::to_proto).collect(),
            connections: self
                .connections
                .iter()
                .map(|&(src_node_id, dst_node_id)| NodeConnection {
                    src_node_id,
                    dst_node_id,
                })
                .collect(),
        }
    }

    /// Reads a device's configuration, such as `DeviceInfo.configuration`.
    ///
    /// Every node is kept, including one of a type this crate does not know:
    /// dropping it would silently shorten the signal chain when the result is
    /// sent back. A node without an id is given one; a connection that names a
    /// node that is not there is left out.
    pub fn from_proto(proto: DeviceConfiguration) -> Self {
        let mut config = Config::new();
        let mut unnumbered = Vec::new();
        for node in proto.nodes {
            let node = Node::from_proto(node);
            if node.id.is_some() {
                config.nodes.push(node);
            } else {
                unnumbered.push((config.nodes.len(), node));
                // Hold the position; the id is chosen once the ids the device
                // did assign are all known.
                config.nodes.push(Node {
                    id: None,
                    node_type: 0,
                    config: None,
                });
            }
        }
        if !unnumbered.is_empty() {
            // Above the highest id in use, then, should those run out, any id
            // that is free.
            let mut used: std::collections::HashSet<u32> =
                config.nodes.iter().filter_map(|n| n.id).collect();
            let above = config.next_id().map(|next| next..=u32::MAX);
            let mut ids = above.into_iter().flatten().chain(1..=u32::MAX);
            for (index, mut node) in unnumbered {
                node.id = ids.find(|id| used.insert(*id));
                config.nodes[index] = node;
            }
        }
        for c in proto.connections {
            if config.node(c.src_node_id).is_some() && config.node(c.dst_node_id).is_some() {
                config.connections.push((c.src_node_id, c.dst_node_id));
            }
        }
        config
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::{self, node_config, spike_detector_config, NodeType};

    fn detector() -> Node {
        Node::spike_detector(api::SpikeDetectorConfig {
            samples_per_spike: 48,
            config: Some(spike_detector_config::Config::Thresholder(
                api::Thresholder { threshold_u_v: -60 },
            )),
        })
    }

    #[test]
    fn add_assigns_sequential_ids() {
        let mut config = Config::new();
        let a = config
            .add(Node::broadband_source(Default::default()))
            .unwrap();
        let b = config.add(detector()).unwrap();
        assert_eq!((a, b), (1, 2));
        assert_eq!(
            config.node(2).unwrap().kind(),
            Some(NodeType::KSpikeDetector)
        );
    }

    #[test]
    fn ids_must_be_unique_and_unset() {
        let mut config = Config::new();
        config.add_with_id(detector(), 2).unwrap();
        assert!(config.add_with_id(detector(), 2).is_err());
        assert!(config.add_with_id(detector(), 0).is_err());
        // Automatic ids carry on from the highest in use.
        assert_eq!(config.add(detector()).unwrap(), 3);

        let mut taken = detector();
        taken.id = Some(9);
        assert!(config.add(taken).is_err());
    }

    #[test]
    fn connect_needs_both_nodes() {
        let mut config = Config::new();
        let a = config.add(detector()).unwrap();
        assert!(config.connect(a, 7).is_err());
        let b = config.add(Node::spike_binner(Default::default())).unwrap();
        config.connect(a, b).unwrap();
        assert_eq!(config.connections(), &[(1, 2)]);
    }

    #[test]
    fn round_trips_through_proto() {
        let mut config = Config::new();
        let source = config
            .add(Node::broadband_source(api::BroadbandSourceConfig {
                peripheral_id: 100,
                sample_rate_hz: 30_000,
                bit_width: 12,
                gain: 20.0,
                signal: None,
            }))
            .unwrap();
        let det = config.add(detector()).unwrap();
        config.connect(source, det).unwrap();

        let proto = config.to_proto();
        assert_eq!(proto.nodes[1].r#type, NodeType::KSpikeDetector as i32);
        assert_eq!(proto.nodes[1].id, 2);
        assert!(matches!(
            proto.nodes[1].config,
            Some(node_config::Config::SpikeDetector(_))
        ));
        assert_eq!(proto.connections[0].src_node_id, 1);
        assert_eq!(proto.connections[0].dst_node_id, 2);

        assert_eq!(Config::from_proto(proto), config);
    }

    #[test]
    fn the_highest_id_does_not_overflow() {
        let mut config = Config::new();
        config
            .add_with_id(Node::spike_binner(Default::default()), u32::MAX)
            .unwrap();
        assert!(config.add(Node::spike_binner(Default::default())).is_err());

        let proto = DeviceConfiguration {
            nodes: vec![
                crate::api::NodeConfig {
                    id: u32::MAX,
                    ..Default::default()
                },
                crate::api::NodeConfig::default(),
            ],
            ..Default::default()
        };
        let config = Config::from_proto(proto);
        assert_eq!(config.nodes()[1].to_proto().id, 1);
    }

    #[test]
    fn from_proto_keeps_unknown_types_and_numbers_the_unnumbered() {
        let proto = DeviceConfiguration {
            nodes: vec![
                api::NodeConfig {
                    r#type: 999,
                    id: 1,
                    config: None,
                },
                api::NodeConfig {
                    r#type: NodeType::KSpikeBinner as i32,
                    id: 0,
                    config: None,
                },
            ],
            connections: vec![
                NodeConnection {
                    src_node_id: 1,
                    dst_node_id: 2,
                },
                NodeConnection {
                    src_node_id: 1,
                    dst_node_id: 5,
                },
            ],
        };
        let config = Config::from_proto(proto);
        assert_eq!(config.nodes().len(), 2);
        assert_eq!(config.nodes()[0].node_type, 999);
        assert_eq!(config.nodes()[0].kind(), None);
        assert_eq!(config.nodes()[1].id, Some(2));
        assert_eq!(config.connections(), &[(1, 2)]);
        assert_eq!(config.to_proto().nodes[0].r#type, 999);
    }
}
