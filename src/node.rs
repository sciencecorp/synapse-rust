use crate::api::{self, node_config, NodeConfig, NodeType};

/// One node of a signal chain: its type, its settings and, once it is part of
/// a [`Config`](crate::Config), its id.
#[derive(Clone, Debug, PartialEq)]
pub struct Node {
    /// Assigned when the node is added to a [`Config`](crate::Config).
    pub id: Option<u32>,
    /// The `NodeType`, kept as the wire value so a type this crate does not
    /// know yet survives a round trip.
    pub node_type: i32,
    /// The settings for this node type.
    pub config: Option<node_config::Config>,
}

macro_rules! constructors {
    ($($(#[$doc:meta])* $name:ident($cfg:ident) => $ty:ident, $variant:ident;)*) => {
        $(
            $(#[$doc])*
            pub fn $name(config: api::$cfg) -> Self {
                Self::new(NodeType::$ty, node_config::Config::$variant(config))
            }
        )*
    };
}

impl Node {
    fn new(node_type: NodeType, config: node_config::Config) -> Self {
        Self {
            id: None,
            node_type: node_type as i32,
            config: Some(config),
        }
    }

    constructors! {
        /// Samples broadband data from a recording peripheral.
        broadband_source(BroadbandSourceConfig) => KBroadbandSource, BroadbandSource;
        /// Drives an electrical stimulation peripheral.
        electrical_stimulation(ElectricalStimulationConfig) => KElectricalStimulation, ElectricalStimulation;
        /// Drives an optical stimulation peripheral.
        optical_stimulation(OpticalStimulationConfig) => KOpticalStimulation, OpticalStimulation;
        /// Detects spikes in an upstream broadband signal.
        spike_detector(SpikeDetectorConfig) => KSpikeDetector, SpikeDetector;
        /// Reads spikes detected by the peripheral itself.
        spike_source(SpikeSourceConfig) => KSpikeSource, SpikeSource;
        /// Filters an upstream signal by frequency.
        spectral_filter(SpectralFilterConfig) => KSpectralFilter, SpectralFilter;
        /// Records an upstream signal to the device's storage.
        disk_writer(DiskWriterConfig) => KDiskWriter, DiskWriter;
        /// Counts upstream spikes into fixed time bins.
        spike_binner(SpikeBinnerConfig) => KSpikeBinner, SpikeBinner;
        /// Runs an application deployed to the device.
        application(ApplicationNodeConfig) => KApplication, Application;
        /// Captures frames from a camera peripheral.
        camera(CameraConfig) => KCamera, Camera;
    }

    /// The node type, or `None` if the device sent one this crate does not know.
    pub fn kind(&self) -> Option<NodeType> {
        NodeType::try_from(self.node_type).ok()
    }

    /// The node as it is sent to the device.
    pub fn to_proto(&self) -> NodeConfig {
        NodeConfig {
            r#type: self.node_type,
            id: self.id.unwrap_or(0),
            config: self.config.clone(),
        }
    }

    /// Reads a node from a device's configuration. An id of 0 means none.
    pub fn from_proto(proto: NodeConfig) -> Self {
        Self {
            id: (proto.id != 0).then_some(proto.id),
            node_type: proto.r#type,
            config: proto.config,
        }
    }
}
