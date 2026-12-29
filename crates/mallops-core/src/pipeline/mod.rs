//! Pipeline validation and programmatic construction (SPEC §5, §6; ARCHITECTURE §4).
//!
//! [`PipelineConfig::validate`] checks the DAG, resolved ports, block configs and the sections
//! `build` and `inference` in one pass and never runs a block.

mod builder;

use std::sync::Arc;

pub use builder::{InferenceNodeBuilder, NodeBuilder, PipelineBuilder};

use crate::config::{BlockConfig, PipelineConfig};
use crate::{Block, ResolvedPorts, ValidationError};

mod sections;
pub(crate) use sections::BLOCK as INFERENCE_BLOCK;
mod validate;

/// One validated DAG node.
#[derive(Clone)]
#[non_exhaustive]
pub struct ValidatedNode {
    /// Node id (key in `blocks:`), or `inference` for the automatic node.
    pub id: String,
    /// Block resolved from the registry.
    pub block: Arc<dyn Block>,
    /// Node configuration as written in the pipeline, with the connections of `build` in `in`.
    pub config: BlockConfig,
    /// Ports resolved for `config.with` (`Block::resolve_ports`); those of the automatic node
    /// come from the pipeline.
    pub ports: ResolvedPorts,
}

impl std::fmt::Debug for ValidatedNode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ValidatedNode")
            .field("id", &self.id)
            .field("block", &self.block.spec().id)
            .field("config", &self.config)
            .field("ports", &self.ports)
            .finish()
    }
}

/// A pipeline that passed validation, with nodes in topological order.
#[derive(Debug, Clone)]
pub struct ValidatedPipeline {
    config: PipelineConfig,
    nodes: Vec<ValidatedNode>,
    warnings: Vec<ValidationError>,
}

impl ValidatedPipeline {
    /// The validated configuration.
    #[must_use]
    pub fn config(&self) -> &PipelineConfig {
        &self.config
    }

    /// Nodes in topological order (ties broken by node id).
    #[must_use]
    pub fn nodes(&self) -> &[ValidatedNode] {
        &self.nodes
    }

    /// Problems that do not make the pipeline invalid, each with its path: a block that is not
    /// used, a variable of an inference-only block that is not set.
    #[must_use]
    pub fn warnings(&self) -> &[ValidationError] {
        &self.warnings
    }
}
