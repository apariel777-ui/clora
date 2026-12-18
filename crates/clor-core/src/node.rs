use crate::resources::Resources;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HardwareCapabilities {
    pub resources: Resources,
    pub cpu_model: String,
    pub labels: BTreeMap<String, String>,
}

impl HardwareCapabilities {
    pub fn new(resources: Resources, cpu_model: impl Into<String>) -> Self {
        Self {
            resources,
            cpu_model: cpu_model.into(),
            labels: BTreeMap::new(),
        }
    }

    pub fn with_label(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.labels.insert(key.into(), value.into());
        self
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum NodeHealth {
    Healthy,
    Degraded,
    Unhealthy,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum NodeAvailability {
    Available,
    Unavailable,
}

/// What a node reports when it registers with CLOR.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeRegistration {
    pub name: String,
    pub capabilities: HardwareCapabilities,
}

impl NodeRegistration {
    pub fn new(name: impl Into<String>, capabilities: HardwareCapabilities) -> Self {
        Self {
            name: name.into(),
            capabilities,
        }
    }
}
