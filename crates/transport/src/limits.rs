//! Payload and resource limits enforced by the coordinator and node runtime.

use crate::{proto, resources_from_proto};
use clor_core::{NodeRegistration, Resources};

/// Hard limits checked on every registration, heartbeat, assignment and result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Maximum size of one gRPC message, in bytes.
    pub max_message_bytes: usize,
    /// Maximum serialized size of task payload data (inputs + operation, or one result).
    pub max_task_payload_bytes: usize,
    pub max_name_chars: usize,
    /// Maximum length of other text fields such as IDs, labels and metadata detail.
    pub max_text_chars: usize,
    pub max_labels: usize,
    pub max_cpu_cores: u32,
    pub max_gpu_count: u32,
    pub max_gpu_memory_mb: u64,
    pub max_memory_mb: u64,
    pub max_storage_mb: u64,
    pub max_network_mbps: u64,
    pub max_timeout_ms: u64,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_message_bytes: 1_048_576,
            max_task_payload_bytes: 262_144,
            max_name_chars: 64,
            max_text_chars: 256,
            max_labels: 32,
            max_cpu_cores: 256,
            max_gpu_count: 16,
            max_gpu_memory_mb: 1_048_576,
            max_memory_mb: 1_048_576,
            max_storage_mb: 104_857_600,
            max_network_mbps: 1_000_000,
            max_timeout_ms: 3_600_000,
        }
    }
}

impl Limits {
    pub fn check_resources(&self, resources: &Resources, context: &str) -> Result<(), String> {
        if resources.cpu_cores > self.max_cpu_cores {
            return Err(format!(
                "{context}: cpu_cores {} exceeds limit {}",
                resources.cpu_cores, self.max_cpu_cores
            ));
        }
        if resources.gpu_count > self.max_gpu_count {
            return Err(format!(
                "{context}: gpu_count {} exceeds limit {}",
                resources.gpu_count, self.max_gpu_count
            ));
        }
        if resources.gpu_memory_mb > self.max_gpu_memory_mb {
            return Err(format!(
                "{context}: gpu_memory_mb {} exceeds limit {}",
                resources.gpu_memory_mb, self.max_gpu_memory_mb
            ));
        }
        if resources.gpu_count == 0 && resources.gpu_memory_mb > 0 {
            return Err(format!("{context}: gpu_memory_mb requires gpu_count > 0"));
        }
        if resources.memory_mb > self.max_memory_mb {
            return Err(format!(
                "{context}: memory_mb {} exceeds limit {}",
                resources.memory_mb, self.max_memory_mb
            ));
        }
        if resources.storage_mb > self.max_storage_mb {
            return Err(format!(
                "{context}: storage_mb {} exceeds limit {}",
                resources.storage_mb, self.max_storage_mb
            ));
        }
        if resources.network_mbps > self.max_network_mbps {
            return Err(format!(
                "{context}: network_mbps {} exceeds limit {}",
                resources.network_mbps, self.max_network_mbps
            ));
        }
        Ok(())
    }

    pub fn validate_registration(&self, registration: &NodeRegistration) -> Result<(), String> {
        let name_len = registration.name.chars().count();
        if name_len == 0 || name_len > self.max_name_chars {
            return Err(format!(
                "node name must have 1..={} characters",
                self.max_name_chars
            ));
        }
        self.check_resources(&registration.capabilities.resources, "node capabilities")?;
        if registration.capabilities.cpu_model.chars().count() > self.max_text_chars {
            return Err(format!(
                "cpu_model exceeds {} characters",
                self.max_text_chars
            ));
        }
        if registration.capabilities.labels.len() > self.max_labels {
            return Err(format!("node has more than {} labels", self.max_labels));
        }
        for (key, value) in &registration.capabilities.labels {
            if key.chars().count() > self.max_text_chars
                || value.chars().count() > self.max_text_chars
            {
                return Err(format!(
                    "label '{key}' exceeds {} characters",
                    self.max_text_chars
                ));
            }
        }
        Ok(())
    }

    /// Reported availability must fit within the node's registered capabilities and limits.
    pub fn validate_available_resources(
        &self,
        total: &Resources,
        available: &Resources,
    ) -> Result<(), String> {
        self.check_resources(available, "reported availability")?;
        if !available.fits_within(total) {
            return Err(
                "reported available resources exceed the node's registered capabilities".to_owned(),
            );
        }
        Ok(())
    }

    pub fn validate_payload_size(&self, bytes: usize, context: &str) -> Result<(), String> {
        if bytes > self.max_task_payload_bytes {
            return Err(format!(
                "{context} payload is {bytes} bytes, limit is {} bytes",
                self.max_task_payload_bytes
            ));
        }
        Ok(())
    }

    pub fn check_assignment_message(
        &self,
        message: &proto::TaskAssignmentMessage,
    ) -> Result<(), String> {
        if message.task_id.chars().count() > self.max_text_chars
            || message.label.chars().count() > self.max_text_chars
            || message.workload_id.chars().count() > self.max_text_chars
        {
            return Err(format!(
                "task identifiers or label exceed {} characters",
                self.max_text_chars
            ));
        }
        if message.dependency_ids.len() > self.max_labels {
            return Err(format!(
                "task has more than {} dependencies",
                self.max_labels
            ));
        }
        let payload_bytes = message.operation_json.len()
            + message
                .input_values_json
                .iter()
                .map(String::len)
                .sum::<usize>();
        self.validate_payload_size(payload_bytes, "assignment")?;
        if message.timeout_ms == 0 || message.timeout_ms > self.max_timeout_ms {
            return Err(format!(
                "timeout_ms {} must be in 1..={}",
                message.timeout_ms, self.max_timeout_ms
            ));
        }
        if let Some(requirements) = &message.requirements {
            self.check_resources(&resources_from_proto(requirements), "task requirements")?;
        }
        Ok(())
    }

    pub fn check_result_message(&self, message: &proto::TaskResultMessage) -> Result<(), String> {
        if message.task_id.chars().count() > self.max_text_chars
            || message.node_id.chars().count() > self.max_text_chars
        {
            return Err(format!(
                "result identifiers exceed {} characters",
                self.max_text_chars
            ));
        }
        self.validate_payload_size(message.value_json.len(), "result")?;
        if let Some(metadata) = &message.metadata {
            if metadata.detail.chars().count() > self.max_text_chars {
                return Err(format!(
                    "result metadata detail exceeds {} characters",
                    self.max_text_chars
                ));
            }
        }
        Ok(())
    }
}
