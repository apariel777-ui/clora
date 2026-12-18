use serde::{Deserialize, Serialize};

/// Resource vector used for node capacity, task requirements and allocations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Resources {
    pub cpu_cores: u32,
    pub gpu_count: u32,
    pub gpu_memory_mb: u64,
    pub memory_mb: u64,
    pub storage_mb: u64,
    pub network_mbps: u64,
}

impl Resources {
    pub const fn new(
        cpu_cores: u32,
        gpu_count: u32,
        gpu_memory_mb: u64,
        memory_mb: u64,
        storage_mb: u64,
        network_mbps: u64,
    ) -> Self {
        Self {
            cpu_cores,
            gpu_count,
            gpu_memory_mb,
            memory_mb,
            storage_mb,
            network_mbps,
        }
    }

    pub fn cpu(cores: u32) -> Self {
        Self {
            cpu_cores: cores,
            ..Self::default()
        }
    }

    pub fn with_gpu(mut self, count: u32, memory_mb: u64) -> Self {
        self.gpu_count = count;
        self.gpu_memory_mb = memory_mb;
        self
    }

    pub fn with_memory_mb(mut self, memory_mb: u64) -> Self {
        self.memory_mb = memory_mb;
        self
    }

    pub fn with_storage_mb(mut self, storage_mb: u64) -> Self {
        self.storage_mb = storage_mb;
        self
    }

    pub fn with_network_mbps(mut self, network_mbps: u64) -> Self {
        self.network_mbps = network_mbps;
        self
    }

    pub fn is_zero(&self) -> bool {
        *self == Self::default()
    }

    /// True when every component of `self` is available in `available`.
    pub fn fits_within(&self, available: &Self) -> bool {
        self.cpu_cores <= available.cpu_cores
            && self.gpu_count <= available.gpu_count
            && self.gpu_memory_mb <= available.gpu_memory_mb
            && self.memory_mb <= available.memory_mb
            && self.storage_mb <= available.storage_mb
            && self.network_mbps <= available.network_mbps
    }

    pub fn checked_add(&self, other: &Self) -> Option<Self> {
        Some(Self {
            cpu_cores: self.cpu_cores.checked_add(other.cpu_cores)?,
            gpu_count: self.gpu_count.checked_add(other.gpu_count)?,
            gpu_memory_mb: self.gpu_memory_mb.checked_add(other.gpu_memory_mb)?,
            memory_mb: self.memory_mb.checked_add(other.memory_mb)?,
            storage_mb: self.storage_mb.checked_add(other.storage_mb)?,
            network_mbps: self.network_mbps.checked_add(other.network_mbps)?,
        })
    }

    /// Subtract `other`. Returns `None` if any component would go below zero.
    pub fn checked_sub(&self, other: &Self) -> Option<Self> {
        Some(Self {
            cpu_cores: self.cpu_cores.checked_sub(other.cpu_cores)?,
            gpu_count: self.gpu_count.checked_sub(other.gpu_count)?,
            gpu_memory_mb: self.gpu_memory_mb.checked_sub(other.gpu_memory_mb)?,
            memory_mb: self.memory_mb.checked_sub(other.memory_mb)?,
            storage_mb: self.storage_mb.checked_sub(other.storage_mb)?,
            network_mbps: self.network_mbps.checked_sub(other.network_mbps)?,
        })
    }
}
