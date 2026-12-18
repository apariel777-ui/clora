use serde::{Deserialize, Serialize};
use std::fmt;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TensorError {
    InvalidShape(String),
    DataLengthMismatch { expected: usize, actual: usize },
    EmptyInput,
    InvalidAxis { axis: usize, rank: usize },
    ShapeMismatch(String),
}

impl fmt::Display for TensorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TensorError::InvalidShape(msg) => write!(f, "invalid tensor shape: {msg}"),
            TensorError::DataLengthMismatch { expected, actual } => {
                write!(
                    f,
                    "tensor data length {actual} does not match shape size {expected}"
                )
            }
            TensorError::EmptyInput => write!(f, "at least one tensor is required"),
            TensorError::InvalidAxis { axis, rank } => {
                write!(f, "axis {axis} is invalid for a tensor of rank {rank}")
            }
            TensorError::ShapeMismatch(msg) => write!(f, "tensor shape mismatch: {msg}"),
        }
    }
}

impl std::error::Error for TensorError {}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Tensor {
    pub shape: Vec<usize>,
    pub data: Vec<f32>,
}

impl Tensor {
    pub fn new(shape: Vec<usize>, data: Vec<f32>) -> Result<Self, TensorError> {
        if shape.contains(&0) {
            return Err(TensorError::InvalidShape(
                "dimensions must be greater than zero".to_owned(),
            ));
        }
        let expected = shape
            .iter()
            .try_fold(1usize, |acc, dim| acc.checked_mul(*dim))
            .ok_or_else(|| TensorError::InvalidShape("shape size overflows".to_owned()))?;
        if expected != data.len() {
            return Err(TensorError::DataLengthMismatch {
                expected,
                actual: data.len(),
            });
        }
        Ok(Self { shape, data })
    }

    pub fn scalar(value: f32) -> Self {
        Self {
            shape: vec![],
            data: vec![value],
        }
    }

    pub fn rank(&self) -> usize {
        self.shape.len()
    }

    /// Concatenate tensors along `axis`, preserving row-major element order.
    pub fn concat(tensors: &[Tensor], axis: usize) -> Result<Tensor, TensorError> {
        let first = tensors.first().ok_or(TensorError::EmptyInput)?;
        let rank = first.rank();
        if axis >= rank {
            return Err(TensorError::InvalidAxis { axis, rank });
        }
        for tensor in tensors {
            if tensor.rank() != rank {
                return Err(TensorError::ShapeMismatch(
                    "all tensors must have the same rank".to_owned(),
                ));
            }
            for dim in 0..rank {
                if dim != axis && tensor.shape[dim] != first.shape[dim] {
                    return Err(TensorError::ShapeMismatch(format!(
                        "dimension {dim} is {} but expected {}",
                        tensor.shape[dim], first.shape[dim]
                    )));
                }
            }
        }

        let mut out_shape = first.shape.clone();
        out_shape[axis] = tensors
            .iter()
            .try_fold(0usize, |acc, t| acc.checked_add(t.shape[axis]))
            .ok_or_else(|| TensorError::InvalidShape("axis size overflows".to_owned()))?;

        let outer: usize = first.shape[..axis].iter().product();
        let inner: usize = first.shape[axis + 1..].iter().product();
        let total: usize = out_shape.iter().product();
        let mut data = Vec::with_capacity(total);
        for outer_index in 0..outer {
            for tensor in tensors {
                let chunk = tensor.shape[axis] * inner;
                let start = outer_index * chunk;
                data.extend_from_slice(&tensor.data[start..start + chunk]);
            }
        }
        Tensor::new(out_shape, data)
    }

    /// Element-wise sum of tensors with the same shape.
    pub fn sum(tensors: &[Tensor]) -> Result<Tensor, TensorError> {
        let first = tensors.first().ok_or(TensorError::EmptyInput)?;
        for tensor in tensors {
            if tensor.shape != first.shape {
                return Err(TensorError::ShapeMismatch(
                    "all tensors must have the same shape".to_owned(),
                ));
            }
        }
        let mut data = vec![0.0f32; first.data.len()];
        for tensor in tensors {
            for (slot, value) in data.iter_mut().zip(&tensor.data) {
                *slot += *value;
            }
        }
        Tensor::new(first.shape.clone(), data)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum DataValue {
    Bytes(Vec<u8>),
    Tensor(Tensor),
}

impl DataValue {
    pub fn bytes(data: impl Into<Vec<u8>>) -> Self {
        Self::Bytes(data.into())
    }

    pub fn tensor(shape: Vec<usize>, data: Vec<f32>) -> Result<Self, TensorError> {
        Ok(Self::Tensor(Tensor::new(shape, data)?))
    }

    pub fn kind(&self) -> &'static str {
        match self {
            DataValue::Bytes(_) => "bytes",
            DataValue::Tensor(_) => "tensor",
        }
    }
}
