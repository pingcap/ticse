// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    cmp::Ordering,
    hash::{Hash, Hasher},
    ops::Index,
};

use codec::prelude::*;

use crate::codec::Result;

// TODO: Implement generic version
#[derive(Clone)]
pub struct VectorFloat32 {
    pub value: Vec<u8>,
}

impl PartialEq for VectorFloat32 {
    fn eq(&self, other: &Self) -> bool {
        if self.value.len() != other.value.len() {
            return false;
        }
        for i in 0..self.value.len() {
            if self.value[i] != other.value[i] {
                return false;
            }
        }
        true
    }
}
impl Eq for VectorFloat32 {}

impl Ord for VectorFloat32 {
    fn cmp(&self, other: &Self) -> Ordering {
        let la = self.as_ref().len();
        let lb = other.as_ref().len();
        let mut common_len = la;
        if lb < common_len {
            common_len = lb;
        }
        for i in 0..common_len {
            if self.as_ref().index(i) > other.as_ref().index(i) {
                return Ordering::Greater;
            } else if self.as_ref().index(i) < other.as_ref().index(i) {
                return Ordering::Less;
            }
        }
        match la.cmp(&lb) {
            Ordering::Less => Ordering::Less,
            Ordering::Greater => Ordering::Greater,
            _ => Ordering::Equal,
        }
    }
}

impl PartialOrd for VectorFloat32 {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Hash for VectorFloat32 {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.value.hash(state);
    }
}

impl VectorFloat32 {
    pub fn new(value: Vec<f32>) -> Result<Self> {
        // Check again that NaN and ±Inf is not contained
        for v in &value {
            if v.is_nan() {
                return Err(box_err!("NaN not allowed in vector"));
            }
            if v.is_infinite() {
                return Err(box_err!("infinite value not allowed in vector"));
            }
        }
        let value_u8: &[u8] = bytemuck::cast_slice(&value);
        Ok(Self {
            value: value_u8.to_vec(),
        })
    }

    pub fn as_ref(&self) -> VectorFloat32Ref<'_> {
        VectorFloat32Ref {
            value: self.value.as_slice(),
        }
    }

    pub fn check_number_scope(&self) -> Result<bool> {
        let vec_ref = self.as_ref();
        for i in 0..vec_ref.len() {
            if vec_ref[i].is_nan() {
                return Err(box_err!("NaN not allowed in vector"));
            }
            if vec_ref[i].is_infinite() {
                return Err(box_err!("infinite value not allowed in vector"));
            }
        }
        Ok(true)
    }
}

impl std::fmt::Display for VectorFloat32 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.as_ref())
    }
}

impl std::fmt::Debug for VectorFloat32 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.as_ref())
    }
}

pub trait VectorFloat32DatumPayloadChunkEncoder: BufferWriter {
    fn write_vector_float32_to_chunk_by_datum_payload(&mut self, src_payload: &[u8]) -> Result<()> {
        // VectorFloat32's chunk format is same as binary format.
        self.write_bytes(src_payload)?;
        Ok(())
    }
}

impl<T: BufferWriter> VectorFloat32DatumPayloadChunkEncoder for T {}

impl<T: BufferWriter> VectorFloat32Encoder for T {}

pub trait VectorFloat32Decoder: NumberDecoder {
    // `read_vector_float32_ref` decodes value encoded by `write_vector_float32`
    // before.
    fn read_vector_float32_ref(&mut self) -> Result<VectorFloat32Ref<'_>> {
        if !cfg!(target_endian = "little") {
            return Err(box_err!("VectorFloat32 only support Little Endian"));
        }

        if self.bytes().is_empty() {
            return VectorFloat32Ref::new(&[]);
        }
        let n = self.read_u32_le()? as usize;
        let data_size = n * 4;
        let data = self.read_bytes(data_size)?;
        let res = VectorFloat32Ref { value: data };
        if !res.check_number_scope()? {
            return Err(box_err!("Invalid numbers in vector"));
        }
        Ok(res)
    }

    // `read_vector_float32` decodes value encoded by `write_vector_float32` before.
    fn read_vector_float32(&mut self) -> Result<VectorFloat32> {
        let r = self.read_vector_float32_ref()?;
        Ok(r.to_owned())
    }
}

impl<T: BufferReader> VectorFloat32Decoder for T {}

/// Represents a reference of VectorFloat32 value aiming to reduce memory copy.
#[derive(Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct VectorFloat32Ref<'a> {
    // Referred value
    value: &'a [u8],
}

impl<'a> Index<usize> for VectorFloat32Ref<'a> {
    type Output = f32;

    fn index(&self, index: usize) -> &Self::Output {
        let byte_index = index * 4;
        if byte_index + 4 <= self.value.len() {
            let bytes = &self.value[byte_index..byte_index + 4];
            let float_ptr = bytes.as_ptr() as *const f32;
            unsafe { &*float_ptr }
        } else {
            panic!(
                "Index out of bounds: index = {}, length = {}",
                index,
                self.len()
            );
        }
    }
}

impl<'a> VectorFloat32Ref<'a> {
    pub fn new(value: &[f32]) -> Result<VectorFloat32Ref<'_>> {
        for i in 0..value.len() {
            if value[i].is_nan() {
                return Err(box_err!("NaN not allowed in vector"));
            }
            if value[i].is_infinite() {
                return Err(box_err!("infinite value not allowed in vector"));
            }
        }
        let vecref: &[u8] = bytemuck::cast_slice(value);
        Ok(VectorFloat32Ref { value: vecref })
    }

    pub fn check_number_scope(&self) -> Result<bool> {
        for i in 0..self.len() {
            if self[i].is_nan() {
                return Err(box_err!("NaN not allowed in vector"));
            }
            if self[i].is_infinite() {
                return Err(box_err!("infinite value not allowed in vector"));
            }
        }
        Ok(true)
    }

    pub fn encoded_len(&self) -> usize {
        self.value.len() + 4
    }

    pub fn to_owned(&self) -> VectorFloat32 {
        VectorFloat32 {
            value: self.value.to_owned(),
        }
    }

    pub fn len(&self) -> usize {
        self.value.len() / 4
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn check_dims(&self, b: VectorFloat32Ref<'a>) -> Result<()> {
        if self.len() != b.len() {
            return Err(box_err!(
                "vectors have different dimensions: {} and {}",
                self.len(),
                b.len()
            ));
        }
        Ok(())
    }

    pub fn l2_squared_distance(&self, b: VectorFloat32Ref<'a>) -> Result<f64> {
        self.check_dims(b)?;
        let mut distance: f32 = 0.0;

        for i in 0..self.len() {
            let diff = self[i] - b[i];
            distance += diff * diff;
        }

        Ok(distance as f64)
    }

    pub fn l2_distance(&self, b: VectorFloat32Ref<'a>) -> Result<f64> {
        Ok(self.l2_squared_distance(b)?.sqrt())
    }

    pub fn inner_product(&self, b: VectorFloat32Ref<'a>) -> Result<f64> {
        self.check_dims(b)?;
        let mut distance: f32 = 0.0;
        for i in 0..self.len() {
            distance += self[i] * b[i];
        }

        Ok(distance as f64)
    }

    pub fn cosine_distance(&self, b: VectorFloat32Ref<'a>) -> Result<f64> {
        self.check_dims(b)?;
        let mut distance: f32 = 0.0;
        let mut norma: f32 = 0.0;
        let mut normb: f32 = 0.0;
        for i in 0..self.len() {
            distance += self[i] * b[i];
            norma += self[i] * self[i];
            normb += b[i] * b[i];
        }

        let similarity = (distance as f64) / ((norma as f64) * (normb as f64)).sqrt();
        if similarity.is_nan() {
            // Divide by zero
            return Ok(std::f64::NAN);
        }
        let similarity = similarity.clamp(-1.0, 1.0);
        Ok(1.0 - similarity)
    }

    pub fn l1_distance(&self, b: VectorFloat32Ref<'a>) -> Result<f64> {
        self.check_dims(b)?;
        let mut distance: f32 = 0.0;
        for i in 0..self.len() {
            let diff = self[i] - b[i];
            distance += diff.abs();
        }

        Ok(distance as f64)
    }

    pub fn l2_norm(&self) -> f64 {
        // Note: We align the impl with pgvector: Only l2_norm use double
        // precision during calculation.
        let mut norm: f64 = 0.0;
        for i in 0..self.len() {
            let na = self.index(i);
            let nums = *na;
            norm += nums as f64 * nums as f64;
        }

        norm.sqrt()
    }
}

pub trait VectorFloat32Encoder: NumberEncoder {
    fn write_vector_float32(&mut self, data: VectorFloat32Ref<'_>) -> Result<()> {
        if !cfg!(target_endian = "little") {
            return Err(box_err!("VectorFloat32 only support Little Endian"));
        }

        self.write_u32_le(data.len() as u32)?;
        self.write_bytes(data.value)?;

        Ok(())
    }
}

impl std::fmt::Display for VectorFloat32Ref<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "[")?;
        let mut is_first = true;
        for i in 0..self.len() {
            if is_first {
                write!(f, "{}", self[i])?;
                is_first = false;
            } else {
                write!(f, ",{}", self[i])?;
            }
        }
        write!(f, "]")?;
        Ok(())
    }
}

impl std::fmt::Debug for VectorFloat32Ref<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self)
    }
}

impl ToString for VectorFloat32Ref<'_> {
    fn to_string(&self) -> String {
        format!("{}", self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_nan_inf() {
        let v = VectorFloat32::new(vec![1.0, std::f32::NAN]);
        v.unwrap_err();

        let v = VectorFloat32::new(vec![1.0, std::f32::INFINITY]);
        v.unwrap_err();

        let v = VectorFloat32::new(vec![1.0, std::f32::NEG_INFINITY]);
        v.unwrap_err();

        let v = VectorFloat32Ref::new(&[1.0, std::f32::NAN]);
        v.unwrap_err();

        let v = VectorFloat32Ref::new(&[1.0, std::f32::INFINITY]);
        v.unwrap_err();

        let v = VectorFloat32Ref::new(&[1.0, std::f32::NEG_INFINITY]);
        v.unwrap_err();
    }

    #[test]
    fn test_to_string() {
        let v = VectorFloat32::new(vec![1.0, 2.0]).unwrap();
        assert_eq!("[1,2]", v.to_string());

        let v = VectorFloat32::new(vec![1.1, 2.2]).unwrap();
        assert_eq!("[1.1,2.2]", v.to_string());

        let v = VectorFloat32::new(vec![]).unwrap();
        assert_eq!("[]", v.to_string());
    }

    #[test]
    fn test_compare() {
        let v1 = VectorFloat32::new(vec![1.0, 2.0]).unwrap();
        let v2 = VectorFloat32::new(vec![1.1, 2.2]).unwrap();
        assert!(v1 < v2);

        let v3 = VectorFloat32::new(vec![1.0, 2.0]).unwrap();
        assert!(v1 == v3);

        let v4 = VectorFloat32::new(vec![0.3, 0.4]).unwrap();
        assert!(v1 > v4);

        let v4 = VectorFloat32::new(vec![1.0]).unwrap();
        assert!(v1 > v4);

        let v5 = VectorFloat32::new(vec![1.0, 2.0, 0.5]).unwrap();
        assert!(v1 < v5);
    }

    #[test]
    fn test_encode() {
        let v = VectorFloat32::new(vec![1.1, 2.2]).unwrap();
        let mut encoded = Vec::new();

        encoded.write_vector_float32(v.as_ref()).unwrap();
        assert_eq!(
            encoded,
            vec![
                0x02, 0x00, 0x00, 0x00, // Length = 0x02
                0xcd, 0xcc, 0x8c, 0x3f, // Element 1 = 0x3f8ccccd
                0xcd, 0xcc, 0x0c, 0x40, // Element 2 = 0x400ccccd
            ]
        );
        assert_eq!(v.as_ref().encoded_len(), 12);
    }

    #[test]
    fn test_decode() {
        if cfg!(debug_assertions) {
            println!("debug_assertions is enabled");
        } else {
            println!("debug_assertions is disabled");
        }
        let buf: Vec<u8> = vec![
            0x02, 0x00, 0x00, 0x00, // Length = 0x02
            0xcd, 0xcc, 0x8c, 0x3f, // Element 1 = 0x3f8ccccd
            0xcd, 0xcc, 0x0c, 0x40, // Element 2 = 0x400ccccd
            0xff, // Remaining dummy data
        ];

        let mut buf_slice = &buf[..];

        let v = buf_slice.read_vector_float32_ref().unwrap();

        assert_eq!(v.len(), 2);
        assert_eq!(v.to_string(), "[1.1,2.2]");

        assert_eq!(buf_slice.len(), 1);
        assert_eq!(buf_slice, &[0xff]);

        buf_slice.read_vector_float32_ref().unwrap_err();
        assert_eq!(buf_slice.len(), 1);
        assert_eq!(buf_slice, &[0xff]);

        buf_slice = &[];
        let v = buf_slice.read_vector_float32_ref().unwrap();
        assert_eq!(v.len(), 0);
        assert_eq!(v.to_string(), "[]");
        let mut encode_buf = Vec::new();
        encode_buf.write_vector_float32(v).unwrap();
        assert_eq!(encode_buf, vec![0x00, 0x00, 0x00, 0x00]);
    }
}
