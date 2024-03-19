// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{cmp::Ordering, ops::Index};

use bytemuck;
use codec::{number::NumberCodec, prelude::*};

use crate::codec::Result;

// TODO: Implement generic version
#[derive(Clone, Hash)]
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
        if la < lb {
            return Ordering::Less;
        } else if la > lb {
            return Ordering::Greater;
        }
        Ordering::Equal
    }
}

impl PartialOrd for VectorFloat32 {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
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
            value: &self.value[..],
        }
    }
    fn primitive_value(&self) -> std::slice::Chunks<u8> {
        self.value.chunks(4)
    }

    pub fn to_string2(&self) -> String {
        if self.value.len() == 0 {
            let mut str = String::new();
            str.push_str("[]");
            return str;
        }
        let chunks = self.primitive_value();
        let mut result = String::new();
        result.push_str("[");
        for chunk in chunks {
            if chunk.len() == 4 {
                let ptr = chunk.as_ptr() as *const f32;
                let nums: f32 = unsafe { ptr.read_unaligned() };
                result.push_str(&nums.to_string());
                result.push_str(",");
            }
        }
        result.pop();
        result.push_str("]");
        result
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
        // assert!((data.as_ptr() as *const f32).is_aligned() );
        // let data_in_f32 = unsafe { std::slice::from_raw_parts(data.as_ptr() as *const
        // f32, n) };
        VectorFloat32Ref::new(data)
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
        let bytes = &self.value[byte_index..byte_index + 4];
        let float_ptr = bytes.as_ptr() as *const f32;
        unsafe { &*float_ptr }
    }
}

impl<'a> VectorFloat32Ref<'a> {
    pub fn new(value: &[u8]) -> Result<VectorFloat32Ref<'_>> {
        let chunks = value.chunks(4);
        for chunk in chunks {
            if chunk.len() == 4 {
                let ptr = chunk.as_ptr() as *const f32;
                let nums: f32 = unsafe { ptr.read_unaligned() };
                if nums.is_nan() {
                    return Err(box_err!("NaN not allowed in vector"));
                }
                if nums.is_infinite() {
                    return Err(box_err!("infinite value not allowed in vector"));
                }
            } else {
                return Err(box_err!("the vector length is not correct"));
            }
        }
        Ok(VectorFloat32Ref { value })
    }

    pub fn to_string2(&self) -> String {
        if self.len() == 0 {
            let mut str = String::new();
            str.push_str("[]");
            return str;
        }
        let chunks = self.primitive_value();
        let mut result = String::new();
        result.push_str("[");
        for chunk in chunks {
            if chunk.len() == 4 {
                let ptr = chunk.as_ptr() as *const f32;
                let nums: f32 = unsafe { ptr.read_unaligned() };
                result.push_str(&nums.to_string());
                result.push_str(",");
            }
        }
        result.pop();
        result.push_str("]");
        result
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

    fn primitive_value(&self) -> std::slice::Chunks<u8> {
        self.value.chunks(4)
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
            let na = self.index(i);
            let nb = b.index(i);
            let diff = na - nb;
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
            let na = self.index(i);
            let nb = b.index(i);

            distance += na * nb;
        }

        Ok(distance as f64)
    }

    pub fn cosine_distance(&self, b: VectorFloat32Ref<'a>) -> Result<f64> {
        self.check_dims(b)?;
        let mut distance: f32 = 0.0;
        let mut norma: f32 = 0.0;
        let mut normb: f32 = 0.0;
        for i in 0..self.len() {
            let na = self.index(i);
            let nb = b.index(i);

            distance += na * nb;
            norma += na * na;
            normb += nb * nb;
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
            let na = self.index(i);
            let nb = b.index(i);

            let diff = na - nb;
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
        unsafe {
            let data_in_bytes =
                std::slice::from_raw_parts(data.value.as_ptr() as *const u8, data.len() * 4);
            self.write_bytes(data_in_bytes)?;
        }
        Ok(())
    }
}

impl std::fmt::Display for VectorFloat32Ref<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "[")?;
        let mut is_first = true;
        // va is a Chunks<u8> type
        let va = self.primitive_value();
        for chunk in va {
            let nums = NumberCodec::decode_f32_le(chunk);
            if is_first {
                write!(f, "{}", nums)?;
                is_first = false;
            } else {
                write!(f, ", {}", nums)?;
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
        println!("{}", 1);

        let v = VectorFloat32::new(vec![1.0, std::f32::INFINITY]);
        v.unwrap_err();
        println!("{}", 2);

        let v = VectorFloat32::new(vec![1.0, std::f32::NEG_INFINITY]);
        v.unwrap_err();
        println!("{}", 3);

        let refvec = vec![
            0xcd, 0xcc, 0x8c, 0x3f, // Element 1 = 0x3f8ccccd
            0xcd, 0xcc, 0x0c, 0x40, /* Element 2 = 0x400ccccd
                   * 1,2,3,4 */
        ];
        let v = VectorFloat32Ref::new(&refvec);
        v.unwrap();
        println!("{}", 4);

        let v = VectorFloat32Ref::new(&refvec);
        v.unwrap();
        println!("{}", 5);

        let v = VectorFloat32Ref::new(&refvec);
        v.unwrap();
        println!("{}", 6);
    }

    #[test]
    fn test_to_string() {
        let v = VectorFloat32::new(vec![1.0, 2.0]).unwrap();
        assert_eq!("[1,2]", v.to_string2());

        let v = VectorFloat32::new(vec![1.1, 2.2]).unwrap();
        assert_eq!("[1.1,2.2]", v.to_string2());

        let v = VectorFloat32::new(vec![]).unwrap();
        assert_eq!("[]", v.to_string2());
    }

    #[test]
    fn test_compare() {
        let v1 = VectorFloat32::new(vec![1.0, 2.0]).unwrap();
        let v2 = VectorFloat32::new(vec![1.1, 2.2]).unwrap();
        assert!(v1 < v2);

        let v3 = VectorFloat32::new(vec![1.0, 2.0]).unwrap();
        // assert!(v1>=v3);
        assert!(v1 == v3);
        // assert!(v1<=v3);

        let v4 = VectorFloat32::new(vec![0.3, 0.4]).unwrap();
        assert!(v1 > v4);

        let v4 = VectorFloat32::new(vec![1.0]).unwrap();
        assert!(v1 > v4);

        let v5 = VectorFloat32::new(vec![1.0, 2.0, 0.5]).unwrap();
        assert!(v1 < v5);
    }

    #[test]
    fn test_to_32() {
        let refvec = vec![
            0xcd, 0xcc, 0x8c, 0x3f, // Element 1 = 0x3f8ccccd
            0xcd, 0xcc, 0x0c, 0x40, /* Element 2 = 0x400ccccd
                   * 1,2,3,4 */
        ];
        let v = VectorFloat32Ref::new(&refvec).unwrap();
        let va = v.primitive_value();
        for chunk in va {
            let nums1 = NumberCodec::decode_f32_le(chunk);
            println!("{}", nums1);
        }
    }

    #[test]
    fn test_chunk_tof32() {
        let refvec = vec![
            0xcd, 0xcc, 0x8c, 0x3f, // Element 1 = 0x3f8ccccd
            0xcd, 0xcc, 0x0c, 0x40, /* Element 2 = 0x400ccccd
                   * 1,2,3,4 */
        ];
        let v = VectorFloat32Ref::new(&refvec).unwrap();

        let mut norm: f64 = 0.0;
        let va = v.primitive_value();
        for chunk in va {
            let nums = NumberCodec::decode_f32_le(chunk);
            norm += nums as f64 * nums as f64;
        }
        println!("{}", norm.sqrt());
    }

    #[test]
    fn test_encode() {
        let v = VectorFloat32::new(vec![1.1, 2.2]).unwrap();
        println!("{:?}", v.value);
        let mut encoded = Vec::new();

        // println!("pointer 1 is : {:?}",encoded.as_ptr_range());
        encoded.write_vector_float32(v.as_ref()).unwrap();
        // println!("pointer 2 is : {:?}",encoded.as_ptr_range());
        println!("{:?}", encoded);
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
        println!("the buf_slice is {}", buf_slice.len());
        println!("the buf_slice pointer is {:?}", buf_slice.as_ptr());
        let v = buf_slice.read_vector_float32_ref().unwrap();
        println!("the length is {}", v.len());
        println!("the vector is {:?}", v.primitive_value());
        assert_eq!(v.len(), 2);
        assert_eq!(v.to_string2(), "[1.1,2.2]");
        println!("to_string2 is correct ");
        // assert_eq!(v.to_string(), "[1.1,2.2]");
        // println!("the buf_slice is {}", buf_slice.len());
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
