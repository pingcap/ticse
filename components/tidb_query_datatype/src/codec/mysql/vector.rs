use codec::prelude::*;
use crate::codec::Result;
use ordered_float::OrderedFloat;

// TODO: Implement generic version
#[derive(Clone, Eq, PartialEq, Ord, PartialOrd)]
pub struct VectorFloat32 {
    pub value: Vec<OrderedFloat<f32>>,
}

impl VectorFloat32 {
    pub fn new(value: Vec<OrderedFloat<f32>>) -> Self {
        Self { value }
    }

    pub fn as_ref(&self) -> VectorFloat32Ref<'_> {
        VectorFloat32Ref{
            value: self.value.as_slice(),
        }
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

impl crate::codec::data_type::AsMySqlBool for VectorFloat32 {
    #[inline]
    fn as_mysql_bool(&self, _context: &mut crate::expr::EvalContext) -> crate::codec::Result<bool> {
        unimplemented!()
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
    // `read_vector_float32_ref` decodes value encoded by `write_vector_float32` before.
    fn read_vector_float32_ref(&mut self) -> Result<VectorFloat32Ref<'_>> {
        if self.bytes().is_empty() {
            return Ok(VectorFloat32Ref::new(&[]));
        }
        let n = self.read_u32_le()? as usize;
        let data_size = n * 4;
        let data = self.read_bytes(data_size)?;
        let data_in_f32 = unsafe {
            // TODO: Support big endian
            std::slice::from_raw_parts(data.as_ptr() as *const OrderedFloat<f32>, n)
        };
        Ok(VectorFloat32Ref::new(data_in_f32))
    }

    // `read_vector_float32` decodes value encoded by `write_vector_float32` before.
    fn read_vector_float32(&mut self) -> Result<VectorFloat32> {
        let r = self.read_vector_float32_ref()?;
        Ok(r.to_owned())
    }
}

impl<T: BufferReader> VectorFloat32Decoder for T {}

/// Represents a reference of VectorFloat32 value aiming to reduce memory copy.
#[derive(Clone, Copy, Eq, PartialEq, Ord, PartialOrd)]
pub struct VectorFloat32Ref<'a> {
    // Referred value
    value: &'a [OrderedFloat<f32>],
}

impl<'a> VectorFloat32Ref<'a> {
    pub fn new(value: &[OrderedFloat<f32>]) -> VectorFloat32Ref<'_> {
        VectorFloat32Ref { value }
    }

    pub fn encoded_len(&self) -> usize {
        self.value.len() * 4 + 4
    }

    pub fn to_owned(&self) -> VectorFloat32 {
        VectorFloat32 {
            value: self.value.to_owned(),
        }
    }

    pub fn len(&self) -> usize {
        self.value.len()
    }

    fn check_dims(&self, b: VectorFloat32Ref<'a>) -> Result<()> {
        if self.len() != b.len() {
            return Err(box_err!("vectors have different dimensions: {} and {}", self.len(), b.len()));
        }
        Ok(())
    }

    pub fn l2_squared_distance(&self, b: VectorFloat32Ref<'a>) -> Result<f64> {
        self.check_dims(b)?;
        let mut distance : f32 = 0.0;
        let va = self.value;
        let vb = b.value;
        for i in 0..self.len() {
            // Hope this can be vectorized.
            let diff = va[i].0 - vb[i].0;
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
        let va = self.value;
        let vb = b.value;
        for i in 0..self.len() {
            // Hope this can be vectorized.
            distance += va[i].0 * vb[i].0;
        }
        Ok(distance as f64)
    }

    pub fn cosine_distance(&self, b: VectorFloat32Ref<'a>) -> Result<f64> {
        self.check_dims(b)?;
        let mut distance: f32 = 0.0;
        let mut norma: f32 = 0.0;
        let mut normb: f32 = 0.0;
        let va = self.value;
        let vb = b.value;
        for i in 0..self.len() {
            // Hope this can be vectorized.
            distance += va[i].0 * vb[i].0;
            norma += va[i].0 * va[i].0;
            normb += vb[i].0 * vb[i].0;
        }
        let similarity = (distance as f64) / ((norma as f64).sqrt() * (normb as f64).sqrt());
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
        let va = self.value;
        let vb = b.value;
        for i in 0..self.len() {
            // Hope this can be vectorized.
            let diff = va[i].0 - vb[i].0;
            distance += diff.abs();
        }
        Ok(distance as f64)
    }

    pub fn l2_norm(&self) -> f64 {
        let mut norm: f32 = 0.0;
        let va = self.value;
        for i in 0..self.len() {
            // Hope this can be vectorized.
            norm += va[i].0 * va[i].0;
        }
        (norm as f64).sqrt()
    }
}

pub trait VectorFloat32Encoder: NumberEncoder {
    fn write_vector_float32(&mut self, data: VectorFloat32Ref<'_>) -> Result<()> {
        self.write_u32_le(data.value.len() as u32)?;
        unsafe {
            // TODO: Support big endian
            let data_in_bytes = std::slice::from_raw_parts(data.value.as_ptr() as *const u8, data.value.len() * 4);
            self.write_bytes(data_in_bytes)?;
        }
        Ok(())
    }
}

impl std::fmt::Display for VectorFloat32Ref<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "[")?;
        for (i, v) in self.value.iter().enumerate() {
            if i > 0 {
                write!(f, ",")?;
            }
            write!(f, "{}", v)?;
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
