use codec::{number::NumberCodec, prelude::*};
use crate::codec::{Error, Result};

// TODO: Implement generic version
#[derive(Clone, Debug, PartialEq)]
pub struct VectorFloat32 {
    pub value: Vec<u8>,
}

impl VectorFloat32 {
    pub fn new(value: Vec<u8>) -> Self {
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
        write!(f, "[<unimplemented>]")?;
        Ok(())
    }
}

impl crate::codec::data_type::AsMySqlBool for VectorFloat32 {
    #[inline]
    fn as_mysql_bool(&self, _context: &mut crate::expr::EvalContext) -> crate::codec::Result<bool> {
        unimplemented!()
    }
}

pub trait VectorFloat32Encoder: NumberEncoder {
    fn write_vector_float32(&mut self, data: VectorFloat32Ref<'_>) -> Result<()> {
        self.write_bytes(data.value).map_err(Error::from)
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
    // `read_vector_float32` decodes value encoded by `write_vector_float32` before.
    fn read_vector_float32(&mut self) -> Result<VectorFloat32> {
        if self.bytes().len() < 4 {
            return Err(box_err!("Cant read VectorFloat32 from {} bytes", self.bytes().len()));
        }
        let n = NumberCodec::decode_u32_le(self.bytes()) as usize;
        let total_data_len = n * 4 + 4;
        let data = self.read_bytes(total_data_len)?;
        Ok(VectorFloat32::new(Vec::from(data)))
    }
}

impl<T: BufferReader> VectorFloat32Decoder for T {}

/// Represents a reference of VectorFloat32 value aiming to reduce memory copy.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct VectorFloat32Ref<'a> {
    // Referred value
    value: &'a [u8],
}

impl<'a> VectorFloat32Ref<'a> {
    pub fn new(value: &[u8]) -> VectorFloat32Ref<'_> {
        VectorFloat32Ref { value }
    }

    pub fn encoded_len(&self) -> usize {
        self.value.len()
    }

    pub fn to_owned(&self) -> VectorFloat32 {
        VectorFloat32 {
            value: self.value.to_owned(),
        }
    }
}
