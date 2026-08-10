# Packed export Arrow column codec

This document only describes how the new codec types call each other.

## Types and calls

```rust
trait TiDbSource {
    type Values;
    type Item<'a>
    where
        Self: 'a;

    fn project(values: &VectorValue) -> Result<&Self::Values>;
    fn value_at(values: &Self::Values, row: usize) -> Option<Self::Item<'_>>;
}

trait ArrowKernel<S: TiDbSource>: Send + Sync + 'static {
    type Builder: ArrayBuilder;

    fn data_type(&self) -> DataType;
    fn new_builder(&self, capacity: usize) -> Self::Builder;
    fn append_value(&self, builder: &mut Self::Builder, value: S::Item<'_>) -> Result<()>;
    fn append_null(&self, builder: &mut Self::Builder);
    fn memory_bytes(&self, builder: &Self::Builder) -> usize;
}

struct ColumnCodec<S, K>
where
    S: TiDbSource,
    K: ArrowKernel<S>,
{
    field: FieldRef,
    kernel: Arc<K>,
    builder: K::Builder,
    _source: PhantomData<S>,
}

trait DynColumnCodec: Send {
    fn append(&mut self, rows: &[usize], values: &VectorValue) -> Result<()>;
    fn finish(&mut self) -> ArrayRef;
    fn memory_bytes(&self) -> usize;
}

impl<S, K> ColumnCodec<S, K>
where
    S: TiDbSource,
    K: ArrowKernel<S>,
{
    fn new(field: FieldRef, kernel: Arc<K>, capacity: usize) -> Self {
        let builder = kernel.new_builder(capacity);
        Self { field, kernel, builder, _source: PhantomData }
    }
}

impl<S, K> DynColumnCodec for ColumnCodec<S, K>
where
    S: TiDbSource + Send,
    K: ArrowKernel<S>,
    K::Builder: Send,
{
    fn append(&mut self, rows: &[usize], values: &VectorValue) -> Result<()> {
        let values = S::project(values)?;
        for &row in rows {
            match S::value_at(values, row) {
                Some(value) => self.kernel.append_value(&mut self.builder, value)?,
                None if self.field.is_nullable() => self.kernel.append_null(&mut self.builder),
                None => return Err(required_field_null(self.field.name())),
            }
        }
        Ok(())
    }

    fn finish(&mut self) -> ArrayRef {
        self.builder.finish()
    }

    fn memory_bytes(&self) -> usize {
        self.kernel.memory_bytes(&self.builder)
    }
}
```

The factory fixes `S` and `K` before erasing the complete codec:

```rust
type NewCodec = Arc<dyn Fn(usize) -> Box<dyn DynColumnCodec> + Send + Sync>;

fn codec_factory<S, K>(name: &str, nullable: bool, kernel: K) -> (FieldRef, NewCodec)
where
    S: TiDbSource + Send,
    K: ArrowKernel<S>,
    K::Builder: Send,
{
    let kernel = Arc::new(kernel);
    let field = Arc::new(Field::new(name, kernel.data_type(), nullable));
    let codec_field = field.clone();
    let new_codec = Arc::new(move |capacity| {
        Box::new(ColumnCodec::<S, K>::new(codec_field.clone(), kernel.clone(), capacity))
            as Box<dyn DynColumnCodec>
    });
    (field, new_codec)
}
```

The caller drives one column through these three calls:

```rust
let mut codec = new_codec(capacity);       // closure -> ColumnCodec::new -> K::new_builder
codec.append(rows, values)?;               // S::project -> S::value_at -> K::append_value/append_null
let array: ArrayRef = codec.finish();       // K::Builder::finish
```

## Three columns

| Column | Factory result | `append` calls | `finish` calls |
| --- | --- | --- | --- |
| `u BIGINT UNSIGNED NOT NULL` | `codec_factory::<IntSource, _>("u", false, PrimitiveKernel::u64())` creates `ColumnCodec<IntSource, PrimitiveKernel<UInt64Type>>` and `UInt64Builder` | `VectorValue::Int` -> `IntSource::project` -> `PrimitiveKernel::append_value` -> `UInt64Builder::append_value` | `UInt64Builder::finish` -> `UInt64Array` |
| `name VARCHAR(64) CHARACTER SET gbk NULL` | `codec_factory::<BytesSource, _>("name", true, Utf8Kernel::gbk())` creates `ColumnCodec<BytesSource, Utf8Kernel>` and `StringBuilder` | `VectorValue::Bytes` -> `BytesSource::project` -> `Utf8Kernel::append_value` -> GBK decoding -> `StringBuilder::append_value`; null calls `Utf8Kernel::append_null` | `StringBuilder::finish` -> `StringArray` |
| `embedding VECTOR FLOAT32(3) NULL` | `codec_factory::<VectorFloat32Source, _>("embedding", true, FixedVectorKernel::new(3))` creates `ColumnCodec<VectorFloat32Source, FixedVectorKernel>` and `FixedSizeListBuilder<Float32Builder>` | `VectorValue::VectorFloat32` -> `VectorFloat32Source::project` -> `FixedVectorKernel::append_value` -> dimension check -> child `Float32Builder` append -> list append; null calls `FixedVectorKernel::append_null` | `FixedSizeListBuilder::finish` -> `FixedSizeListArray` |

`K::Builder` is fixed by `ArrowKernel<S>`, so the data path has no builder
downcast or Arrow `DataType` match. `S::project` remains one required check per
column and batch because `BatchExecutor` returns `VectorValue`.
