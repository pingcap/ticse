// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

#[cfg(test)]
mod benches {
    use std::{hint::black_box, io::Cursor};

    use rand::{rngs::StdRng, seq::SliceRandom, SeedableRng};
    use test::Bencher;
    use tokio::runtime::Runtime;

    use crate::{
        ia::manager::tests::IaFileTester,
        table::fts::{
            dedicated_file::test::dummy_tantivy_dir, DedicatedFile, DedicatedFileBuilder,
            DedicatedFileBuilderOptions, EDedicatedFile, IntPk,
        },
    };

    const HANDLE_COUNT: usize = 1000;
    const TABLE_ID: i64 = 6;
    const INDEX_ID: i64 = 1;
    const RANK_STRIDE_LINEAR: u32 = 0;
    const RANK_STRIDE_RANKED: u32 = 20;
    const HANDLE_BLOCK_SIZE_BYTES: usize = 1024;
    const SHUFFLE_SEED: u64 = 0xDED1_C8ED;

    struct BenchContext {
        runtime: Runtime,
        dedicated_file: DedicatedFile<(), IntPk>,
        tester: Option<IaFileTester>,
    }

    impl Drop for BenchContext {
        fn drop(&mut self) {
            if let Some(tester) = self.tester.take() {
                let _guard = self.runtime.enter();
                drop(tester);
            }
        }
    }

    impl BenchContext {
        fn new(rank_stride: u32) -> Self {
            let mut buffer = Vec::new();
            let mut options = DedicatedFileBuilderOptions::default();
            options.rank_stride = rank_stride;
            options.handle_block_size = HANDLE_BLOCK_SIZE_BYTES;

            let mut builder: DedicatedFileBuilder<_, IntPk> = DedicatedFileBuilder::new(
                Cursor::new(&mut buffer),
                options,
                TABLE_ID,
                INDEX_ID,
                b"bench_rank",
            )
            .expect("create dedicated file builder for benches");

            for i in 0..HANDLE_COUNT as i64 {
                let version = (HANDLE_COUNT as u64) - i as u64;
                builder
                    .add_pk(i, version, false)
                    .expect("add handle to dedicated file builder");
            }

            let tantivy_dir = dummy_tantivy_dir();
            builder
                .finish(&tantivy_dir)
                .expect("finish dedicated file builder");

            let runtime = Runtime::new().expect("create tokio runtime for benches");
            let (tester, dedicated_file) = runtime
                .block_on(DedicatedFile::from_buffer(&buffer))
                .expect("load dedicated file from buffer");
            let dedicated_file = match dedicated_file {
                EDedicatedFile::Int(file) => file,
                EDedicatedFile::Common(_) => panic!("expected int handle dedicated file"),
            };

            Self {
                runtime,
                dedicated_file,
                tester: Some(tester),
            }
        }

        fn bench_get_handle(&mut self, indices: &[usize], bencher: &mut Bencher) {
            bencher.iter(|| {
                for &idx in indices {
                    let handle = self
                        .runtime
                        .block_on(self.dedicated_file.get_handle_by_idx(idx));
                    black_box(handle.len());
                }
            });
        }
    }

    fn shuffled_indices() -> Vec<usize> {
        let mut indices: Vec<usize> = (0..HANDLE_COUNT).collect();
        let mut rng = StdRng::seed_from_u64(SHUFFLE_SEED);
        indices.shuffle(&mut rng);
        indices
    }

    #[bench]
    fn bench_get_handle_linear(b: &mut Bencher) {
        let mut ctx = BenchContext::new(RANK_STRIDE_LINEAR);
        let indices = shuffled_indices();
        ctx.bench_get_handle(&indices, b);
    }

    #[bench]
    fn bench_get_handle_rank(b: &mut Bencher) {
        let mut ctx = BenchContext::new(RANK_STRIDE_RANKED);
        let indices = shuffled_indices();
        ctx.bench_get_handle(&indices, b);
    }
}
