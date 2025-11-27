// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

#[cfg(test)]
mod benches {
    use std::{hint::black_box, io::Cursor};

    use test::Bencher;
    use tokio::runtime::Runtime;

    use crate::{
        ia::manager::tests::IaFileTester,
        table::fts::{
            dedicated_file::test::dummy_tantivy_dir, DedicatedFile, DedicatedFileBuilder,
            DedicatedFileBuilderOptions, EDedicatedFile, IntPk,
        },
    };

    const HANDLE_COUNT: usize = 10000;
    const TABLE_ID: i64 = 6;
    const INDEX_ID: i64 = 1;
    const RANK_STRIDE_LINEAR: u32 = 0;
    const RANK_STRIDE_RANKED: u32 = 20;
    const HANDLE_BLOCK_SIZE_BYTES: usize = 1;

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
                .block_on(DedicatedFile::from_buffer_with_cache(&buffer))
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
            use crate::table::fts::HBlockCache;

            // warm up the dedicated file to cache 5 handle block.
            for &idx in indices {
                let handle = self
                    .runtime
                    .block_on(self.dedicated_file.get_handle_by_idx(idx));
                black_box(handle.len());
            }
            if let HBlockCache::Quick(cache) = &self.dedicated_file.0.hblock_accessor_cache {
                assert!(
                    cache.len() == 5,
                    "not cache 5 handle block accessor, just cache: {}",
                    cache.len()
                );
            }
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

    fn get_indices() -> Vec<usize> {
        let indices: Vec<usize> = vec![
            0,
            HANDLE_COUNT / 4 - 1,
            HANDLE_COUNT / 2 - 1,
            (3 * HANDLE_COUNT) / 4 - 1,
            HANDLE_COUNT - 1,
        ];
        indices
    }

    #[bench]
    fn bench_get_handle_linear(b: &mut Bencher) {
        let mut ctx = BenchContext::new(RANK_STRIDE_LINEAR);
        let indices = get_indices();
        ctx.bench_get_handle(&indices, b);
    }

    #[bench]
    fn bench_get_handle_rank(b: &mut Bencher) {
        let mut ctx = BenchContext::new(RANK_STRIDE_RANKED);
        let indices = get_indices();
        ctx.bench_get_handle(&indices, b);
    }

    #[bench]
    fn bench_get_handle_directly(b: &mut Bencher) {
        let ctx = BenchContext::new(RANK_STRIDE_LINEAR);
        let handle_block = ctx
            .runtime
            .block_on(ctx.dedicated_file.access_hblock(0))
            .expect("load dedicated file handle block for bench");

        b.iter(|| {
            let handle = handle_block.get_handle_by_idx(0);
            black_box(handle.len());
        });
    }

    fn bench_locate_with_ctx(ctx: &mut BenchContext, indices: &[usize], bencher: &mut Bencher) {
        bencher.iter(|| {
            for &idx in indices {
                let loc = ctx
                    .dedicated_file
                    .locate_handle_position(idx)
                    .expect("locate handle position");
                black_box(loc);
            }
        });
    }

    #[bench]
    fn bench_locate_handle_position_linear(b: &mut Bencher) {
        let mut ctx = BenchContext::new(RANK_STRIDE_LINEAR);
        let indices = get_indices();
        bench_locate_with_ctx(&mut ctx, &indices, b);
    }

    #[bench]
    fn bench_locate_handle_position_rank(b: &mut Bencher) {
        let mut ctx = BenchContext::new(RANK_STRIDE_RANKED);
        let indices = get_indices();
        bench_locate_with_ctx(&mut ctx, &indices, b);
    }
}
