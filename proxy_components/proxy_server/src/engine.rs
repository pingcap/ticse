use engine_rocks::RocksEngine;
use engine_store_ffi::TiFlashEngine;
use engine_traits::{CfOptionsExt, DbOptions, DbOptionsExt, TabletAccessor, CF_DEFAULT};
use tikv::config::ConfigurableDb;

#[derive(Clone, Debug)]
pub struct ProxyRocksEngine {
    pub inner: TiFlashEngine,
}

impl ProxyRocksEngine {
    pub(crate) fn new(engine: TiFlashEngine) -> ProxyRocksEngine {
        ProxyRocksEngine { inner: engine }
    }
}

pub type ConfigRes = std::result::Result<(), Box<dyn std::error::Error>>;

impl ConfigurableDb for ProxyRocksEngine {
    fn set_db_config(&self, opts: &[(&str, &str)]) -> ConfigRes {
        self.inner.set_db_options(opts).map_err(Box::from)
    }

    fn set_cf_config(&self, cf: &str, opts: &[(&str, &str)]) -> ConfigRes {
        self.inner.set_options_cf(cf, opts).map_err(Box::from)
    }

    fn set_rate_bytes_per_sec(&self, rate_bytes_per_sec: i64) -> ConfigRes {
        let mut opt = self.inner.get_db_options();
        opt.set_rate_bytes_per_sec(rate_bytes_per_sec)
            .map_err(Box::from)
    }

    fn set_rate_limiter_auto_tuned(&self, auto_tuned: bool) -> ConfigRes {
        let mut opt = self.inner.get_db_options();
        opt.set_rate_limiter_auto_tuned(auto_tuned)
            .map_err(Box::new)?;
        // double check the new state
        let new_auto_tuned = opt.get_rate_limiter_auto_tuned();
        if new_auto_tuned == Some(auto_tuned) {
            Ok(())
        } else {
            Err(engine_traits::Status::with_error(
                engine_traits::Code::IoError,
                "fail to set rate_limiter_auto_tuned",
            )
            .into())
        }
    }

    fn set_shared_block_cache_capacity(&self, capacity: usize) -> ConfigRes {
        let opt = self.inner.get_options_cf(CF_DEFAULT).unwrap(); // FIXME unwrap
        opt.set_block_cache_capacity(capacity as u64)
            .map_err(Box::from)
    }
}

impl TabletAccessor<RocksEngine> for ProxyRocksEngine {
    /// Loop visit all opened tablets by the specified function.
    fn for_each_opened_tablet(&self, f: &mut (dyn FnMut(u64, u64, &RocksEngine))) {
        f(0, 0, &self.inner.rocks)
    }

    /// return true if it's single engine;
    /// return false if it's a multi-tablet factory;
    fn is_single_engine(&self) -> bool {
        true
    }
}
