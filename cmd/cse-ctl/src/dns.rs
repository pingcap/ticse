// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use clap::Args;
use trust_dns_resolver::{TokioAsyncResolver, proto::rr::RecordType};
use url::Url;

const COP_WORKER_SRV_PORT_NAME: &str = "api";

#[derive(Args)]
pub struct ShowSrvArgs {
    /// Headless Service HTTPS URL, for example:
    /// https://db-xxxxx-coprocessor-tikv-worker-peer.tidbyyyyy:19000/coprocessor
    #[clap(long, default_value_t = String::new())]
    pub service_url: String,
}

pub fn execute_show_srv(args: ShowSrvArgs) {
    if args.service_url.is_empty() {
        panic!("--service-url is required");
    }
    let srv_query = derive_srv_query(&args.service_url).unwrap_or_else(|err| panic!("{err}"));
    println!("SRV query: {srv_query}");

    let runtime = tokio::runtime::Runtime::new().expect("failed to create tokio runtime");
    runtime.block_on(async move {
        let resolver = TokioAsyncResolver::tokio_from_system_conf()
            .expect("failed to create system DNS resolver");
        let lookup = resolver
            .lookup(srv_query.as_str(), RecordType::SRV)
            .await
            .unwrap_or_else(|err| panic!("SRV lookup failed for {srv_query}: {err}"));

        let mut found = false;
        for record in lookup {
            let Some(srv) = record.as_srv() else {
                continue;
            };
            found = true;
            println!(
                "target={} port={} priority={} weight={}",
                srv.target().to_utf8().trim_end_matches('.'),
                srv.port(),
                srv.priority(),
                srv.weight()
            );
        }

        if !found {
            println!("no SRV records returned");
        }
    });
}

fn derive_srv_query(service_url: &str) -> Result<String, String> {
    let parsed = Url::parse(service_url)
        .map_err(|err| format!("invalid service URL {service_url}: {err}"))?;
    let host = parsed
        .host_str()
        .ok_or_else(|| format!("missing host in service URL {service_url}"))?;
    let (service_name, suffix) = host
        .split_once('.')
        .ok_or_else(|| format!("service host must include a DNS suffix: {host}"))?;
    if !service_name.ends_with("-peer") {
        return Err(format!(
            "service URL must point to a headless service ending with '-peer': {host}"
        ));
    }
    Ok(format!(
        "_{}._tcp.{}.{}",
        COP_WORKER_SRV_PORT_NAME, service_name, suffix
    ))
}

#[cfg(test)]
mod tests {
    use super::derive_srv_query;

    #[test]
    fn test_derive_srv_query_from_headless_service_url() {
        let srv_query = derive_srv_query(
            "https://db-xxxxx-coprocessor-tikv-worker-peer.tidbyyyyy:19000/coprocessor",
        )
        .unwrap();
        assert_eq!(
            srv_query,
            "_api._tcp.db-xxxxx-coprocessor-tikv-worker-peer.tidbyyyyy"
        );
    }

    #[test]
    fn test_derive_srv_query_rejects_regular_service_url() {
        let err = derive_srv_query(
            "https://db-xxxxx-coprocessor-tikv-worker.tidbyyyyy:19000/coprocessor",
        )
        .unwrap_err();
        assert!(err.contains("headless service"));
    }
}
