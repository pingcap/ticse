# U0 Web3 Infrastructure Design Plan

- [x] Load functional/NFR design and the retained four-host benchmark topology.
- [x] Use the existing private `i4i-test-1..4` layout, matched TiProxy entry,
  three replicas, NVMe data/evidence separation, and authenticated collectors.
- [x] Generate infrastructure mapping for source build, dataset restore,
  baseline/candidate clusters, metrics/profiles, and evidence retention.
- [x] Generate deployment architecture, network boundaries, run-directory
  lifecycle, and recovery procedures.
- [x] Validate security, least privilege, topology parity, and no credential
  persistence.
- [x] Mark Infrastructure Design complete and advance to Code Planning.

The infrastructure contract uses AWS EC2/S3 because those resources and the
dataset are explicitly selected. Production IaC remains a U13/U14 deliverable;
U0 must not represent manually created benchmark hosts as production-ready IaC.
