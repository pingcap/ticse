module github.com/tidbcloud/cloud-storage-engine/scripts/witness-e2e/kv-probe

go 1.27.3

require (
	github.com/pingcap/kvproto v0.0.0-20261029034354-9192d38c8b67
	google.golang.org/grpc v1.82.1
)

replace github.com/pingcap/kvproto => github.com/jiadebin/kvproto v0.0.0-20261029081732-446f21c1ccac
