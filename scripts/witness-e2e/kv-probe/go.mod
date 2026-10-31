module github.com/tidbcloud/cloud-storage-engine/scripts/witness-e2e/kv-probe

go 1.27.3

require (
	github.com/pingcap/kvproto v0.0.0-20261029034354-9192d38c8b67
	google.golang.org/grpc v1.82.1
)

require (
	github.com/gogo/protobuf v1.3.2 // indirect
	github.com/golang/protobuf v1.5.4 // indirect
	golang.org/x/net v0.53.0 // indirect
	golang.org/x/sys v0.43.0 // indirect
	golang.org/x/text v0.36.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260414002931-afd174a4e478 // indirect
	google.golang.org/protobuf v1.36.11 // indirect
)

replace github.com/pingcap/kvproto => github.com/jiadebin/kvproto v0.0.0-20261029081732-446f21c1ccac
