## Deploy a TiKV production cluster

### Deploy a cluster with TiUP

We provide multiple deployment methods, but it is recommended to use our TiUP deployment for production environment.

1. Ensure SSH connectivity between tiup's machine and several target nodes
2. topo.yaml:

```yaml
global:
  user: "ubuntu"
  ssh_port: 22
  deploy_dir: "whatever"
  data_dir: "whatever"

pd_servers:
  - host: x.x.x.x
  - host: y.y.y.y
  - host: z.z.z.z

tikv_servers:
  - host: x.x.x.x
  - host: y.y.y.y
  - host: z.z.z.z

monitoring_servers:
  - host: a.a.a.a

grafana_servers:
  - host: b.b.b.b

alertmanager_servers:
  - host: c.c.c.c
```

3. `$ tiup cluster deploy foobar v4.0.0 ./topo.yaml --user ubuntu -i ~/.ssh/id_rsa`
4. `$ tiup cluster start foobar`
5. You're all set!

## Remote compactor configuration

To change the configured compactor on a running store, send
`{"dfs.remote-compactor-addr":"http://127.0.0.1:19000/compact"}` to its status
server with `POST /config`. Use an `http://` compactor URL when
`security.ca-path` is empty and `https://` when it is set. The URL must have a
host and any explicit port must be valid. An empty string clears the configured
URL in either mode.
Startup enforces the same URL and transport rules. Before upgrading a store
with an invalid `[dfs] remote-compactor-addr`, correct or clear it in the
store configuration file so the store can start.
`GET /config` shows that setting; `GET /kvengine/compactor` also includes
independently registered workers. Successful updates persist to the writable
store config file and are read from it on restart.
