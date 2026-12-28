# IOCL binding

This binding runs YCSB A–D with one 100-byte field per record and one operation per application request. The Java worker talks over loopback to `ycsb_adapter` in the IOCL repository. The adapter uses `strongstore::Client` for VR, IOCL_CT, and `span-lock`. Spanner operations complete when the transaction commits.

## Build and start the adapter

From the IOCL checkout, build the adapter and server using that checkout's native dependencies.

```sh
cmake -S src -B src/build
cmake --build src/build --target ycsb_adapter
cmake --build src/build --target server
```

Start the backend replicas with your normal replica and shard configuration. Use these corresponding server and adapter modes.

| Baseline | Server `--protocol` | Server `--strong_consistency` | Adapter `--protocol_mode` |
| --- | --- | --- | --- |
| VR | `vr` | `lin` | `vr` |
| IOCL_CT | `iocl_ct` | `lin` | `iocl_ct` |
| Spanner | `strong` | `ss` | `span-lock` |

Use `--trans_protocol=tcp` for the servers. To start empty and load via YCSB, pass a positive `--num_keys` with `--preload_keys=false` to the servers. Start the adapter on the machine running YCSB, with the client-facing shard configuration, the network JSON, and a client host listed in that JSON.

```sh
src/build/store/benchmark/async/ycsb_adapter \
  --protocol_mode=vr \
  --shard_config_path=/path/to/shards.config \
  --net_config_path=/path/to/net.json \
  --client_host=client-host-from-net-json \
  --workers=2 --client_id=101 --port=9876
```

Set `--workers` to at least the YCSB thread count. Choose disjoint client ID ranges for adapters that use the same replicas. Reserve `--workers` consecutive IDs starting at `--client_id`. For a new adapter process against the same replicas, use a fresh range so request IDs and IOCL_CT tags are unique. The adapter reuses its idle client slots across the load and run invocations.

## Load and run YCSB

From the YCSB checkout with Java and Maven on `PATH`, run a small load and read workload first.

```sh
bin/ycsb load iocl -P workloads/workloadc -threads 2 \
  -p recordcount=32 -p fieldcount=1 -p iocl.port=9876

bin/ycsb run iocl -P workloads/workloadc -threads 2 \
  -p recordcount=32 -p operationcount=120 -p fieldcount=1 -p iocl.port=9876
```

Use the same field settings and record count for A, B, and D. For D, include `-p stopontransactioninserterror=true` to stop if an insert fails before its key can be published to the `latest` generator. Check the YCSB status counts and workload output before using the reported throughput. Start each measured comparison with an equivalent dataset.

The binding uses the decimal suffix of each generated `user…` key. It accepts `usertable` with `fieldcount=1`. The default port is `9876`. The adapter defaults to a 5,000 ms operation deadline. Keep the binding's `iocl.timeoutms`, which defaults to 6,000 ms, above it. A timed-out write may have taken effect, so the binding closes its connection on a timeout and returns `SERVICE_UNAVAILABLE`. The adapter holds that client slot until the pending backend operation completes.

The loopback request contains a one-byte operation code (`1` GET or `2` PUT), an unsigned 64-bit key, a 32-bit payload length, and the payload. The reply contains a one-byte status (`0` success, `1` missing key, `2` backend failure, or `3` unavailable), a 32-bit payload length, and any read bytes. Integers are big-endian. Each connection has one outstanding request.
