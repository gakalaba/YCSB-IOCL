# IOCL binding

This binding runs YCSB A–D with one 100-byte field per record and one operation per application request. The Java worker talks over loopback to `ycsb_adapter` in the IOCL repository. The adapter uses `strongstore::Client` for VR, IOCL_CT, and `span-lock`. Spanner operations complete when the transaction commits.

## Run through the experiment runner

From the IOCL checkout, use the same command as the native experiments.

```sh
python3 ./experiments/run_multiple_experiments.py experiments/configs/YCSB.json
```

The config keeps Figure 7's ten shards, five replicas per shard, five client hosts, and WAN latency matrix. The runner builds the IOCL server and adapter and packages the YCSB binding once. It stages the artifacts, starts the replicas and one adapter per client host, runs the workload, collects logs, and stops the processes it started. It starts with a fresh dataset for every case. The controller needs the IOCL build dependencies, a JDK, and Maven, along with the existing CloudLab SSH and experiment-network setup. With `ycsb.bundle_java` enabled, the controller uses the JDK's `jlink` to stage a Java runtime with the binding. An explicit `ycsb.java` path uses the runtime on the client hosts.

Set `ycsb.workloads` to any list from `A`, `B`, `C`, and `D`, and `ycsb.protocols` to any list from `vr`, `iocl_ct`, and `span-lock`. The runner takes the cross product and repeats each case `num_experiment_runs` times. Set `ycsb.num_keys`, `ycsb.operation_count`, `ycsb.value_size` in bytes, `ycsb.threads_per_client`, and `ycsb.load_threads_per_client` to size the experiment. The optional `ycsb.target_ops_per_sec` is the total request rate across the active clients, and zero means unthrottled. `ycsb.repo` points to the YCSB checkout, relative to IOCL or absolute. `fieldcount` and `fanout` must currently both be `1`. The runner rejects settings for milestones the binding does not yet implement.

Optional settings include `ycsb.maven` on the controller, `ycsb.java` on the client hosts, `ycsb.native_build_directory`, `ycsb.build_jobs`, `ycsb.adapter_port`, `ycsb.request_timeout_ms`, and `ycsb.phase_timeout_seconds`.

`ycsb.operation_count` maps to stock YCSB `operationcount` and controls when the measured phase stops. `ycsb.target_ops_per_sec` maps to stock YCSB `-target` and controls pacing. The config values are totals for the case. A–C divide them across the client hosts, and D uses the whole allocation on `ycsb.workload_d_client` because stock YCSB keeps the recent-key sequence and insert IDs within one JVM.

For a closed-loop concurrency sweep, use `"threads_per_client": [16, 32, 64, 128, 256]` in `ycsb` and omit `target_ops_per_sec` or set it to zero. The runner gives each thread count its own case, names the directory with `threads-N`, and loads a fresh dataset for each case. In client load mode, keep `load_threads_per_client` fixed to control load-phase parallelism separately. If omitted, it defaults to the first sweep value. The measured operation budget must cover at least one operation per worker at the largest point.

Use `ycsb.network_modes` to sweep `wan` and `lan` on the same remote topology. In both modes TCP traffic flows between the CloudLab nodes that host the replicas and clients. WAN adds the configured emulated delays to the physical network. LAN removes those delays and uses the underlying CloudLab network RTTs. `ycsb.zipfian_constant` accepts a number or a list of numbers and defaults to stock YCSB's `0.99`. It controls scrambled Zipfian key selection in A–C and the recency skew of `latest` in D. Network modes and skew values get distinct output paths.

Set `ycsb.latency_percentiles` to `[50, 90, 99, 99.9]` to emit those percentiles in each measured YCSB report. The runner also saves native HDR histogram files per client and operation so the distributions can be merged later.

Each active host runs one load or run JVM at a time. Each YCSB worker thread has a persistent connection and one C++ client session in the adapter. The adapter handles its clients on one event loop. The OS schedules the JVMs and adapters with their default CPU affinity. A local run puts all logical hosts on the same machine.

The sweep config uses `ycsb.load_mode=preload`. Each replica generates its shard's initial YCSB keys and deterministic values of `value_size` bytes directly in memory. The measured run starts once all replicas are ready. Use `ycsb.load_mode=client` to exercise the stock YCSB load phase. In that mode the runner divides the initial record IDs among the loader JVMs with `insertstart` and `insertcount`.

The adapter assigns each key to a backend shard by hashing the key. Figure 7's native partitioner assigns the top 3,000 numeric key ranks to balance estimated Zipf traffic. YCSB uses scrambled Zipfian key selection in A–C and encodes the IDs as hashed keys by default, so the native partitioner's key-rank assumptions do not carry over directly. Shard load and tail latency can therefore differ from the native benchmark even with the same replica placement.

The runner prints the results directory. Each case saves the effective config, replica and adapter logs, and per-host `run-*.log` YCSB reports. Client load mode also produces `load-*.log` reports. YCSB reports each JVM's throughput, per-operation latency in microseconds, and status counts. The runner validates operation counts and statuses and saves the totals in `summary.json`. Combined latency percentiles and plots are outside the current runner. A loopback smoke test needs its own config with `run_locally=true`, the WAN mode removed, and smaller topology and counts.

To resume an interrupted sweep, set `IOCL_YCSB_RESUME_DIR` to the original results directory and pass the original config or the directory's `requested.json`. The runner reuses the original build and skips cases with validated summaries. An incomplete case is moved into a `resume-*` directory before it is retried, so its logs stay available.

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
