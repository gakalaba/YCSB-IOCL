# YCSB–IOCL implementation roadmap

Use the YCSB fork to generate and time application requests. Use the existing C++ clients in `../IOCL` to execute those requests against `vr`, `iocl_ct`, and `span-lock`, the in-repo Spanner baseline. Build and validate each milestone before adding the next variable.

## Integration boundary

The request path is `YCSB workload → Java DB binding → local C++ adapter → strongstore::Client → ShardClient → replicas`. The adapter calls the API implemented in `IOCL/src/store/strongstore/client.cc`. That client handles session state, shard selection, and outstanding predecessor bookkeeping. `ShardClient` builds replica messages. The benchmark driver in `IOCL/src/store/benchmark/async/bench_client.cc` is a reference for dispatch and completion.

Use one persistent local connection and one logical C++ session per YCSB worker. Keep client calls on the C++ transport event loop. Check which mutable state belongs to a client instance before sharing an instance across sessions. Java supplies keys, operation kinds, and write payloads. C++ owns protocol metadata, submission order, and completion.

Use the decimal suffix of the generated `user…` key as the backend key for the single `usertable`. Apply the same translation during load and run on all three modes. This preserves the stock hashed key layout and satisfies the numeric conversion used by IOCL_CT. If a run uses `insertorder=ordered`, the suffix is the record ID. Record the choice in the run configuration.

## 1. Fanout 1, one field

Use stock `CoreWorkload` with `fieldcount=1` and `fieldlength=100`. Map `field0` directly to the stored bytes. A read returns those bytes as `field0`. An update or insert sends a 100-byte value. The KV commands are `GET` and `PUT`. Retain the distinction between insert and update in the binding for reporting. YCSB supplies fresh insert keys and existing update keys, so the initial implementation can use `PUT` for both.

**First implementation slice**

1. Add an `iocl` Maven binding and a small C++ adapter entry point. Settle the local request format for operation kind, numeric key, and value, plus a reply with status and optional read bytes. Represent a single operation as a one-element request so later groups can use the same boundary. Add binding configuration for the local endpoint and wire it into the normal `bin/ycsb load` and `bin/ycsb run` workflow.
2. Implement worker setup and teardown, a one-operation deadline, and callback-to-reply handling. On VR and IOCL_CT, use `BeginAppRequest` and `SendOperation`. On `span-lock`, use `Begin`, `Get` or `Put`, then `Commit`. Report success after the replica reply or the transaction commit. The transactional `Put` callback only confirms that the write entered the write set. Surface errors and timeouts to YCSB.
3. Use a tiny load followed by workload C as the first end-to-end check. On each baseline, verify the same keys can be inserted, read back, and returned as 100-byte values. Exercise the `span-lock` fresh-key write path explicitly. Record the adapter startup and YCSB commands once they work.
4. Enable A and B and verify that a successful update changes the stored value. Then run D with its `latest` distribution. Inspect the insert acknowledgment path in `CoreWorkload`, which currently advances the acknowledged counter in `finally`. Ensure a failed insert cannot become a read target. For the first implementation, a terminal insert failure can stop the run with a clear error.

**Completion check.** A–D run over all three modes through the same binding. A small deterministic check confirms load, readback, overwrite, and a fresh-key insert during the run. Save the commands, workload properties, and baseline output for comparison with milestone 2.

## 2. Fanout greater than 1, one field

1. Reuse the operation selection and payload generation from `CoreWorkload` in an application-request workload. Add a `fanout` property. Generate an ordered list of exactly that many logical operations before submitting it in one adapter call. Keep YCSB's per-operation mix and key distribution. Start with C, then A and B, then D.
2. Have VR submit the next operation after the previous reply. Have IOCL_CT submit the list on one session in order and wait for all replies. Use the existing C++ metadata path in both cases. Have `span-lock` execute the list in one transaction and reply after one commit. Retry a retryable transaction failure with the same list, keys, and payloads. Handle reads after buffered writes, since the current transactional `Get` sends a server read and `Put` buffers locally.
3. Correlate replies with their list positions and report per-operation results and an overall outcome. For D, generate reads from acknowledged inserts. Publish the successful inserts after the request outcome is known. VR and IOCL_CT can leave partial effects, so track failed, completed, and unknown operations and avoid replaying a whole failed group.
4. Count one YCSB iteration as one application request. Report request latency, successful requests/s, successful logical operations/s, failures, and transaction retries. Include bridge time and retries in end-to-end request latency. At a fixed offered KV-operation rate for A–D, set the request rate to the operation rate divided by fanout.

**Completion check.** The grouped path at `fanout=1` agrees with milestone 1. At `fanout=3`, verify that VR has one outstanding operation per session, IOCL_CT can have several, and `span-lock` commits the group once. Check write-then-read and two writes to the same key. Then run the full fanout sweep.

## 3. Fanout 1, multiple fields

1. Use the stock defaults of ten 100-byte fields with `readallfields=true` and `writeallfields=false`. Keep one backend key per row and store the fields in one packed value. For this fixed-width configuration, field index determines byte offset. Keep encoding and patching at the adapter and storage-operation boundaries so the generic KV store can continue treating values as byte strings.
2. Extend the request format with a field index for a field update. Translate `fieldN` in the Java binding. A default update carries 100 bytes plus its field index and metadata. An insert carries the full 1,000-byte row. A read requests the row by key and returns 1,000 bytes of field data. Validate field index, row length, and patch length at the relevant boundaries.
3. For VR and IOCL_CT, carry the patch in one replicated operation and apply it to the current row in the shared replica KV handler. Keep the row as the unit of routing and ordering. The handler replaces one slice locally. It issues no extra backend read or replica message.
4. For `span-lock`, carry the field index and bytes in the transaction write set and apply the patch under the row lock. Check the write-set serialization, prepare and commit paths, and replica apply paths together. This keeps a blind field update from needing a full-row read or sending a full-row replacement through the transaction path.

**Completion check.** Stock A–D work with ten fields on all three baselines. Check that a patch preserves the other nine fields and that concurrent patches to different fields of one row both survive. Verify from the request encoding or traces that an update carries 100 bytes of field data and that inserts and full-row reads carry 1,000 bytes of field data.

## 4. Fanout greater than 1, multiple fields

1. Combine the grouped workload from milestone 2 with the field-aware operations from milestone 3. Generate field selections and update bytes once per request. Use the same request list for each execution path.
2. Validate repeated keys and field ordering. On `span-lock`, maintain a transaction-local view that incorporates prior inserts and patches when serving a later read. Preserve multiple patches to one row through commit, including the list order for two patches to the same field. Verify that retries reproduce the original list and that abort leaves no committed effects.
3. Repeat the fanout sweep with stock field settings. Record request rate, logical operation rate, payload sizes, and failures so the ten-field runs can be compared with the one-field runs.

**Completion check.** Cover patch-then-read, patches to two fields of one row, two patches to the same field, and mixed-key groups on all three modes. Verify that VR and IOCL_CT still replicate one operation per logical field update and that `span-lock` commits a group once.

## 5. YCSB+T

1. Pick a published YCSB+T implementation and establish a reference run for its Closed Economy Workload. Record its transaction hooks, load format, operation mix, and post-run balance validation. Use that as the acceptance target for integrating the workload.
2. Test the workload on the framework built above. Account transfers have dependent reads and writes. The transfer amount and writes may depend on balances returned by the reads. If needed, extend the adapter with a session-scoped transaction interface that supports begin, intermediate reads and writes, commit, and abort. Reuse the same C++ client path and preserve the workload's validation and transaction boundaries. Stock YCSB F can also use this boundary if we choose to make its read and update one request.
3. If the published workload can run in this fork while preserving its behavior and measurement, use the existing adapter here. If it depends on YCSB+T-specific runner or validation hooks, add a binding in that extension and reuse the adapter protocol and C++ execution code.
4. Run the reference validation on `span-lock`. For VR and IOCL_CT, document the execution semantics and report any invariant violations. A group of ordered operations can interleave with other clients and can have partial effects on failure. If a comparison requires atomic account transfers on those baselines, that requires a backend primitive with the appropriate atomicity scope.

**Completion check.** Run the published workload end to end with validation enabled. Record which harness and adapter interface were used and report the invariant result for each execution mode tested.
