<div align="center">
  <a href="https://quanux.org/HiveDB"><img src="assets/hivedb-hero-terminal.svg" width="100%" alt="QuanuX HiveDB · Quorum replication · Follow one confirmed history across three nodes."></a>
  <img src="assets/hivedb-pillars-matrix.svg" width="100%" alt="Proposal · Pending · Preserve the input → Agreement · 2 distinct votes · Same native head and term → Confirmation · Resolve by ID · Return a matching receipt">
  <img src="assets/hivedb-formal-specs.svg" width="100%" alt="HiveDBQuorum · HiveDB::quorum · CMake 3.31+   /   POSIX">
</div>

<div align="center">

# QuanuX HiveDB · Quorum replication

**What if a writer disappears after proposing a batch?**

[Worked example](#worked-example) · [Install](#rolling-install) · [Build from source](#build-from-source) · [HiveDB core](https://github.com/QuanuX/HiveDB) · [Downloads](https://quanux.org/HiveDB#install)

</div>

A proposed batch can exist on one local disk before the group confirms it. Keep the application’s acknowledgment and read boundary at the last confirmed head while a successor recovers the same command.

## Worked example

Suppose writer A proposes request 42, writes locally and loses its lease. A caught-up successor can campaign, reconcile request 42 and collect fresh votes in its own term. Return success only after `resolve(42)` supplies the matching receipt. If a voting majority is unavailable, the confirmed prefix stops advancing.

## Rolling install

This selection builds **HiveDBQuorum 0.2.0** in the HiveDB rolling distribution. The RC4 bundle pairs the 0.2.0 extensions with the 0.1.0 native SDK. On Linux or macOS, provide CMake 3.31+, a C++26 toolchain and the [prerequisites below](#build-from-source).

```sh
conda create -n hivedb --override-channels -c QuanuX/label/rolling hivedb
conda activate hivedb
hive-plugins install --plugin quorum
```

The installer includes HiveDB dependencies. Supply external development libraries separately. Use the paths printed by the installer if your prefix or release changes. To select this frozen beta in a fresh environment, use `-c QuanuX/label/beta hivedb=0.2.0rc4` in place of the rolling channel and package above.

HiveDB Quorum is an optional CPU library for a three-node capture group. Each node keeps a native D02 file on its own POSIX volume. A dedicated three-voter etcd cluster orders the inputs, grants a single writer lease and retains each batch for recovery. This trades additional synchronous network and disk work for automated promotion and replay. An embedded capture application can keep using its existing writer.

## Build from source

Build against an installed full 0.1.0 SDK using CMake 3.31+, C++26, libcurl 7.88+, json-c 0.15+ and OpenSSL 3 Crypto. The local tests use etcd 3.5.37, curl and the OpenSSL command line to provision a temporary certificate authority and exercise mutual TLS on loopback. The runtime uses the [etcd v3 gateway](https://etcd.io/docs/v3.5/dev-guide/api_grpc_gateway/).

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=ON \
  -DCMAKE_INSTALL_PREFIX="$prefix" "-DCMAKE_PREFIX_PATH=$core;$deps"
cmake --build build --parallel
ETCD_BIN="$etcd" ctest --test-dir build --no-tests=error --output-on-failure
cmake --install build
```

Use `find_package(HiveDBQuorum 0.2.0 EXACT CONFIG REQUIRED)` and link `HiveDB::quorum`. See the [public header](include/hivedb/quorum.hpp). Installation starts no services.

## Deployment contract

Give each node a separate failure domain, an exclusive local file, its own fixed ID from 1 to 3 and access to its local voter. Use a dedicated trusted cluster and unique group name for each capture. Protect client and peer traffic using mutual TLS. Specify an HTTPS origin, CA, client certificate and key paths. The `loopback_test_only` flag limits an HTTPS endpoint to numeric loopback and keeps certificate verification enabled. Limit network and credential access to trusted dispatchers. The gateway transport has no per-user authorization layer. Anyone with write access to this namespace can change the trusted history. Keep private keys outside both data stores.

Use a fresh namespace and one trusted thread per node. Only the supervisor can call the API. Map client sessions to the elected term on the server. Never accept membership, credentials, a session or an expected head directly from an untrusted caller. Protect all copies of the journal as trading data. Direct file writes, concurrent use of an ID, directory replacement, membership changes and rollback of the voting cluster are outside this contract.

```cpp
#include <hivedb/quorum.hpp>
using namespace hivedb::quorum;

Group group{"feed_42_run_7", 42, 7, 81, 6};
Transport transport{"https://voter1.internal:2379",
                    "/run/keys/ca.pem", "/run/keys/client.pem", "/run/keys/client.key"};
// Provision once, separately. Never auto-provision in response to an outage.
// Replica::provision(group, transport);
Replica local(group, transport, 1, "/data/capture.d02");
auto status = local.poll();
```

1. Call `poll()` on **every node** at a cadence comfortably shorter than the lease, including when idle. A new node can use `poll(false)` to follow without campaigning. An elected writer keeps renewing while polled. A missing lease allows a caught-up replica to campaign. Election and renewal use [conditional transactions](https://etcd.io/docs/v3.5/learning/api/) against the current state and lease. The application owns dispatch, retry and routing.
2. Persist the exact parent, nonzero request ID and contiguous input rows before calling `propose(*status.writer, status.confirmed, id, rows)`. A proposal creates an immutable journal entry and leaves the batch pending. **Do not acknowledge a proposal.** A second distinct request must wait. A repeated request with changed input fails.
3. Continue polling. Each replica applies the journal to its D02 file under the native writer lock. Only the current writer can advance the confirmed frontier, after two different node IDs vote for the identical native head in the same term. Confirmed receipts use the original HiveDB API and format. A vote records a completed durable write. It does not promise that the device is still available.
4. Acknowledge only a matching receipt from `resolve(id)`. An empty result is unconfirmed. On a lost response, reconcile by proposing the identical input on the current writer, then resolve. Earlier receipts remain available for the lifetime of the capture. Never assign a different ID to uncertain input. A local file may contain the pending tip. Use only the confirmed frontier for reads.
5. A stopped or isolated writer loses authority when its lease expires. The new owner reconciles the same pending command and collects fresh votes. Loss of a voting majority prevents advancement. Restore connectivity before retrying. Treat local disk failures as a reason to reopen and revalidate. Keep the last acknowledged `MirrorHead` outside the group and pass it as the constructor's minimum when restarting. Preserve divergent files for inspection and use a new path to rebuild a lost copy from a healthy quorum.

## Scope and limits

This version is for fixed membership and bounded tick captures. Each command holds 1–2,048 rows. Rotate before 900 commands or 1,000,000 rows. Use a fresh group for each rotation. The entire chosen input history stays in etcd. Provision quota for journal and revision history, monitor its use and back up the cluster. Never delete keys, reuse an old name or serve traffic from an independently restored cluster. Promotion assumes one intact authoritative quorum. There is no automatic recovery from its rollback, a majority outage or simultaneous loss of all trusted evidence.

The [election test](tests/elections.cpp) races contenders, leaves an expired writer running, distinguishes pending from confirmed results, and exercises rejoin, replacement and conflict rejection. The [loss test](tests/loss.cpp) kills a primary process and one voter, discards the synthetic primary directory, then checks a second voter outage. Both use three isolated etcd processes on one host. Physical power interruption requires additional qualification.

## Ownership and license

**Copyright © 2026 QuanuX.** QuanuX develops and maintains HiveDB and does not accept outside contributions.

QuanuX licenses this component under the [GNU Affero General Public License, version 3 only](LICENSE) (`AGPL-3.0-only`). See [NOTICE](NOTICE) for attribution.
