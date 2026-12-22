# VGI for Quixote

Run SQL over VGI **3.4.0** workers using a C++20 library or the `vgi-sql` CLI.
Quixote plans and executes the query. The client uses Arrow C++ and
`vgi-rpc-cpp` to call a worker over subprocess or HTTP. Building the integration,
running it, and testing it with the C reference worker require no Python.

## Build and run

Use CMake 3.28+, Ninja, Git and a C++20 compiler on macOS or Linux. The
macOS build uses Apple Silicon, macOS 15+, Homebrew LLVM 23, and Arrow 23.0.1. Set
`LLVM_PREFIX` if LLVM is outside `/opt/homebrew/opt/llvm`.

1. Place [vgi-rpc-cpp](https://github.com/Query-farm/vgi-rpc-cpp) in
   `../vgi-rpc-c++` or set `VGI_RPC_SOURCE_DIR`. The tested commit is
   `08951cc`. The scripts reuse its vcpkg installation under
   `build/vcpkg_installed` and `vcpkg/scripts/buildsystems/vcpkg.cmake`.
   Alternatively provide the native dependencies from its `vcpkg.json` via
   CMake search paths. The RPC library defaults to static Arrow.
2. Run `./scripts/build.sh`. It checks out the [pinned Quixote revision](upstream/quixote-revision)
   under `.quixote`, applies [the provider patch](upstream/table-provider.patch),
   and builds `build/native/vgi-sql` and `libvgi_quixote.a`.
3. For the tests and examples, place [vgi-c](https://github.com/Query-farm/vgi-c)
   at `../vgi-c` (tested at `69ba438`) and
   [vgi-rpc-c](https://github.com/Query-farm/vgi-rpc-c) at `../vgi-rpc-c`
   (tested at `9163859`). Alternatively set `VGI_TEST_WORKER` to the absolute
   path of a prebuilt 3.4.0 example worker supporting `--http 0`.

```sh
./scripts/test-native.sh -j2
worker=build/worker/example-worker/vgi-example-worker
VGI_QUIXOTE_TRACE=1 build/native/vgi-sql "$worker" example \
  'SELECT sum(n) AS total FROM example.data.filter_echo_table WHERE n >= 95'
```

The example returns `485`. The worker sends five rows and one column from
a 100-row table. The trace counts incoming batches before local filtering.
The CLI prints CSV to stdout. Substitute a worker URL for the executable to
use HTTP. Set `VGI_BEARER_TOKEN` for an authenticated HTTPS endpoint.

### Worker timeouts and cancellation

Local reads wait until the worker responds, disconnects or the scan is
cancelled. Each subprocess write has a 60-second timeout, configurable in
C++ with `options.subprocess_write_timeout`.

HTTP requests have a 300-second timeout by default. Each request gets a fresh
timeout, so a query can stream for longer. Set `VGI_HTTP_TIMEOUT_SECONDS=60`
in the CLI or `options.http_timeout = std::chrono::seconds(60)` in C++.
Both timeout settings take positive whole seconds. The adapter no longer
uses `VGI_RPC_TIMEOUT_MS` or `options.rpc_timeout`.

Cancelling an active scan signals the split planner and all of its readers.
Local workers communicate over a Unix socket connected to their standard
input and output. The adapter checks for cancellation at most every 25 ms
while waiting for socket I/O. It closes the socket, allows 100 ms for exit
and another 100 ms after SIGTERM, then kills and reaps an unresponsive child.
HTTP scans use the RPC client's stop token and deadline. Interrupting a request
locally cannot guarantee that an HTTP service has stopped processing it.
Quixote session cancellation does not reach catalog lookups during planning
or standalone `Catalog::Exchange` calls. Those operations can wait indefinitely
if a local worker stops responding.

## Upstream Quixote with catalog support

To use the public Quixote APIs, build with Git 2.38+ and `--upstream`.
This merges the pinned [Quixote main revision](upstream/quixote-revision)
and [catalog revision](upstream/catalog-revision) from
[#419](https://github.com/kenn-io/quixote/pull/419) in Git's object database.
The script extracts the result under `build/` and leaves the local checkout
and the default fork build intact. No provider patch is applied.

```sh
./scripts/test-native.sh --upstream -j2
worker=build/worker/example-worker/vgi-example-worker
VGI_QUIXOTE_TRACE=1 build/upstream/vgi-sql "$worker" example \
  'SELECT sum(n) AS total FROM example.data.filter_echo_table WHERE n >= 95'
```

Use `./scripts/build.sh --upstream` to build without running tests.
For a separate Quixote source tree that already provides `RegisterCatalog`,
configure CMake with `-DVGI_UPSTREAM=ON -Dengine=/absolute/path/to/quixote`.

In this build, register the catalog once per session. Quixote calls the
resolver during planning and opens the scan on an I/O thread at execution.

```cpp
quixote::Session session(quixote::Runtime::Make());
vq::Options options;
options.command = {"build/worker/example-worker/vgi-example-worker"};
vq::Catalog catalog(options, "example");
catalog.Register(session);
auto q = session.Sql("SELECT sum(n) FROM example.data.filter_echo_table WHERE n >= 95");
session.UnregisterCatalog("example");
auto result = q.Collect();  // A planned query retains its attachment.
```

Only three-part read-only table names are resolved. Use the worker's spelling
for schema and table names. To call a producer, pass the C++ query to SQL
under a local name. Scalar, table-in-out and aggregate calls use
`Catalog::Exchange`. The SQL wrappers below require the fork.

```cpp
auto numbers = catalog.Function(session, "main", "sequence", {arrow::MakeScalar(int64_t{10})});
auto total = session.Sql("SELECT sum(n) FROM src", {{"src", numbers}});
```

The public scan API supplies projection and inclusive integer/date ranges.
The adapter sends VGI v2 predicates when the worker supports them. For a bare
`count(*)`, it requests one carrier column from a projection-capable worker
and discards it while preserving the batch length. Quixote rechecks filters.
The integration test measures rows received from a 100-row fixture before
local filtering over both HTTP and subprocess transports.

| Query condition | Upstream with #419 | Fork |
| --- | ---: | ---: |
| `n >= 95` | 5 | 5 |
| `s = 'row_7'` | 100 | 1 |
| Join on keys 2, 5 and 8 | 100 | 7 |

## C++ embedding

Link the CMake target `vgi_quixote` and include [vgi.h](native/vgi.h).
The default fork build provides statement-scoped resolution via `Catalog::Sql`.

```cpp
#include "vgi.h"

int main() {
  quixote::Session session(quixote::Runtime::Make());
  vq::Options options;
  options.command = {"build/worker/example-worker/vgi-example-worker"};
  options.parallelism = 2;
  vq::Catalog catalog(options, "example");
  auto q = catalog.Sql(session,
      "SELECT n FROM example.data.filter_echo_table WHERE n BETWEEN 4 AND 6");
  return q.Collect().num_rows() == 3 ? 0 : 1;
}
```

Use `catalog.Schemas()` and `catalog.Objects("data")` for discovery. A
bound query keeps its catalog attachment alive and opens a new scan for each
execution. For a session-local alias use
`session.RegisterQuery("events", catalog.Table(session, "data", "filter_echo_table"))`.
Pass catalog options, settings, and resolved secrets as one-row Arrow batches.
Explicit secrets bypass the cache. An optional `observe` callback may be called
from execution threads.

## SQL function calls on the fork

`Catalog::Sql` resolves three-part table names and these FROM clauses per
statement. Each example runs independently.

```sql
SELECT sum(n) FROM vgi_table('main', 'split_sequence', 37, 4);

SELECT * FROM vgi_scalar('main', 'double',
    (SELECT n FROM example.data.filter_echo_table WHERE n BETWEEN 4 AND 6));

SELECT * FROM vgi_aggregate('main', 'vgi_sum',
    (SELECT n FROM example.data.filter_echo_table WHERE n >= 95));

SELECT * FROM vgi_in_out('main', 'echo',
    (SELECT n, s FROM example.data.filter_echo_table WHERE n >= 98));
```

Producers bind once and stream at execution. SQL producer arguments support
strings, integers and booleans in declared parameter order. For typed arguments
use `Catalog::Function`. Scalar, aggregate and table-in-out wrappers execute an
independent subquery during binding and materialize their output. They cannot
refer to outer CTEs or correlated rows. Replan for fresh results. Use trusted
SQL and workers, since input can be sent before the outer query finishes
binding. Grouped aggregates use
`catalog.Exchange(session, "aggregate", "main", "vgi_sum", input, {"category"})`.

## Scan behavior and limits

- Projection and typed VGI v2 predicates require worker support. On the fork, eligible
  predicates include signed 32/64-bit integer comparisons and BETWEEN, string
  equality and inequality, and null tests. Quixote rechecks filters locally
  and evaluates unsupported expressions there. Runtime Int64 joins push a
  range and test exact membership locally.
- Split readers retrieve pages lazily and honor the plan's worker cap.
  `parallelism` defaults to one. Use ORDER BY for deterministic ordering.
  LIMIT can stop a scan early. Cancellation signals the reader without
  waiting for worker cleanup on the cancelling thread.
  Arrow buffers and worker memory are outside Quixote's query budget.
- Set `cache_bytes` to allow one bounded in-memory result per bound producer.
  Only complete, unsplit scans with a worker-provided catalog TTL qualify.
  Transaction scope and no-store metadata disable reuse.
- The integration supports a single unfiltered producer branch in a one-level
  schema. It omits catalog writes, views, multi-branch scans, externalized bind
  arguments and functions requiring inline scalar or aggregate SQL kernels.
  Workers must accept attachment and bind data across scan connections.

## Quixote fork

The pinned upstream revision includes repeatable table sources, projection and
integer/date range hints from [#377](https://github.com/kenn-io/quixote/pull/377)
and [#387](https://github.com/kenn-io/quixote/pull/387). The adapter still uses
the fork's provider for string and null predicates, runtime join ranges and row
estimates. The [patch](upstream/table-provider.patch) also adds statement-scoped
SQL resolution. Quixote core has no VGI or Arrow C++ dependency.

Run `./scripts/make-patch.sh` after editing the local Quixote branch and
adding new files to its Git index. The standalone provider test deliberately
ignores a predicate to verify the engine still filters correctly. The
[integration tests](native/integration_test.cc) run the same queries over
subprocess and a temporary loopback HTTP worker.

## Continuous integration

The [native workflow](.github/workflows/native.yml) builds the pinned SDKs
and tests both Quixote configurations on Ubuntu 24.04 and macOS 15. It
runs for pushes to `main`, pull requests and manual dispatch. The workflow
lists the system packages and exact dependency revisions for a clean build.
The [stalled worker tests](native/stall_test.cc) use a silent loopback HTTP
peer and a subprocess that ignores SIGTERM. Run them independently after building
with `ctest --test-dir build/upstream -R vgi_stalled_worker -V`.

## Source notices

The provider patch includes context from [Quixote](https://github.com/kenn-io/quixote)
under its [MIT license](upstream/QUIXOTE-LICENSE). The protocol layouts in
[native/schemas.h](native/schemas.h) follow the pinned [VGI C SDK](https://github.com/Query-farm/vgi-c)
and its [license](upstream/VGI-C-LICENSE).
