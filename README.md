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
2. Run `./scripts/build.sh`. It extracts the [pinned upstream Quixote revision](upstream/quixote-revision)
   into `build/` and builds `build/native/vgi-sql` and `libvgi_quixote.a`.
   It uses `.quixote` as a Git object store and leaves existing checkouts intact.
   The default build requires no engine patches.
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
On upstream Quixote, `Session::Cancel()` also interrupts SQL catalog resolution
and scalar calls. Each lookup uses a separate connection so that an interrupted
IPC stream can be discarded without affecting later statements. Direct calls
to the C++ catalog methods, including standalone `Catalog::Exchange`, have no
statement cancellation token. They can wait indefinitely for a local worker.

## C++ embedding

Link the CMake target `vgi_quixote` and include [vgi.h](native/vgi.h).
The default build uses Quixote's public catalog, scan and scalar APIs.
Register a catalog once per session. The resolver fetches table metadata
during planning and the scan opens on an I/O thread at execution.

```cpp
#include "vgi.h"

int main() {
  quixote::Session session(quixote::Runtime::Make());
  vq::Options options;
  options.command = {"build/worker/example-worker/vgi-example-worker"};
  options.parallelism = 2;
  vq::Catalog catalog(options, "example");
  catalog.Register(session);
  using quixote::Type;
  catalog.RegisterScalar(session, "vgi_double", "main", "double",
                         {Type::Int64}, Type::Int64);
  auto query = session.Sql(
      "SELECT vgi_double(n) FROM example.data.filter_echo_table WHERE n >= 95");
  session.UnregisterCatalog("example");
  return query.Collect().num_rows() == 5 ? 0 : 1;
}
```

`RegisterScalar` takes a session, SQL alias, worker schema and function,
argument types and result type. Register deterministic functions with one
result per input row. Quixote calls them in the SELECT list after filtering.
Each evaluator binds on its first batch and reuses its connection and stream
until that execution ends. NULL arguments reach the worker. A new execution
gets a fresh evaluator. The [Quixote scalar API](https://github.com/kenn-io/quixote/pull/464)
is experimental.

Use the worker's spelling for schema and object names. To call a table
function, pass the C++ query to SQL under a local name.

```cpp
auto numbers = catalog.Function(session, "main", "sequence", {arrow::MakeScalar(int64_t{10})});
auto total = session.Sql("SELECT sum(n) FROM src", {{"src", numbers}});
```

Use `catalog.Schemas()` and `catalog.Objects("data")` for discovery. A
bound query keeps its catalog attachment alive and opens a new scan for each
execution. For a session-local alias use
`session.RegisterQuery("events", catalog.Table(session, "data", "filter_echo_table"))`.
Pass catalog options, settings, and resolved secrets as one-row Arrow batches.
Explicit secrets bypass the cache. The optional `observe` callback receives
incoming scan and registered scalar batches on execution threads.

## Pushdown

For workers advertising compatible VGI v2 filter semantics, the adapter
translates Quixote's integer and date bounds, text equality and exclusion
hints, and null tests. Quixote rechecks the predicates. Projection uses
column positions in the original schema. For `count(*)`, the adapter can
request one carrier column and discard it while preserving the row count.
The planner receives the worker's optional whole-table row estimate.

Join bounds are off by default. Setting `options.allow_join_bounds = true`
or `VGI_ALLOW_JOIN_BOUNDS=1` in the CLI lets a worker see the smallest and
largest keys from another table. For a single key this reveals the exact
value. Enable this only for workers allowed to see those values.

The [integration tests](native/integration_test.cc) count rows received from
a 100-row table before local filtering. Subprocess and loopback HTTP gave
the same counts with the pinned upstream engine.

| Query condition | Rows received | Matching rows |
| --- | ---: | ---: |
| `n >= 95` | 5 | 5 |
| `s = 'row_7'` | 1 | 1 |
| Join on keys 2, 5 and 8, default | 100 | 3 |
| Same join with bounds enabled | 7 | 3 |

## Compatibility fork and SQL wrappers

Use `./scripts/test-native.sh --fork -j2` or `./scripts/build.sh --fork`
to build the older [provider patch](upstream/table-provider.patch) on
its [separate pin](upstream/fork-revision) in `build/fork/`. This preserves
the SQL wrappers below. Native scalar registration and cancellation during
catalog resolution require the default upstream build.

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
  arguments and native aggregate registration. Standalone `Catalog::Exchange`
  still materializes table-in-out and aggregate results. Workers must accept
  attachment and bind data across lookup and execution connections.

## Continuous integration

The [native workflow](.github/workflows/native.yml) builds the pinned SDKs
and tests both Quixote configurations on Ubuntu 24.04 and macOS 15. It
runs for pushes to `main`, pull requests and manual dispatch. The workflow
lists the system packages and exact dependency revisions for a clean build.
The [stalled worker tests](native/stall_test.cc) use a silent loopback HTTP
peer and a subprocess that ignores SIGTERM. Run them independently after building
with `ctest --test-dir build/native -R vgi_stalled_worker -V`. The integration
tests also stall catalog and scalar calls and check session reuse after cancellation.
The existing `--upstream` flag builds the same default engine in `build/upstream/`.
For a separate Quixote source tree use `-Dengine=/absolute/path/to/quixote`
when configuring CMake.

## Source notices

The provider patch includes context from [Quixote](https://github.com/kenn-io/quixote)
under its [MIT license](upstream/QUIXOTE-LICENSE). The protocol layouts in
[native/schemas.h](native/schemas.h) follow the pinned [VGI C SDK](https://github.com/Query-farm/vgi-c)
and its [license](upstream/VGI-C-LICENSE).
