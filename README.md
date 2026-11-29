# Jaf Abaro

**A distributed data processing platform in a single Python file.**

Jaf Abaro ("abaro") is a self-contained, zero-dependency engine for large-scale data
processing. The entire platform — RDD API, DataFrame API, SQL engine, streaming,
cluster coordination, RPC protocol, serialization, shuffle, and storage — lives in
one file, `src/abaro.py` (~16,000 lines), and imports nothing but the Python
standard library.

Its programming model deliberately follows the familiar shape of
Apache Spark (sessions, contexts, lazy RDDs / DataFrames, a Catalyst-style
logical plan pipeline of *parse → analyze → optimize → execute*), so Spark-flavored
code and SQL translate with little effort — but Abaro runs on plain CPython, needs
no JVM and no pip-installed packages, and can run either fully in-process
(`local[*]`) or as a coordinator/worker cluster over TCP.

- Version: 1.0.0
- License: Apache License 2.0 (see `LICENSE`), Copyright 2026 JafStudio
- Requirements: Python **3.10+** (uses PEP 604 unions, `zip(..., strict=True)`,
  `types.CellType`); standard library only — no third-party dependencies

## Table of contents

- [Why Abaro](#why-abaro)
- [Feature overview](#feature-overview)
- [Repository layout](#repository-layout)
- [Quick start](#quick-start)
  - [Local mode](#local-mode)
  - [Cluster mode](#cluster-mode)
- [Configuration reference](#configuration-reference)
- [Architecture](#architecture)
- [Monitoring and tooling](#monitoring-and-tooling)
- [Compatibility notes and limitations](#compatibility-notes-and-limitations)
- [Security notes](#security-notes)
- [Project details](#project-details)
- [License](#license)

## Why Abaro

- **One file, no dependencies.** Drop `abaro.py` on any machine with CPython 3.10+
  and you have a data engine: parallel RDD jobs, a SQL engine with a real
  optimizer, CSV/JSON readers, streaming, and a cluster mode. No JVM, no wheels,
  no virtualenv ceremony.
- **Spark-style API surface.** If you know Spark, you know Abaro:
  `AbaroSession.builder...getOrCreate()`, `sparkContext.parallelize(...)`,
  `df.filter(...).groupBy(...).agg(...)`, `session.sql("SELECT ...")`, broadcasts,
  accumulators, storage levels, `explain()`, and a `pyspark`-like
  `functions`/`F` module.
- **Real engine internals, not a wrapper.** Abaro ships its own binary wire format
  (tagged, varint-encoded, CRC-checked), block file format with zlib compression
  and integrity trailers, external sort/group with spilling, hash/range/custom
  partitioners, a DAG scheduler with stage retry and shuffle re-computation, and
  a TCP RPC protocol with HMAC challenge–response authentication and optional TLS.
- **Two execution runtimes from the same code.** Run `local[*]` for in-process,
  fork- or thread-based parallelism, or point the master at a
  `cluster://host:port` coordinator and dispatch the same jobs to a fleet of
  workers.

## Feature overview

| Area | What's included |
| --- | --- |
| **RDD API** | `parallelize`, `range`, `textFile`, `wholeTextFiles`; transformations `map`, `flatMap`, `filter`, `mapPartitions(WithIndex)`, `mapValues`, `flatMapValues`, `keyBy`, `distinct`, `union`, `intersection`, `subtract`, `cartesian`, `zip`, `zipWithIndex`, `glom`, `sample`, `randomSplit`, `groupBy`, `sortBy`, `groupByKey`, `reduceByKey`, `foldByKey`, `aggregateByKey`, `combineByKey`, `cogroup`, `join` / `left|right|fullOuterJoin`, `partitionBy`, `repartition`, `coalesce`, `sortByKey`, `repartitionAndSortWithinPartitions`; actions `collect`, `collectAsMap`, `count`, `take`, `first`, `takeOrdered`, `top`, `reduce`, `fold`, `aggregate`, `foreach`/`foreachPartition`, `sum`, `mean`, `stats`, `max`, `min`, `countByKey`, `countByValue`, `histogram`, `lookup`, `toLocalIterator`; `cache`/`persist`/`unpersist` |
| **Shared variables** | Broadcasts (compressed distribution, automatic transport into task code) and accumulators: `AbaroAccumulator`, `AbaroLongAccumulator`, `AbaroDoubleAccumulator`, `AbaroCollectionAccumulator` |
| **DataFrame API** | `createDataFrame` (rows, dicts, RDDs, DDL string, JSON schema), `select`/`selectExpr`, `withColumn(Renamed)`, `drop`, `filter`/`where`, `limit`, `offset`, `distinct`, `dropDuplicates`, `sort`/`orderBy`/`sortWithinPartitions`, `groupBy().agg/count/sum/avg/min/max`, `agg`, `join` (inner/left/right/full/cross/semi/anti, name-based or condition-based), `union`/`unionByName`/`unionAll`, `intersect(All)`, `subtract`/`exceptAll`, `repartition`/`coalesce`, `sample`, `randomSplit`, `cache`/`persist`, `na.drop`/`na.fill` (dropna/fillna), `describe`, `explain`, `show`, `printSchema`, `toJSON`, `foreach`, temp views via `createOrReplaceTempView` |
| **Functions module** | `AbaroFunctions` (also exported as `functions` / `F`): literals, columns, `when`/`coalesce`/`greatest`/`least`, `explode`/`explode_outer`, and wrappers for all built-in scalar and aggregate functions |
| **SQL engine** | SELECT with WHERE, GROUP BY + HAVING, ORDER BY (+ NULLS FIRST/LAST), LIMIT/OFFSET, DISTINCT, joins (INNER/LEFT/RIGHT/FULL/CROSS/SEMI/ANTI, ON and USING), set operations UNION [ALL] / INTERSECT [ALL] / EXCEPT [ALL], subqueries in FROM / scalar / IN / EXISTS, CASE WHEN, CAST, BETWEEN, IN, LIKE / ILIKE (with ESCAPE) / RLIKE, IS NULL / IS TRUE / IS DISTINCT FROM, `||` concat, DIV, ~70 built-in functions, UDFs, `CREATE OR REPLACE TEMP VIEW`, `DROP VIEW`, `SHOW TABLES`, `DESCRIBE`, `EXPLAIN` |
| **Optimizer** | Catalyst-style rule-based optimizer: filter collapsing and simplification, constant folding, predicate pushdown (into file scans, through projections, and through joins with outer-join awareness), projection collapsing, limit combining, column pruning |
| **I/O** | Readers: CSV (with schema inference, `header`, `sep`, `quote`, `escape`, `nullValue`, `mode` PERMISSIVE/DROPMALFORMED/FAILFAST), JSON lines, multi-line JSON, plain text; gzip transparently supported. Writers: CSV, JSON lines, text with save modes `error`/`overwrite`/`append`/`ignore` and partitioned output files |
| **Streaming** | Micro-batch `AbaroStreamingContext` with sources: socket text stream, directory text-file stream, queue stream, rate stream; DStream ops: `map`, `flatMap`, `filter`, `mapPartitions`, `mapValues`/`flatMapValues`, `reduceByKey`, `groupByKey`, `countByValue`, `count`, `transform`, `join`, `window`, `reduceByWindow`, `countByWindow`, `updateStateByKey`, `toDF`; sinks: `foreachRDD`, `saveAsTextFiles`, `pprint`; checkpoints and state recovery from disk |
| **Cluster mode** | Coordinator (task broker, worker registry, broadcast store) and workers with per-task process or thread execution, heartbeats, worker-loss detection and task retry, data server for remote shuffle fetches, locality-aware scheduling |
| **Operations** | CLI (`coordinator`, `worker`, `status`, `info`, `version`), `AbaroMonitor` counters and reports, `AbaroStatusTracker` job/stage info, JSON-lines event log |
| **Data types** | `void`, `tinyint`, `smallint`, `int`, `bigint`, `float`, `double`, `decimal(p,s)` (precision ≤ 38, exact math), `string`, `boolean`, `date`, `timestamp`, `array<...>`, `map<...,...>`, `struct<...>` with DDL parsing and JSON schema round-trips |

## Repository layout

```
abaro/
├── LICENSE            Apache License 2.0 (Copyright 2026 JafStudio)
├── README.md          This file
└── src/
    └── abaro.py       The whole platform: engine, APIs, protocol, CLI (~16k lines)
```

## Quick start

### Local mode

Copy `src/abaro.py` into your project (or add `src/` to `PYTHONPATH`), then:

```python
import abaro
from abaro import functions as F

session = abaro.AbaroSession.builder \
    .appName("demo") \
    .master("local[*]") \
    .getOrCreate()

sc = session.sparkContext

# --- RDD API ---
rdd = sc.parallelize([1, 2, 3, 4, 5])
print(rdd.map(lambda x: x * 2).collect())          # [2, 4, 6, 8, 10]

pairs = sc.parallelize([("a", 1), ("b", 2), ("a", 3)])
print(sorted(pairs.reduceByKey(lambda a, b: a + b).collect()))
# [('a', 4), ('b', 2)]

# --- DataFrame API ---
df = session.createDataFrame(
    [(1, "x", 2.0), (2, "y", 4.0), (3, "x", 6.0)],
    "id int, tag string, value double",
)
df.groupBy("tag").agg(
    F.count("id").alias("n"),
    F.sum("value").alias("total"),
).show()

# --- SQL ---
df.createOrReplaceTempView("t")
session.sql("SELECT tag, count(*) AS c FROM t GROUP BY tag ORDER BY tag").show()

# --- I/O ---
session.read.option("header", True).option("inferSchema", True).csv("input/")
df.write.mode("overwrite").csv("output/")

session.stop()
```

`local[N]` runs tasks in N forked processes (default engine) or N threads
(`abaro.local.execution=threads`); `local[*]` uses all CPU cores.

### Cluster mode

Abaro clusters are a coordinator plus any number of workers, all started with the
same shared-secret token. Workers must be able to reach each other's data ports
for shuffle fetches.

```bash
# 1. Start the coordinator (task broker + worker registry)
python3 abaro.py coordinator --host 0.0.0.0 --port 7800 --token secret123

# 2. Start workers on any machines
python3 abaro.py worker --coordinator 10.0.0.1:7800 --token secret123 \
    --cores 4 --spill-dir /var/spill

# 3. Inspect the cluster
python3 abaro.py status --host 10.0.0.1 --port 7800 --token secret123
```

The driver then simply points at the coordinator:

```python
import abaro

session = abaro.AbaroSession.builder \
    .appName("cluster-demo") \
    .master("cluster://10.0.0.1:7800") \
    .config("abaro.cluster.token", "secret123") \
    .getOrCreate()

# Same RDD / DataFrame / SQL code as local mode; tasks run on the workers
print(session.sparkContext.parallelize(range(1000)).sum())
session.stop()
```

Optional TLS: pass `--ssl-cert`/`--ssl-key` to the coordinator and set
`abaro.cluster.sslCA` on workers/drivers to verify it.

## Configuration reference

All settings live in `AbaroConf`. Every key can also be set through environment
variables (`ABARO_` prefix, `_` → `.`, e.g. `ABARO_WORKER_CORES=8` →
`abaro.worker.cores`), through `AbaroBuilder.config(...)`, or through the CLI
flags shown above. User-defined keys are allowed under the `abaro.user.` prefix.

| Key | Type | Default | Purpose |
| --- | --- | --- | --- |
| `abaro.app.name` | str | `Abaro` | Application name shown in monitoring |
| `abaro.master` | str | `local[*]` | `local`, `local[N]`, `local[*]`, or `cluster://host:port` |
| `abaro.local.execution` | str | `processes` | Local task engine: `processes` (fork) or `threads` |
| `abaro.default.parallelism` | int | `0` | Default partition/slot count (0 = derive from master) |
| `abaro.task.maxFailures` | int | `4` | Task attempts before a job fails |
| `abaro.task.timeoutSeconds` | float | `0` | Kill tasks running longer than this (0 = off) |
| `abaro.task.stopCheckRecords` | int | `512` | Cancellation check interval, in records |
| `abaro.driver.maxResultSizeMB` | int | `1024` | Task result size cap sent to the driver |
| `abaro.driver.maxBodySizeMB` | int | `512` | Max serialized task code payload |
| `abaro.rpc.maxMessageSizeMB` | int | `256` | RPC frame size limit |
| `abaro.rpc.connectTimeoutSeconds` | float | `10.0` | TCP connect timeout |
| `abaro.rpc.requestTimeoutSeconds` | float | `180.0` | RPC request timeout |
| `abaro.rpc.socketBacklog` | int | `128` | Listen backlog |
| `abaro.cluster.token` | str | `""` | Shared secret (required in cluster mode) |
| `abaro.cluster.requireAuth` | bool | `true` | Enforce HMAC authentication |
| `abaro.cluster.address` | str | `""` | Coordinator address for bare `cluster` master |
| `abaro.cluster.sslCert` / `sslKey` | str | `""` | Coordinator TLS certificate / key |
| `abaro.cluster.sslCA` | str | `""` | CA bundle used by workers/drivers to verify TLS |
| `abaro.cluster.advertiseHost` | str | `""` | Address workers advertise for data fetches |
| `abaro.coordinator.host` | str | `0.0.0.0` | Coordinator bind address |
| `abaro.coordinator.port` | int | `7800` | Coordinator listen port |
| `abaro.coordinator.workerTimeoutSeconds` | float | `30.0` | Heartbeat timeout before a worker is declared lost |
| `abaro.worker.id` | str | `""` | Worker identifier (generated when empty) |
| `abaro.worker.cores` | int | `0` | Worker task slots (0 = all CPU cores) |
| `abaro.worker.memoryMB` | int | `0` | Advertised memory |
| `abaro.worker.dataPort` | int | `0` | Port for shuffle block fetches (0 = ephemeral) |
| `abaro.worker.spillDir` | str | `""` | Spill/shuffle/cache directory (default: temp dir) |
| `abaro.worker.heartbeatIntervalSeconds` | float | `5.0` | Worker heartbeat period |
| `abaro.worker.taskExecution` | str | `processes` | Worker task engine: `processes` or `threads` |
| `abaro.shuffle.compress` | bool | `true` | Compress shuffle blocks |
| `abaro.shuffle.compressLevel` | int | `1` | zlib level for shuffle blocks |
| `abaro.shuffle.mapSideCombine` | bool | `true` | Map-side combining in `reduceByKey`-style ops |
| `abaro.shuffle.combineFlushMB` | float | `32.0` | Combined-map output flush threshold |
| `abaro.shuffle.sortBufferMB` | float | `64.0` | In-memory buffer before external sort/group spills |
| `abaro.storage.memoryLimitMB` | int | `0` | Cache memory cap (0 = ~50% of available, ≤ 4 GiB) |
| `abaro.storage.diskLimitMB` | int | `0` | Cache disk cap (0 = unlimited) |
| `abaro.sql.shufflePartitions` | int | `0` | Shuffle partitions for SQL ops (0 = auto) |
| `abaro.sql.autoBroadcastJoinThresholdMB` | float | `10.0` | Size under which a join side is broadcast |
| `abaro.sql.caseSensitive` | bool | `false` | Case-sensitive identifier resolution |
| `abaro.sql.strictTyping` | bool | `true` | Reject lossy/implicit value coercion in DataFrames |
| `abaro.read.inferLimitRows` | int | `10000` | Rows sampled for schema inference |
| `abaro.read.inferDates` | bool | `true` | Infer `date`/`timestamp` from strings |
| `abaro.write.driverCollect` | bool | `false` | Write files from the driver instead of executors |
| `abaro.broadcast.compress` | bool | `true` | Compress broadcast values |
| `abaro.eventLog.enabled` | bool | `false` | Write a JSON-lines event log |
| `abaro.eventLog.path` | str | `""` | Event log location (default: temp dir) |
| `abaro.streaming.batchIntervalSeconds` | float | `1.0` | Micro-batch interval |
| `abaro.streaming.checkpointDir` | str | `""` | Streaming checkpoint directory |
| `abaro.streaming.checkpointIntervalBatches` | int | `10` | Checkpoint every N batches |
| `abaro.streaming.maxBatchFailures` | int | `2` | Consecutive batch failures before a query fails |
| `abaro.streaming.gracefulStopTimeoutSeconds` | float | `30.0` | Graceful shutdown wait |
| `abaro.tmp.root` | str | `""` | Root for block stores and temp files |

## Architecture

Abaro is organized as layers, all inside `abaro.py`:

```
 APIs        AbaroSession / AbaroContext / AbaroRDD / AbaroDataFrame / AbaroColumn /
             AbaroFunctions / AbaroReader / AbaroWriter / AbaroCatalog / UDFs / streaming
 SQL         lexer → parser → logical plan → analyzer → optimizer → physical planner
 Execution   DAG scheduler, stage/task records, fork & thread executors,
             execution tickets, retry & cancellation, accumulators, broadcasts
 Shuffle     partitioners (hash / range / custom / sort), external sorter & grouper
             with disk spilling, map-side combine, block manifests
 Storage     block manager (memory + disk cache, LRU eviction, size limits),
             block file format (zlib + CRC32 trailer), atomic writes
 Transport   binary wire format (tagged varint records), function serializer
             (marshal + closure/global capture), RPC protocol (framed, CRC-checked,
             HMAC challenge–response, optional TLS), coordinator, workers,
             data server for peer-to-peer shuffle fetches
```

Execution flow of an action (e.g. `collect()`):

1. The DAG scheduler walks the RDD dependency graph and cuts it into **stages**
   at shuffle boundaries (`AbaroShuffleDependency`), producing *shuffle map*
   stages and a final *result* stage.
2. Each stage's compute function, action, combiner, and partitioner are packaged
   into an `AbaroStageBody`, serialized with the function serializer (which also
   captures referenced globals, closures, broadcasts, and accumulators), and
   submitted to a scheduler backend.
3. In local mode the backend dispatches tasks to a fork or thread executor; in
   cluster mode it sends the stage to the coordinator, which schedules tasks onto
   workers that have the body cached, preferring data locality.
4. Each task reads its input blocks (in-memory, local files, or remote worker
   fetches), optionally writes shuffle output blocks with map-side combining,
   optionally materializes a cache entry, and returns a size-capped result plus
   metrics and accumulator updates.
5. Failed tasks are retried up to `abaro.task.maxFailures`; lost shuffle data
   triggers map-stage recomputation, and a lost worker's tasks are rescheduled.

SQL queries go through the same machinery: the parsed statement becomes a logical
plan, the analyzer resolves columns and types against schemas (with implicit
casts and numeric widening), the optimizer rewrites it, and the physical planner
maps every node onto RDD transformations — joins choose between broadcast,
shuffle (co-group), or nested-loop strategies based on size estimates.

## Monitoring and tooling

- **CLI**: `python3 abaro.py {coordinator|worker|status|info|version}` — start
  cluster daemons, print cluster status (workers, slots, task counters), or
  local system info. `python3 abaro.py --help` shows all flags.
- **`session.monitor`** exposes live counters (jobs/stages/tasks submitted,
  succeeded, failed, cancelled, records and shuffle bytes), recent task records,
  worker snapshots, and a human-readable `report()`.
- **`session.statusTracker`** provides `getActiveJobIds()`, `getJobInfo(id)`,
  `getStageInfo(id)`, `getJobIdsForGroup(group)`.
- **Event log**: enable `abaro.eventLog.enabled` to get a JSON-lines trail of
  job/stage/task/shuffle events for post-mortems.
- **`df.explain()`** prints the optimized (and optionally analyzed) logical plan
  plus the physical RDD lineage; `EXPLAIN SELECT ...` does the same from SQL.

## Compatibility notes and limitations

Abaro is API-compatible with Spark in spirit, not a drop-in replacement. Things
worth knowing:

- **Not implemented**: window functions (`OVER`/`PARTITION BY` are reserved
  keywords but unsupported), Parquet/ORC/Avro/JSON-with-schema files, catalog
  persistence (temp views live in the session only), structured streaming
  (the streaming API is DStream/micro-batch style), and the Scala/R APIs.
- The Python function transport serializes plain functions and lambdas via
  `marshal`, including their captured globals and closures. Classes must live in
  an importable module on every worker; bound methods and C functions must be
  wrapped in a plain function.
- Shuffle and cache data assume a shared-nothing layout: each node spills to its
  local `spillDir`, and workers fetch blocks from each other directly, so all
  cluster members need mutual network reachability.
- Wire-serializable values are: `None`, `bool`, `int`, `float`, `str`, `bytes`,
  `bytearray`, `list`, `tuple`, `set`, `frozenset`, `dict`, `datetime`,
  `date`, `time`, and `Decimal`. Everything else must be converted before it
  crosses a task boundary.
- Decimal precision is capped at 38 digits; comparisons follow SQL three-valued
  logic with `NULL` propagation.

## Security notes

- Always run production clusters with a token (`abaro.cluster.token`) and
  `requireAuth` enabled: authentication is a mutual HMAC-SHA256
  challenge–response, and both sides verify each other.
- TLS is optional; when the coordinator has a certificate and clients set
  `abaro.cluster.sslCA`, all RPC links (including peer shuffle fetches) run over
  TLS 1.2+.
- `--no-auth` and `CERT_NONE` modes exist for local experimentation only —
  do not use them on shared networks.
- RPC frames carry CRC32 integrity checks; block files are validated on read.

## Project details

- **Version**: 1.0.0 (`abaro.__version__`)
- **Size**: one module, ~16,000 lines, ~192 top-level classes, ~230 top-level
  functions, 81 public exports (`abaro.__all__`)
- **Runtime**: CPython 3.10+ (developed against 3.12); no external dependencies
- **Author / copyright**: JafStudio, 2026

## License

Released under the [Apache License 2.0](LICENSE).

```
Copyright 2026 JafStudio

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
```
