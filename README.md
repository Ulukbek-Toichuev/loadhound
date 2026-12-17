# LoadHound

![Go Version](https://img.shields.io/badge/Go-1.23.0+-brightgreen)
![License](https://img.shields.io/badge/license-MIT-blue.svg)
![Status](https://img.shields.io/badge/status-stable-green)
![CI](https://github.com/Ulukbek-Toichuev/loadhound/actions/workflows/go.yml/badge.svg)
![coverage](https://raw.githubusercontent.com/Ulukbek-Toichuev/loadhound/badges/.badges/main/coverage.svg)

LoadHound runs concurrent SQL scenarios against PostgreSQL and MySQL. It
measures latency and errors, writes JSON reports and returns an exit code
that CI can use to enforce performance limits.

[Quick Start](#quick-start) · [Installation](#installation) · [Upgrade](#upgrading-from-v021) · [Configuration](#configuration-reference) · [Usage](#usage) · [Report](#report) · [Exit status](#exit-status) · [Tests](#tests)

## Quick Start

Build from the project root with Go 1.23.0 or later, or unpack a
[release archive](https://github.com/Ulukbek-Toichuev/loadhound/releases).
Use `-version` to check that you have v0.3.0 before trying the new flags.

```bash
go build -o loadhound .
./loadhound -version
./loadhound -validate examples/postgres.toml
./loadhound -validate examples/mysql.toml
```

On Windows, build with `go build -o loadhound.exe .` and use
`.\loadhound.exe` in place of `./loadhound`. With a prebuilt binary, skip
the build command.

For a first run, save this as `smoke.toml` and set the DSN for a local test
database. It makes ten read-only attempts and needs no tables.

```toml
[db]
driver = "postgres"
dsn = "postgres://localhost/loadhound?sslmode=disable"

[[workflow.scenarios]]
name = "smoke"
iterations = 5
threads = 2
pacing = "100ms"

[workflow.scenarios.statement]
query = "SELECT 1"

[output.report]
to_console = true
```

```bash
./loadhound -validate smoke.toml
./loadhound -run smoke.toml
```

### Try the CI examples

Copy [postgres.toml](examples/postgres.toml) or [mysql.toml](examples/mysql.toml)
to a private file. Edit its `dsn` for your test database. Keep credentials out
of source control. Both examples use a shared pool for two concurrent reads.
The first runs `SELECT 1` ten times. The second sends 100 prepared queries
with generated integers. Adjust the illustrative 250 ms p95 and 750 ms p99
limits to your workload.

```bash
# After editing the copy, run these as two steps in CI.
./loadhound -validate local.toml
./loadhound -run local.toml
```

Run the compiled binary directly so CI receives its [exit status](#exit-status).
`go run` can report a child process's code `2` as code `1`.
The examples print a summary and save a JSON report in the working directory.
See a [complete report from the MySQL example](examples/report.json).

## Installation

### Using Go Install

This installs the latest published tag. Build from source to test changes on `main`.

```bash
go install github.com/Ulukbek-Toichuev/loadhound@latest
```

### From Source

```bash
git clone https://github.com/Ulukbek-Toichuev/loadhound.git
cd loadhound
go build -o loadhound .
```

### Binary Releases

Choose an archive from the [releases page](https://github.com/Ulukbek-Toichuev/loadhound/releases).
Verify its SHA-256 against the release checksum file before extracting it.
Each archive includes the CLI, license, README, three TOML examples and a sample JSON report.

| System | Architectures in archive names | Format |
|---|---|---|
| Linux | x86_64, arm64, i386 | tar.gz |
| macOS (Darwin) | x86_64, arm64 | tar.gz |
| Windows | x86_64, arm64, i386 | zip |

## Upgrading from v0.2.1

1. Keep your existing TOML and run `./loadhound -validate local.toml` from
   v0.3.0. Resolve any local errors before connecting. The original
   [table-based example](simple-test-example.toml) still works with its
   PostgreSQL table and DSN.
2. Update strict JSON readers to accept additional fields. Treat a missing
   `schema_version` as a legacy report. Schema `1` adds numeric measurements,
   successful-query latency, timeout counts, pool waits and threshold results.
   Existing string metrics are retained.
3. Add `query_timeout` and `[workflow.scenarios.thresholds]` per scenario as
   needed. Both are optional. Without thresholds a partially successful run
   retains the old exit behavior. In CI, distinguish a performance failure
   (code `2`) from a run error (code `1`).

To roll back, remove both new settings, including the entire thresholds table.
Use the v0.2.1 `-run` command directly. Its parser rejects unknown fields and
its CLI has no `-validate` flag.

## Configuration Reference

Unknown keys and negative counts or durations are rejected. Relative `path_to_query` paths resolve from the directory containing the TOML file.

### Database Configuration (`[db]`)

| Field | Type | Required | Description | Example |
|-------|------|----------|-------------|---------|
| `driver` | string | Yes | Database driver type | `"postgres"`, `"mysql"` |
| `dsn` | string | Yes | Database connection string | `"postgres://user:pass@host:port/db?sslmode=disable"` |

#### Connection Pool Configuration (`[db.conn_pool]`)

| Field | Type | Required | Description | Default | Example |
|-------|------|----------|-------------|---------|---------|
| `max_open_connections` | int | No | Maximum number of open connections to the database | Database driver default | `10` |
| `max_idle_connections` | int | No | Maximum number of idle connections in the pool | Database driver default | `5` |
| `conn_max_idle_time` | duration | No | Maximum time a connection can remain idle | Database driver default | `"30m"` |
| `conn_max_life_time` | duration | No | Maximum lifetime of a connection | Database driver default | `"1h"` |

All scenarios run concurrently using one connection pool. Setting `max_idle_connections = 0` explicitly disables idle connections. Older files using `conn_max_lifetime` are accepted. Specify only one spelling.

### Workflow Configuration (`[workflow]`)

#### Scenarios (`[[workflow.scenarios]]`)

| Field | Type | Required | Description | Constraints | Example |
|-------|------|----------|-------------|-------------|---------|
| `name` | string | No | Human-readable scenario name | - | `"select_scenario"` |
| `iterations` | int | No* | Number of iterations per thread | Must be > 0 if duration not set | `100` |
| `duration` | duration | No* | Total runtime for the scenario | Mutually exclusive with iterations | `"30s"`, `"5m"` |
| `threads` | int | Yes | Number of concurrent threads | Must be >= 1 | `4` |
| `pacing` | duration | No | Minimum interval between starts on one thread | Cannot exceed duration | `"1s"`, `"500ms"` |
| `ramp_up` | duration | No | Time to start all threads | Included in duration | `"10s"` |
| `query_timeout` | duration | No | Client-side limit for each SQL attempt | Non-negative, defaults to `"0s"` (disabled) | `"250ms"`, `"2s"` |

*Either `iterations` or `duration` must be specified, but not both.

With `ramp_up`, the first thread starts at `ramp_up / threads` and the last at `ramp_up` if time permits. No new workers are needed once the deadline is reached. Leave time after the ramp for the full load. Without a ramp, all threads start immediately.

Each thread waits for the previous query to finish. If a query takes 200 ms and `pacing = "1s"`, the next start is around 800 ms later. There is no pacing delay after the last iteration.

#### Per-query timeout

Set `query_timeout` on `[[workflow.scenarios]]`. Each attempt gets a fresh
deadline after argument generation. The limit covers waiting for a pooled
connection, executing SQL, reading rows and closing the result set. It applies
to direct and prepared statements. Preparation, ramp-up and pacing are outside
the limit. Omit the field or set it to `"0s"` to keep the previous behavior.
Remove the field before running the same file with v0.2.1.

A timed-out attempt counts once toward `queries_total`, `err_total` and
`report.metrics.timeouts_total`. It contributes to all-attempt latency. The
worker proceeds to the next scheduled iteration while the scenario is active.
LoadHound does not retry the interrupted statement.

The earliest deadline wins. The scenario takes precedence on a tie. If its
`duration` expires first or the run is canceled, an interrupted query counts
as an error without increasing `timeouts_total`. A timeout reported independently
by the driver or database is also an ordinary query error. A successful return
stays successful.

Cancellation depends on driver support. A call can take longer than its limit
to return, and a timeout does not guarantee that a write was rolled back.
Check the database state before repeating a write.

#### Performance thresholds for CI

Add `[workflow.scenarios.thresholds]` to each scenario that needs performance
checks. All four limits are optional. This example expects 1,000 attempts,
allows up to 10 failures and checks latency on the successful attempts.

```toml
[[workflow.scenarios]]
name = "read"
threads = 4
iterations = 250
query_timeout = "2s"

[workflow.scenarios.statement]
query = "SELECT 1"

[workflow.scenarios.thresholds]
max_failed_rate_pct = 1.0
max_success_p95 = "250ms"
max_success_p99 = "750ms"
min_successful = 950
```

| Field | Pass condition | Allowed value |
|---|---|---|
| `max_failed_rate_pct` | Failed attempts divided by all attempts, in percent, stays at or below the limit | Finite number from 0 to 100 inclusive. Zero rejects any failure |
| `max_success_p95` | p95 of successful attempts stays at or below the limit | Positive duration |
| `max_success_p99` | p99 of successful attempts stays at or below the limit | Positive duration |
| `min_successful` | Successful attempts reach or exceed the minimum | Positive integer, at most `threads × iterations` in iteration mode |

Use quoted durations with explicit units, such as `"250ms"`. LoadHound
interprets a bare integer as nanoseconds.

LoadHound evaluates every configured limit after all workers finish. It compares
the original measurements before display rounding. A single failure among
30,000 attempts fails a zero-percent limit even when the report displays
`0.00%`. Timeouts count as failures. For small samples, combine a percentile
limit with `min_successful` to require enough successful responses.

Omitting a field disables that check. An empty table is equivalent to omitting
the section. Remove the section before using a configuration with v0.2.1.

#### Statement Configuration (`[workflow.scenarios.statement]`)

| Field | Type | Required | Description | Constraints | Example |
|-------|------|----------|-------------|-------------|---------|
| `name` | string | No | Optional label for the statement | - | `"select_users"` |
| `query` | string | No* | SQL query to execute | Mutually exclusive with path_to_query | `"SELECT * FROM users WHERE id = $1"` |
| `path_to_query` | string | No* | Path to file containing the SQL query | Mutually exclusive with query | `"queries/select.sql"` |
| `args` | string | No | Parameters for prepared statements using built-in functions | - | `"randBool, randIntRange 1 100"` |

*Either `query` or `path_to_query` must be specified, but not both.

### Output Configuration (`[output]`)

#### Report Configuration (`[output.report]`)

| Field | Type | Required | Description | Default | Example |
|-------|------|----------|-------------|---------|---------|
| `to_file` | bool | No | Save report to JSON file | `false` | `true` |
| `to_console` | bool | No | Print report to console | `false` | `true` |

#### Log Configuration (`[output.log]`)

| Field | Type | Required | Description | Valid Values | Default | Example |
|-------|------|----------|-------------|--------------|---------|---------|
| `level` | string | No | Logging level | `"trace"`, `"debug"`, `"info"`, `"warn"`, `"error"`, `"fatal"`, `"panic"` | `"info"` | `"debug"` |
| `to_file` | bool | No | Save logs to file | - | `false` | `true` |
| `to_console` | bool | No | Print logs to console | - | `false` | `true` |

### Duration Format

Duration values use Go's duration format.

- `"300ms"` - 300 milliseconds
- `"1.5s"` - 1.5 seconds
- `"2m"` - 2 minutes
- `"1h30m"` - 1 hour 30 minutes

### Running the original table example

The [v0.2.1 configuration](simple-test-example.toml) exercises pacing,
duration and prepared statements. It expects a table with two columns.
If needed, create it once in a disposable test database.

```sql
CREATE TABLE loadhound_table (rand_bool BOOLEAN, rand_int INTEGER);
```

Set the DSN in a copy and run it with `-run`. For MySQL, change `driver`
to `"mysql"`, use the MySQL DSN format and replace `$1` and `$2` with `?`.
The original file uses PostgreSQL syntax. The [Quick Start](#quick-start)
examples work without creating any objects.

## Usage

### CLI Flags

| Flag | Description |
| -----|------------ |
| `-validate <file.toml>` | Check the configuration offline and print the execution plan |
| `-run <file.toml>` | Validate the configuration and run the test |
| `-version` | Print LoadHound version |

### Offline validation

Run `./loadhound -validate smoke.toml` to inspect the Quick Start example.

```text
Configuration valid (offline)
Driver: postgres
Scenarios: 1
  1. "smoke"  threads=2  iterations=5 per thread  planned_attempts=10  pacing=100ms  ramp_up=0s  query_timeout=0s  operation=query  prepared=false
```

`planned_attempts` is the number of threads multiplied by the iterations per
thread. A duration-based scenario shows its time limit instead. The plan lists
each scenario in file order and omits the DSN, SQL and generator arguments.

Both commands use the same local checks for TOML keys, required fields, driver
name, pool settings, scheduling, query timeout, performance thresholds, log
level, SQL source, statement type and generator arguments. Relative SQL paths
resolve from the TOML directory.
`-validate` returns 0 on success and 1 on error. It never connects to the
database or creates report or log files, even when file output is enabled.

Use `-validate` and `-run` separately. Each invocation reads the current files.
Only a real run can confirm connectivity, credentials, server-side SQL syntax,
placeholder binding, permissions and database objects.

### Built-in parameter functions

| Function | Description | Return type |
| ---------|-------------|------------- |
| `randBool` | Returns `true` or `false` | `bool` |
| `randIntRange(a, b)` | Random integer from a (inclusive) to b (exclusive) | `int` |
| `randFloat64InRange(a, b)` | Random float in range | `float64` |
| `randUUID` | Random UUID string | `string` |
| `randStrRange(a, b)` | Random string with length between a and b inclusive | `string` |
| `getTimestampNow` | Local time with six fractional digits | `string` |

The TOML syntax uses spaces between arguments and commas between generators,
for example `args = "randBool, randIntRange 100 1000"`. Use PostgreSQL placeholders
such as `$1` and `$2`, or `?` for MySQL. A non-empty `args` prepares the statement
before the scenario starts. `randStringInRange` is an alias for `randStrRange`.

### Logs

Console logs go to standard error. File logs use one JSON object per line.
The default log level is `info` when a destination is enabled. Each run creates
a new `loadhound_<UTC timestamp>_<suffix>.log` in the working directory.

### Report

Each scenario has a result at `workflow.scenarios[i].report`. File output creates
a new `loadhound_report_<UTC timestamp>_<suffix>.json` in the working directory.
The filename combines a UTC timestamp without colons and a unique suffix.

The root contains `schema_version` (integer `1`), `loadhound_version` (the same
string as `-version`), `db`, `workflow`, `output` and `pool`. Reports from v0.2.1
have no schema version. Existing keys retain their types and meanings. Readers
that reject unknown fields need to allow the additions.

The shared pool is measured once, from the end of statement preparation until
all scenarios finish. `pool.wait_count` counts waits for a connection and
`pool.wait_duration_ms` sums time spent waiting across workers. Concurrent
waits can add up to more than the elapsed run time.

- `stop_reason` records whether the scenario reached its iteration limit (`iterations`), reached its time limit (`duration`) or was interrupted (`canceled`). The outcome is recorded separately in `status`.
- `threads_total` counts launched workers. The configured `threads` is the requested count.
- `metrics.duration_ms` includes ramp-up and pacing. `metrics.qps` divides all attempts, including failures, by elapsed seconds. The original `qps` is still a string rounded to two decimals.
- `metrics.failed_rate_pct` and `metrics.success_rate_pct` are percentages from 0 to 100. Both are `null` when no queries ran. `metrics.successful_total` counts successful attempts.
- `metrics.timeouts_total` counts errors caused by the per-query limit. When enabled, the configured duration appears at `workflow.scenarios[i].query_timeout`.
- `metrics.latency_all_ms` includes failures. `metrics.latency_success_ms` excludes them. Both include connection waits, execution, reading and closing rows, and exclude argument generation and pacing.
- Each distribution has a sample count, exact min and max, and p50, p90, p95 and p99 estimated from merged worker t-digests. With few samples a single query can strongly influence p99. The string fields such as `p99_resp_time` describe all attempts.
- Numeric durations use milliseconds and preserve fractional values. An empty distribution has `count: 0` and `null` timings (`N/A` in the console). A measured zero is `0`.
- `metrics.rows_read` includes rows from `RETURNING` and rows read before a later error. `metrics.rows_affected` counts changes reported by `Exec`. The legacy `affected_rows` is their sum.
- `top_errors` lists up to five errors in descending frequency, sorted by text on ties. `top_error_counts` contains their frequencies.

LoadHound omits the DSN, SQL text and generated parameter values from structured
report and log fields. It masks verbatim echoes of these inputs in query errors.
Drivers can still return fragments or reformatted values. Review messages before
sharing results.

Each scenario's `report.thresholds` records a status independent of the SQL
outcome. The `checks` array follows the order in the threshold table. Each
entry includes `name`, `limit`, `actual`, `unit` (`pct`, `ms` or `count`) and
`passed`. With no limits the status is `not_configured` and the array is empty.
Otherwise completed scenarios receive `passed` or `failed`. For a failed,
empty or canceled scenario, the status is `not_evaluated`, each `passed` is
`null` and the report retains any available measurements.

The [sample JSON](examples/report.json) was produced by running the MySQL
example on a local database. Its timings illustrate the format. To list
only failed checks with their measured values and limits, run this command
with `jq` and the path to a report.

```bash
jq '.workflow.scenarios | to_entries[] |
    . as $s | .value.report.thresholds.checks[] | select(.passed == false) |
    {scenario: ($s.key + 1), name: $s.value.name, check: .name, actual, limit, unit}' report.json
```

### Exit status

| Code | Meaning |
|---|---|
| `0` | Validation succeeded, or all scenarios completed and all configured checks passed |
| `1` | Configuration, connection, preparation, output or cleanup failed, or a scenario was `failed`, `empty` or `canceled` |
| `2` | At least one performance threshold failed and no condition for code `1` occurred |

A scenario is `completed` when every attempt succeeds and `completed_with_errors`
when only some succeed. Both can pass CI. A scenario is `failed` if every
attempt fails, `empty` if no queries ran, and `canceled` if interrupted.

The CLI reports each violation to stderr with the scenario index and name,
actual value, limit and sample counts, even when reports and logs are disabled.
For example, with the 1% limit above, 11 failures in 1,000 attempts yield
code `2`. Removing the thresholds restores code `0` for the same partial failure.

Query errors do not stop other scenarios. Cancellation stops new starts,
interrupts pacing and waits for running workers. LoadHound writes available
results when reporting is enabled. If reporting or cleanup fails alongside
a threshold violation, the CLI reports both and returns `1`.

### Troubleshooting

| Symptom | What to check |
|---|---|
| `-validate` succeeds but `-run` fails | Verify the DSN, permissions, table names and placeholders. Validation works offline. |
| Code `2` with `failed_rate: 0.00%` | Inspect `err_total` and `metrics.failed_rate_pct`. Rounding can hide a nonzero failure rate. |
| `not_evaluated` and code `1` | Check `status`, `stop_reason` and `top_errors`. Failed, empty or canceled runs cannot pass configured checks. |
| A slow query has no timeout count | Check the scenario deadline, server errors and `query_timeout`. Only a query's own client-side deadline increments the counter. |
| Extra errors near the end of a timed run | A scenario deadline may interrupt in-flight queries. For a fixed error budget, use an iteration count. |

## Tests

```bash
go test -count=1 ./...
go vet -tags=release ./...
go test -race -count=3 -shuffle=on -coverprofile=cover.out ./...
go tool cover -func=cover.out
go test -run '^$' -bench 'Benchmark(Metric|QueryTimeout)' -benchmem -count=5 ./internal
```

The race detector needs cgo and a compatible C compiler. The regular tests
use an in-memory SQL driver. Set `LOADHOUND_TEST_POSTGRES_DSN` or
`LOADHOUND_TEST_MYSQL_DSN` for a disposable database that allows temporary
tables. The corresponding integration tests skip locally when the DSN is
absent. CI requires both PostgreSQL 16 and MySQL 8.4, including direct and
prepared queries, timeout recovery and the compiled CLI's exit codes.

```bash
go test -race -count=1 -v -run '^Test(Database|CLI)Integration$' ./...
```

### Release rehearsal

In a clean checkout with an unused `dist/` directory, run the same snapshot
checks as CI with GoReleaser v2.20.6. They create no Git tags or releases.

```bash
goreleaser check
GORELEASER_CURRENT_TAG="$(go run . -version)" goreleaser release --snapshot
go test -count=1 -tags=release -run '^TestReleaseArchives$' -v .
```

The release test checks the version, SHA-256 manifest, binary build settings
and example files for all eight archives.

## Supported Databases

| Database | Driver |
|---|---|
| MySQL | github.com/go-sql-driver/mysql |
| PostgreSQL | github.com/lib/pq |

## License

LoadHound is licensed under the [MIT License](LICENSE).
