# LoadHound

![Go Version](https://img.shields.io/badge/Go-1.23.0+-brightgreen)
![License](https://img.shields.io/badge/license-MIT-blue.svg)
![Status](https://img.shields.io/badge/status-stable-green)
![CI](https://github.com/Ulukbek-Toichuev/loadhound/actions/workflows/go.yml/badge.svg)
![coverage](https://raw.githubusercontent.com/Ulukbek-Toichuev/loadhound/badges/.badges/main/coverage.svg)

> A fast, lightweight CLI tool for load testing SQL databases with flexible configuration and built-in random data generators.

## Quick Start

With Go 1.23.0 or later, run the checked-out version from the project root.
Save this as `smoke.toml` and set the DSN for your PostgreSQL test database.
The query works without creating tables.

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

Check the configuration offline, then run it against your test database.

```bash
go run . -validate smoke.toml
go run . -run smoke.toml
```

A complete run makes ten attempts. The [longer example](simple-test-example.toml) uses
a table named `loadhound_table` with `rand_bool` and `rand_int` columns.

## Table of Contents

- [Description](#description)
- [Features](#features)
- [Example Scenario](#example-scenario)
- [Usage](#usage)
- [Supported Databases](#supported-databases)
- [License](#license)

## Description

**LoadHound** is a fast, lightweight CLI tool for load testing SQL-based databases.

## Features

- **Easy Configuration**: Write test scenarios in human-readable TOML format
- **Built-in Data Generators**: Generate realistic test data with built-in random functions
- **Multi-Database Support**: PostgreSQL and MySQL support out of the box
- **Flexible Load Patterns**: Configure duration, threads, pacing, and ramp-up strategies
- **Prepared Statements**: Optimized performance with parameterized queries
- **Connection Pooling**: Adjustable connection pool settings for optimal resource usage
- **Comprehensive Reporting**: Console and file output with detailed metrics
- **Configurable Logging**: Multiple log levels with file and console output options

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

On Windows, use `go build -o loadhound.exe .` and `.\loadhound.exe -run smoke.toml`.

### Binary Releases

Download pre-compiled binaries from the [releases page](https://github.com/Ulukbek-Toichuev/loadhound/releases).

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

Duration values use Go's duration format:

- `"300ms"` - 300 milliseconds
- `"1.5s"` - 1.5 seconds  
- `"2m"` - 2 minutes
- `"1h30m"` - 1 hour 30 minutes

## Example Scenario

```toml
[db]
driver="postgres"
dsn="postgres://localhost:5432/loadhound_db?sslmode=disable"

# [db.conn_pool]
# max_open_connections=2
# max_idle_connections=2
# conn_max_idle_time="1m"
# conn_max_life_time="1m"

[workflow]

[[workflow.scenarios]]
name="select_scenario"
duration="20s"
threads=4
pacing="1s"
query_timeout="250ms"

[workflow.scenarios.statement]
name="select"
query="select * from loadhound_table lt where lt.rand_bool = $1 and lt.rand_int = $2;"
# path_to_query="query.sql"
args="randBool, randIntRange 100 1000"

[output.report]
to_file=true
to_console=true

[output.log]
to_file= true
to_console=true
level="info"
```

## Usage

### CLI Flags

| Flag | Description |
| -----|------------ |
| `-validate <file.toml>` | Check the configuration offline and print the execution plan |
| `-run <file.toml>` | Validate the configuration and run the test |
| `-version` | Print LoadHound version |

### Offline validation

Build from source to try the new `-validate` flag during v0.3.0 development.
Run `loadhound -validate smoke.toml` to inspect the Quick Start example.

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

The following example shows the `report` object for a completed scenario.

```json
{
  "status": "completed",
  "stop_reason": "iterations",
  "scenario_duration": "15s",
  "threads_total": 2,
  "iterations_total": 30,
  "queries_total": 30,
  "qps": "2.00",
  "min_resp_time": "1ms",
  "max_resp_time": "9ms",
  "success_rate": "100.00%",
  "failed_rate": "0.00%",
  "p50_resp_time": "3ms",
  "p90_resp_time": "5ms",
  "p95_resp_time": "8ms",
  "p99_resp_time": "8.71ms",
  "affected_rows": 90,
  "err_total": 0,
  "top_errors": [],
  "top_error_counts": {},
  "thresholds": {
    "status": "passed",
    "checks": [
      { "name": "max_failed_rate_pct", "limit": 0, "actual": 0, "unit": "pct", "passed": true },
      { "name": "max_success_p95", "limit": 10, "actual": 8, "unit": "ms", "passed": true },
      { "name": "max_success_p99", "limit": 12, "actual": 8.71, "unit": "ms", "passed": true },
      { "name": "min_successful", "limit": 30, "actual": 30, "unit": "count", "passed": true }
    ]
  },
  "metrics": {
    "duration_ms": 15000,
    "qps": 2,
    "success_rate_pct": 100,
    "failed_rate_pct": 0,
    "successful_total": 30,
    "timeouts_total": 0,
    "rows_read": 90,
    "rows_affected": 0,
    "latency_all_ms": {
      "count": 30, "min": 1, "max": 9, "p50": 3, "p90": 5, "p95": 8, "p99": 8.71
    },
    "latency_success_ms": {
      "count": 30, "min": 1, "max": 9, "p50": 3, "p90": 5, "p95": 8, "p99": 8.71
    }
  }
}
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

## Tests

```bash
go test ./...
go test -race -coverprofile=cover.out ./...
go tool cover -func=cover.out
go test -run '^$' -bench 'Benchmark(Metric|QueryTimeout)' -benchmem -count=5 ./internal
```

The race detector needs cgo and a compatible C compiler. The regular tests
use an in-memory SQL driver. To run `TestDatabaseIntegration`, set
`LOADHOUND_TEST_POSTGRES_DSN` or `LOADHOUND_TEST_MYSQL_DSN` for a disposable test
database that allows temporary tables. CI supplies both database services.

## Supported Databases

| Databases | Driver |
| ----------|----------- |
| MySQL | github.com/go-sql-driver/mysql |
| PostgreSQL | github.com/lib/pq |

## License

LoadHound is licensed under the [MIT License](LICENSE).
