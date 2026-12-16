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

*Either `iterations` or `duration` must be specified, but not both.

With `ramp_up`, the first thread starts at `ramp_up / threads` and the last at `ramp_up` if time permits. No new workers are needed once the deadline is reached. Leave time after the ramp for the full load. Without a ramp, all threads start immediately.

Each thread waits for the previous query to finish. If a query takes 200 ms and `pacing = "1s"`, the next start is around 800 ms later. There is no pacing delay after the last iteration.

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
  1. "smoke"  threads=2  iterations=5 per thread  planned_attempts=10  pacing=100ms  ramp_up=0s  operation=query  prepared=false
```

`planned_attempts` is the number of threads multiplied by the iterations per
thread. A duration-based scenario shows its time limit instead. The plan lists
each scenario in file order and omits the DSN, SQL and generator arguments.

Both commands use the same local checks for TOML keys, required fields, driver
name, pool settings, scheduling, log level, SQL source, statement type and
generator arguments. Relative SQL paths resolve from the TOML directory.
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
Filenames use UTC digits without colons and an exclusive suffix. LoadHound omits the
configured DSN and SQL text from the report and log fields. Check database error
messages for sensitive values before sharing results.

- `threads_total` counts launched workers. `threads` in the configuration is the requested count.
- `qps` includes successful and failed attempts over the actual scenario duration, including ramp-up and pacing.
- Latency includes waiting for a connection and reading and closing the result set. It excludes argument generation and pacing. Per-worker t-digests are merged to estimate p50, p90 and p95 across all attempts. Min and max are tracked directly.
- `affected_rows` counts rows read for row-returning statements and affected rows for other statements.
- With no samples, latency fields are `null` in JSON and `N/A` in the console.
- `top_errors` lists up to five errors in descending frequency, sorted by text on ties. `top_error_counts` contains their frequencies.

The following example shows the `report` object for a completed scenario.

```json
{
  "status": "completed",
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
  "affected_rows": 90,
  "err_total": 0,
  "top_errors": [],
  "top_error_counts": {}
}
```

### Exit status

| Scenario status | Meaning | CLI outcome |
|---|---|---|
| `completed` | All queries succeeded | Success |
| `completed_with_errors` | Some queries succeeded and some failed | Success with errors in the report |
| `failed` | Every query failed | Nonzero |
| `empty` | No queries ran | Nonzero |
| `canceled` | The run was interrupted | Nonzero |

Query errors do not stop other scenarios. A single failed, empty or canceled
scenario makes the whole command exit with code 1 after reporting. Cancellation
stops new starts, interrupts pacing, waits for running workers and produces a
partial report if enabled. Configuration, connection and output failures also
return a nonzero exit code.

## Tests

```bash
go test ./...
go test -race -coverprofile=cover.out ./...
go tool cover -func=cover.out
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
