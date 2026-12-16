/*
LoadHound — Relentless load testing tool for SQL databases.
Copyright © 2025 Toichuev Ulukbek t.ulukbek01@gmail.com

Licensed under the MIT License.
*/

package main

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

type cliDriver struct{}
type cliConn struct{ failedOnce bool }

var cliOpens atomic.Int64

func (cliDriver) Open(string) (driver.Conn, error)  { cliOpens.Add(1); return &cliConn{}, nil }
func (cliConn) Close() error                        { return nil }
func (cliConn) Begin() (driver.Tx, error)           { return nil, errors.New("unexpected transaction") }
func (cliConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unexpected prepare") }
func (c *cliConn) ExecContext(ctx context.Context, query string, _ []driver.NamedValue) (driver.Result, error) {
	if query == "DELETE FROM timeout_all" || (query == "DELETE FROM timeout_once" && !c.failedOnce) {
		c.failedOnce = true
		if _, ok := ctx.Deadline(); !ok {
			return nil, errors.New("missing query deadline")
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if query == "DELETE FROM failing" || (query == "DELETE FROM partial" && !c.failedOnce) {
		c.failedOnce = true
		return nil, errors.New("synthetic failure")
	}
	return driver.RowsAffected(1), nil
}

var registerCLI sync.Once

func TestCLI(t *testing.T) {
	registerCLI.Do(func() { sql.Register("cli-test", cliDriver{}) })
	require.Equal(t, "v0.2.1", version)
	require.NoError(t, run(nil))
	require.NoError(t, run([]string{"-version"}))
	require.NoError(t, run([]string{"-h"}))
	require.Error(t, run([]string{"unexpected"}))
	require.Error(t, run([]string{"-run", filepath.Join(t.TempDir(), "missing.toml")}))
	path := filepath.Join(t.TempDir(), "load.toml")
	for _, tc := range []struct {
		table string
		fail  bool
	}{{"ok", false}, {"failing", true}} {
		cfg := fmt.Sprintf(`[db]
driver="cli-test"
dsn="local"
[[workflow.scenarios]]
threads=1
iterations=2
[workflow.scenarios.statement]
query="DELETE FROM %s"
[output.report]
to_console=true
`, tc.table)
		require.NoError(t, os.WriteFile(path, []byte(cfg), 0600))
		err := run([]string{"-run", path})
		if tc.fail {
			require.ErrorContains(t, err, "all 2 queries failed")
		} else {
			require.NoError(t, err)
		}
	}
}
