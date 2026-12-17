/*
LoadHound — Relentless load testing tool for SQL databases.
Copyright © 2025 Toichuev Ulukbek t.ulukbek01@gmail.com

Licensed under the MIT License.
*/

package internal

import (
	"fmt"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGetArgs(t *testing.T) {
	tests := []struct {
		name       string
		generators []GeneratorFunc
		wantLen    int
		validate   func(t *testing.T, args []any)
	}{
		{
			name:       "empty generators",
			generators: []GeneratorFunc{},
			wantLen:    0,
			validate: func(t *testing.T, args []any) {
				assert.Empty(t, args)
			},
		},
		{
			name: "single generator - bool",
			generators: []GeneratorFunc{
				func() any { return true },
			},
			wantLen: 1,
			validate: func(t *testing.T, args []any) {
				assert.Equal(t, true, args[0])
			},
		},
		{
			name: "single generator - int",
			generators: []GeneratorFunc{
				func() any { return 42 },
			},
			wantLen: 1,
			validate: func(t *testing.T, args []any) {
				assert.Equal(t, 42, args[0])
			},
		},
		{
			name: "single generator - string",
			generators: []GeneratorFunc{
				func() any { return "test" },
			},
			wantLen: 1,
			validate: func(t *testing.T, args []any) {
				assert.Equal(t, "test", args[0])
			},
		},
		{
			name: "multiple generators - mixed types",
			generators: []GeneratorFunc{
				func() any { return 42 },
				func() any { return "hello" },
				func() any { return true },
				func() any { return 3.14 },
			},
			wantLen: 4,
			validate: func(t *testing.T, args []any) {
				assert.Equal(t, 42, args[0])
				assert.Equal(t, "hello", args[1])
				assert.Equal(t, true, args[2])
				assert.Equal(t, 3.14, args[3])
			},
		},
		{
			name: "multiple generators - same type",
			generators: []GeneratorFunc{
				func() any { return 1 },
				func() any { return 2 },
				func() any { return 3 },
			},
			wantLen: 3,
			validate: func(t *testing.T, args []any) {
				assert.Equal(t, 1, args[0])
				assert.Equal(t, 2, args[1])
				assert.Equal(t, 3, args[2])
			},
		},
		{
			name: "generators with nil values",
			generators: []GeneratorFunc{
				func() any { return nil },
				func() any { return "not nil" },
				func() any { return nil },
			},
			wantLen: 3,
			validate: func(t *testing.T, args []any) {
				assert.Nil(t, args[0])
				assert.Equal(t, "not nil", args[1])
				assert.Nil(t, args[2])
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := getArgs(tt.generators)

			assert.Len(t, got, tt.wantLen)
			if tt.validate != nil {
				tt.validate(t, got)
			}
		})
	}
}

func TestLaunchOffset(t *testing.T) {
	for _, tc := range []struct {
		ramp    time.Duration
		threads int
		first   time.Duration
	}{
		{time.Second, 1, time.Second}, {time.Second, 2, 500 * time.Millisecond},
		{time.Second, 10, 100 * time.Millisecond}, {time.Second, 100, 10 * time.Millisecond},
		{time.Second, 1000, time.Millisecond}, {50 * time.Millisecond, 100, 500 * time.Microsecond},
		{time.Second, 3, time.Second / 3}, {time.Nanosecond, 100, 0},
		{time.Duration(1<<63 - 1), 3, time.Duration(1<<63-1) / 3},
	} {
		t.Run(fmt.Sprintf("%s/%d", tc.ramp, tc.threads), func(t *testing.T) {
			assert.Equal(t, tc.first, launchOffset(tc.ramp, tc.threads, 1))
			assert.Equal(t, tc.ramp, launchOffset(tc.ramp, tc.threads, tc.threads))
		})
	}
}

func mustPlan(t *testing.T, cfg *RunConfig) *ExecutionPlan {
	t.Helper()
	plan, err := buildExecutionPlan(cfg, ".")
	require.NoError(t, err)
	return plan
}

func TestNewWorkflow(t *testing.T) {
	logger := zerolog.Nop()
	cfg, _ := testWorkflow(
		&ScenarioConfig{Name: "read", Duration: time.Second, Threads: 2, StatementConfig: &StatementConfig{Query: "SELECT 1"}},
		&ScenarioConfig{Name: "write", Iterations: 10, Threads: 1, StatementConfig: &StatementConfig{Query: "UPDATE t SET x=?", Args: "randBool"}},
	)
	plan := mustPlan(t, cfg)
	w := NewWorkflow(plan, &logger)
	require.Same(t, plan, w.plan)
	require.Same(t, &logger, w.logger)
	require.Equal(t, 2, w.plan.ScenarioCount())
	require.Equal(t, "query", w.plan.scenarios[0].statement.kind)
	require.Equal(t, "exec", w.plan.scenarios[1].statement.kind)
	require.Len(t, w.plan.scenarios[1].statement.generators, 1)
}

// Benchmark tests for performance validation
func BenchmarkGetArgs(b *testing.B) {
	generators := []GeneratorFunc{
		func() any { return RandIntRange(1, 100) },
		func() any { return RandStringInRange(5, 10) },
		func() any { return RandBool() },
		func() any { return RandUUID() },
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		getArgs(generators)
	}
}
