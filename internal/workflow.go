/*
LoadHound — Relentless load testing tool for SQL databases.
Copyright © 2025 Toichuev Ulukbek t.ulukbek01@gmail.com

Licensed under the MIT License.
*/

package internal

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/rs/zerolog"
	"golang.org/x/sync/errgroup"
)

type Scenario interface {
	Run(ctx context.Context) error
}

// Workflow orchestrates the execution of multiple scenarios and collects their metrics
type Workflow struct {
	cfg    *RunConfig
	logger *zerolog.Logger
}

func NewWorkflow(cfg *RunConfig, logger *zerolog.Logger) *Workflow {
	return &Workflow{
		cfg:    cfg,
		logger: logger,
	}
}

// Run all scenarios in parallel and collect their metrics
func (w *Workflow) Run(ctx context.Context) (runErr error) {
	client, err := NewSQLClient(ctx, w.cfg.DbConfig)
	if err != nil {
		return fmt.Errorf("failed to get sql-client: %w", err)
	}
	defer func() { runErr = errors.Join(runErr, client.Close()) }()
	w.logger.Info().Str("driver", w.cfg.DbConfig.Driver).Msg("Database connection established")

	cfgs := w.cfg.WorkflowConfig.Scenarios
	scenarios, metrics, closers, err := initScenarios(ctx, w.logger, cfgs, client)
	if err != nil {
		return err
	}
	defer func() { runErr = errors.Join(runErr, closeStatements(closers)) }()

	g, runCtx := errgroup.WithContext(ctx)
	start := time.Now()
	for _, sc := range scenarios {
		g.Go(func() error { return sc.Run(runCtx) })
	}
	// Wait for all workers before reporting or releasing the shared pool.
	runErr = g.Wait()
	var queries, failed int64
	for i, m := range metrics {
		queries += m.QueriesTotal
		failed += m.ErrorsTotal
		if m.Canceled {
			continue
		}
		switch {
		case m.QueriesTotal == 0:
			runErr = errors.Join(runErr, fmt.Errorf("scenario %d (%s): no queries executed", i+1, cfgs[i].Name))
		case m.ErrorsTotal == m.QueriesTotal:
			runErr = errors.Join(runErr, fmt.Errorf("scenario %d (%s): all %d queries failed", i+1, cfgs[i].Name, m.QueriesTotal))
		}
	}
	level := zerolog.InfoLevel
	if failed > 0 || runErr != nil {
		level = zerolog.WarnLevel
	}
	w.logger.WithLevel(level).Int64("queries", queries).Int64("errors", failed).Str("total_duration", time.Since(start).String()).Msg("Scenario execution finished")
	return errors.Join(runErr, GenerateReport(w.cfg, metrics))
}

func closeStatements(closers []func() error) error {
	var err error
	for _, closeStmt := range closers {
		err = errors.Join(err, closeStmt())
	}
	return err
}

func initScenarios(ctx context.Context, logger *zerolog.Logger, cfgs []*ScenarioConfig, client *SQLClient) (runs []Scenario, metrics []*Metric, cleanup []func() error, initErr error) {
	closers := make([]func() error, 0, len(cfgs))
	defer func() {
		if initErr != nil {
			initErr = errors.Join(initErr, closeStatements(closers))
		}
	}()
	sharedId := NewSharedId()

	logger.Info().Int("scenarios_count", len(cfgs)).Msg("Initializing scenarios")
	for idx, cfg := range cfgs {
		if err := validateExecution(cfg); err != nil {
			return nil, nil, nil, fmt.Errorf("invalid scenario %d: %w", idx+1, err)
		}
		// Init new logger for scenario from base logger
		scLogger := logger.With().Str("scenario_name", cfg.Name).Int("scenario_id", idx).Logger()

		// Get statement for each scenario
		statementExecutor, err := NewStatementExecutor(ctx, cfg.Pacing, cfg.StatementConfig, client)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("scenario %d (%s): failed to create statement executor: %w", idx+1, cfg.Name, err)
		}
		closers = append(closers, statementExecutor.Close)

		// Get prepared threads list and thread metric object linked each thread
		pth, err := InitThreads(cfg.Threads, sharedId, statementExecutor, &scLogger)
		if err != nil {
			return nil, nil, nil, err
		}

		scLogger.Debug().Int("threads_initialized", len(pth)).Str("pacing", cfg.Pacing.String()).Msg("Threads initialized successfully")

		// Create metric for scenario
		m, err := NewMetric()
		if err != nil {
			return nil, nil, nil, err
		}
		// Create scenario
		var sc Scenario
		if cfg.Duration > 0 {
			sc = NewScenarioDur(&scLogger, cfg, pth, m)
		} else {
			sc = NewScenarioIter(&scLogger, cfg, pth, m)
		}

		runs = append(runs, sc)
		metrics = append(metrics, m)
	}
	return runs, metrics, closers, nil
}

type StatementExecutor struct {
	Query      string
	Fn         ExecFunc
	Pacing     time.Duration
	stmtClient *PreparedStatement
}

func (stmtExec *StatementExecutor) Close() error {
	if stmtExec.stmtClient != nil {
		return stmtExec.stmtClient.Close()
	}
	return nil
}

func NewStatementExecutor(ctx context.Context, pacing time.Duration, cfg *StatementConfig, client *SQLClient) (*StatementExecutor, error) {
	execFunc, stmtClient, err := NewExecFunc(ctx, client, cfg.Query, cfg.Args)
	if err != nil {
		return nil, err
	}
	var stmtExec = &StatementExecutor{
		Query:      cfg.Query,
		Fn:         execFunc,
		Pacing:     pacing,
		stmtClient: stmtClient,
	}
	return stmtExec, nil
}

type ExecFunc func(ctx context.Context) *QueryResult

func NewExecFunc(ctx context.Context, client *SQLClient, query, args string) (ExecFunc, *PreparedStatement, error) {
	kind := DetectQueryType(query)
	if kind == "unknown" {
		return nil, nil, errors.New("unknown query type")
	}
	if args == "" {
		if kind == "exec" {
			return func(ctx context.Context) *QueryResult { return client.ExecContext(ctx, query) }, nil, nil
		}
		return func(ctx context.Context) *QueryResult { return client.QueryContext(ctx, query) }, nil, nil
	}
	generators, err := GetGenerators(args)
	if err != nil {
		return nil, nil, err
	}
	stmt, err := client.Prepare(ctx, query)
	if err != nil {
		return nil, nil, err
	}
	execute := stmt.StmtQueryContext
	if kind == "exec" {
		execute = stmt.StmtExecContext
	}
	return func(ctx context.Context) *QueryResult {
		return execute(ctx, query, getArgs(generators)...)
	}, stmt, nil
}

// Get list of values for SQL query from functions
func getArgs(generators []GeneratorFunc) []any {
	args := make([]any, len(generators))
	for idx, fn := range generators {
		args[idx] = fn()
	}
	return args
}
