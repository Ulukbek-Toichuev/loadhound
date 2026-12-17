/*
LoadHound — Relentless load testing tool for SQL databases.
Copyright © 2025 Toichuev Ulukbek t.ulukbek01@gmail.com

Licensed under the MIT License.
*/

package internal

import (
	"context"
	"sync"
	"time"

	"github.com/rs/zerolog"
)

type Thread struct {
	Id                int
	Metric            *Metric
	statementExecutor *StatementExecutor
	logger            *zerolog.Logger
}

func NewThread(id int, metric *Metric, statementExecutor *StatementExecutor, logger *zerolog.Logger) *Thread {
	threadLogger := logger.With().Int("thread_id", id).Logger()
	return &Thread{
		Id:                id,
		Metric:            metric,
		statementExecutor: statementExecutor,
		logger:            &threadLogger,
	}
}

func (t *Thread) RunOnDur(ctx context.Context, wg *sync.WaitGroup) {
	t.run(ctx, wg, -1)
}

func (t *Thread) RunOnIter(ctx context.Context, wg *sync.WaitGroup, iterations int) {
	t.run(ctx, wg, iterations)
}

// A negative limit runs until the scenario deadline. Pace only between attempts.
func (t *Thread) run(ctx context.Context, wg *sync.WaitGroup, limit int) {
	defer wg.Done()
	defer func() { t.Metric.SetStopTime(time.Now()) }()
	t.Metric.AddThread()
	t.Metric.SetStartTime(time.Now())
	t.logger.Debug().Msg("Thread started")
	for i := 0; (limit < 0 || i < limit) && ctx.Err() == nil; i++ {
		start := time.Now()
		t.exec(ctx)
		t.Metric.AddIter()
		if i+1 == limit || !EvaluatePacing(ctx, start, t.statementExecutor.Pacing) {
			break
		}
	}
	t.logger.Debug().Int64("iterations", t.Metric.IterationsTotal).Msg("Thread stopped")
}

func (t *Thread) exec(ctx context.Context) {
	result := t.statementExecutor.Fn(ctx)
	if err := t.Metric.SubmitQueryResult(result); err != nil {
		t.logger.Error().Err(err).Msg("Recording query result failed")
		return
	}
	if result.Err != nil {
		event := t.logger.Error().Err(result.Err).Str("duration", result.ResponseTime.String())
		if result.TimedOut {
			event.Bool("query_timeout", true)
		}
		event.Msg("Query execution failed")
		return
	}
	t.logger.Trace().Str("duration", result.ResponseTime.String()).Msg("Query executed successfully")
}
