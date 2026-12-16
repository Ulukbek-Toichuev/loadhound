/*
LoadHound — Relentless load testing tool for SQL databases.
Copyright © 2025 Toichuev Ulukbek t.ulukbek01@gmail.com

Licensed under the MIT License.
*/

package internal

import (
	"context"
	"github.com/rs/zerolog"
)

type ScenarioDur struct {
	logger  *zerolog.Logger
	cfg     *ScenarioConfig
	threads []*Thread
	Metric  *Metric
}

func NewScenarioDur(logger *zerolog.Logger, cfg *ScenarioConfig, threads []*Thread, m *Metric) *ScenarioDur {
	return &ScenarioDur{
		logger:  logger,
		cfg:     cfg,
		threads: threads,
		Metric:  m,
	}
}

func (sc *ScenarioDur) Run(ctx context.Context) error {
	return runScenario(ctx, sc.cfg, sc.threads, sc.Metric)
}
