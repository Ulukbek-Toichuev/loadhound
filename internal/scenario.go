/*
LoadHound — Relentless load testing tool for SQL databases.
Copyright © 2025 Toichuev Ulukbek t.ulukbek01@gmail.com

Licensed under the MIT License.
*/

package internal

import (
	"context"
	"errors"
	"sync"
	"time"
)

// Both execution modes share scheduling, cancellation and aggregation.
// Duration includes ramp-up. Only cancellation of the parent interrupts a run.
func runScenario(parent context.Context, cfg *ScenarioConfig, threads []*Thread, metric *Metric) error {
	start := time.Now()
	metric.SetStartTime(start)
	ctx := parent
	if cfg.Duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(parent, start.Add(cfg.Duration))
		defer cancel()
	}

	var wg sync.WaitGroup
	launched := 0
	for i, thread := range threads {
		if cfg.RampUp > 0 {
			target := start.Add(launchOffset(cfg.RampUp, len(threads), i+1))
			if !waitUntil(ctx, target) {
				break
			}
		}
		if ctx.Err() != nil {
			break
		}
		wg.Add(1)
		launched++
		if cfg.Duration > 0 {
			go thread.RunOnDur(ctx, &wg)
		} else {
			go thread.RunOnIter(ctx, &wg, cfg.Iterations)
		}
	}
	wg.Wait()
	err := parent.Err()
	metric.finish(time.Now(), err != nil)
	for _, thread := range threads[:launched] {
		if mergeErr := metric.Merge(thread.Metric); mergeErr != nil {
			err = errors.Join(err, mergeErr)
		}
	}
	return err
}

// Schedule starts at 1/N, 2/N, ... N/N of the requested ramp, with no
// accumulated timer drift. Divide before multiplying to avoid overflow.
func launchOffset(ramp time.Duration, threads, ordinal int) time.Duration {
	n, i := time.Duration(threads), time.Duration(ordinal)
	return (ramp/n)*i + (ramp%n)*i/n
}

func waitUntil(ctx context.Context, target time.Time) bool {
	// At the deadline the timer and ctx.Done could both be ready. Do not
	// launch a worker or another query when its scheduled start is too late.
	if deadline, ok := ctx.Deadline(); ok && !target.Before(deadline) {
		<-ctx.Done()
		return false
	}
	delay := time.Until(target)
	if delay <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return ctx.Err() == nil
	}
}
