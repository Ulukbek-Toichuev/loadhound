/*
LoadHound — Relentless load testing tool for SQL databases.
Copyright © 2025 Toichuev Ulukbek t.ulukbek01@gmail.com

Licensed under the MIT License.
*/

package internal

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/fatih/color"
)

type Report struct {
	Status            string           `json:"status"`
	Duration          string           `json:"scenario_duration"`
	ThreadsTotal      int64            `json:"threads_total"`
	IterationsTotal   int64            `json:"iterations_total"`
	QueriesTotal      int64            `json:"queries_total"`
	QPS               string           `json:"qps"`
	RespMin           latency          `json:"min_resp_time"`
	RespMax           latency          `json:"max_resp_time"`
	SuccessRate       string           `json:"success_rate"`
	FailedRate        string           `json:"failed_rate"`
	P50               latency          `json:"p50_resp_time"`
	P90               latency          `json:"p90_resp_time"`
	P95               latency          `json:"p95_resp_time"`
	RowsAffectedTotal int64            `json:"affected_rows"`
	ErrCount          int64            `json:"err_total"`
	TopErrors         []string         `json:"top_errors"`
	TopErrorCounts    map[string]int64 `json:"top_error_counts"`
}

// The zero value represents a missing sample. A measured zero is "0s".
type latency string

func (v latency) MarshalJSON() ([]byte, error) {
	if v == "" {
		return []byte("null"), nil
	}
	return json.Marshal(string(v))
}

func (v latency) String() string {
	if v == "" {
		return "N/A"
	}
	return string(v)
}

func GenerateReport(cfg *RunConfig, scenariosMetrics []*Metric) error {
	if cfg.OutputConfig == nil || cfg.OutputConfig.ReportConfig == nil {
		return nil
	}
	calculateReports(cfg, scenariosMetrics)
	reportCfg := cfg.OutputConfig.ReportConfig
	if reportCfg.ToConsole {
		printColorReport(cfg)
	}
	if !reportCfg.ToFile {
		return nil
	}
	data, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return err
	}
	f, err := outputFile("loadhound_report_", ".json")
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	return errors.Join(err, f.Close())
}

func calculateReports(cfg *RunConfig, scenariosMetrics []*Metric) {
	for idx, sc := range scenariosMetrics {
		report := &Report{
			Duration:          sc.StopTime.Sub(sc.StartTime).String(),
			ThreadsTotal:      sc.ThreadsTotal,
			IterationsTotal:   sc.IterationsTotal,
			QueriesTotal:      sc.QueriesTotal,
			QPS:               fmt.Sprintf("%.2f", sc.GetQPS()),
			SuccessRate:       fmt.Sprintf("%.2f%%", sc.GetSuccessRate()),
			FailedRate:        fmt.Sprintf("%.2f%%", sc.GetFailedRate()),
			RowsAffectedTotal: sc.RowsAffected,
			ErrCount:          sc.ErrorsTotal,
			TopErrors:         getTopErrors(sc.ErrMap),
			TopErrorCounts:    make(map[string]int64),
		}
		switch {
		case sc.Canceled:
			report.Status = "canceled"
		case sc.QueriesTotal == 0:
			report.Status = "empty"
		case sc.ErrorsTotal == sc.QueriesTotal:
			report.Status = "failed"
		case sc.ErrorsTotal > 0:
			report.Status = "completed_with_errors"
		default:
			report.Status = "completed"
		}
		for _, msg := range report.TopErrors {
			report.TopErrorCounts[msg] = sc.ErrMap[msg]
		}
		if sc.Td.Count() > 0 {
			report.RespMin = latency(sc.MinResponse.String())
			report.RespMax = latency(sc.MaxResponse.String())
			report.P50 = latency(time.Duration(sc.Td.Quantile(.50)).String())
			report.P90 = latency(time.Duration(sc.Td.Quantile(.90)).String())
			report.P95 = latency(time.Duration(sc.Td.Quantile(.95)).String())
		}
		cfg.WorkflowConfig.Scenarios[idx].Report = report
	}
}

func printColorReport(cfg *RunConfig) {
	scenariosCfg := cfg.WorkflowConfig.Scenarios

	bold := color.New(color.Bold).SprintFunc()
	green := color.New(color.FgGreen).SprintFunc()
	cyan := color.New(color.FgCyan).SprintFunc()

	fmt.Print(bold("\n========== LoadHound Report ==========\n"))
	for _, sc := range scenariosCfg {
		report := sc.Report
		fmt.Println()
		fmt.Println(bold(fmt.Sprintf("Name: %s", sc.Name)))

		fmt.Printf("status: %s\n", report.Status)
		fmt.Printf("duration: %s\n", cyan(report.Duration))

		fmt.Printf("queries total: %s success_rate: %s failed_rate: %s\n",
			cyan(report.QueriesTotal),
			cyan(report.SuccessRate),
			cyan(report.FailedRate))

		fmt.Printf("qps: %s affected rows: %s\n",
			cyan(report.QPS),
			cyan(report.RowsAffectedTotal))

		fmt.Printf("response time - min: %s  max: %s\n",
			cyan(report.RespMin),
			cyan(report.RespMax))
		fmt.Printf("response time - p50: %s  p90: %s  p95: %s\n",
			cyan(report.P50),
			cyan(report.P90),
			cyan(report.P95))
		fmt.Println()

		fmt.Println(bold("Thread"))
		fmt.Printf("thread count: %s\n", cyan(report.ThreadsTotal))
		fmt.Printf("iteration count: %s\n", cyan(report.IterationsTotal))
		fmt.Println()

		fmt.Println(bold("Errors"))
		fmt.Printf("errors count: %s\n", cyan(report.ErrCount))
		if len(report.TopErrors) == 0 {
			fmt.Println(green("No errors recorded."))
		} else {
			for idx, err := range report.TopErrors {
				fmt.Printf("%d. %s (%d)\n", idx+1, err, report.TopErrorCounts[err])
			}
		}
	}
}

type errKV struct {
	key   string
	value int64
}

// Get top 5 errors by count
func getTopErrors(errMap map[string]int64) []string {
	const maxErrLen = 5

	// Mapping to slice for sorting
	errKVs := make([]errKV, 0, len(errMap))
	for k, v := range errMap {
		errKVs = append(errKVs, errKV{k, v})
	}

	// Sorting by desc
	sort.Slice(errKVs, func(i, j int) bool {
		if errKVs[i].value == errKVs[j].value {
			return errKVs[i].key < errKVs[j].key
		}
		return errKVs[i].value > errKVs[j].value
	})

	n := len(errKVs)
	if n > maxErrLen {
		n = maxErrLen
	}

	errSlice := make([]string, 0, n)
	for i := 0; i < n; i++ {
		errSlice = append(errSlice, errKVs[i].key)
	}

	return errSlice
}
