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
	"time"

	"github.com/fatih/color"
)

const reportSchemaVersion = 1

type Report struct {
	StopReason        string           `json:"stop_reason"`
	Metrics           reportMetrics    `json:"metrics"`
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
	P99               latency          `json:"p99_resp_time"`
	RowsAffectedTotal int64            `json:"affected_rows"`
	ErrCount          int64            `json:"err_total"`
	TopErrors         []string         `json:"top_errors"`
	TopErrorCounts    map[string]int64 `json:"top_error_counts"`
}

// Numeric values retain the precision of the result before display formatting.
// A nil percentage or timing encodes as null, distinct from a measured zero.
type reportMetrics struct {
	DurationMS       float64   `json:"duration_ms"`
	QPS              float64   `json:"qps"`
	SuccessRatePct   *float64  `json:"success_rate_pct"`
	FailedRatePct    *float64  `json:"failed_rate_pct"`
	SuccessfulTotal  int64     `json:"successful_total"`
	TimeoutsTotal    int64     `json:"timeouts_total"`
	RowsRead         int64     `json:"rows_read"`
	RowsAffected     int64     `json:"rows_affected"`
	LatencyAllMS     latencyMS `json:"latency_all_ms"`
	LatencySuccessMS latencyMS `json:"latency_success_ms"`
}

type latencyMS struct {
	Count uint64   `json:"count"`
	Min   *float64 `json:"min"`
	Max   *float64 `json:"max"`
	P50   *float64 `json:"p50"`
	P90   *float64 `json:"p90"`
	P95   *float64 `json:"p95"`
	P99   *float64 `json:"p99"`
}

func milliseconds(d time.Duration) float64 {
	return float64(d) / float64(time.Millisecond)
}

func numericLatency(s *LatencyStats) latencyMS {
	if s == nil {
		return latencyMS{}
	}
	ms := func(d time.Duration) *float64 {
		value := milliseconds(d)
		return &value
	}
	return latencyMS{
		Count: s.Count, Min: ms(s.Min), Max: ms(s.Max),
		P50: ms(s.P50), P90: ms(s.P90), P95: ms(s.P95), P99: ms(s.P99),
	}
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

// The file format is a projection of the result. Keep configuration inputs
// such as DSNs and SQL out of the document by construction.
type reportDocument struct {
	SchemaVersion    int    `json:"schema_version"`
	LoadHoundVersion string `json:"loadhound_version"`
	Pool             struct {
		WaitCount      int64   `json:"wait_count"`
		WaitDurationMS float64 `json:"wait_duration_ms"`
	} `json:"pool"`
	DB struct {
		Driver   string       `json:"driver"`
		ConnPool *ConnPoolCfg `json:"conn_pool"`
	} `json:"db"`
	Workflow struct {
		Scenarios []scenarioReport `json:"scenarios"`
	} `json:"workflow"`
	Output *OutputConfig `json:"output"`
}

type scenarioReport struct {
	QueryTimeout string `json:"query_timeout,omitempty"`
	Duration     string `json:"duration"`
	Pacing       string `json:"pacing"`
	RampUp       string `json:"ramp_up"`
	Name         string `json:"name"`
	Iterations   int    `json:"iterations"`
	Threads      int    `json:"threads"`
	Statement    struct {
		Name        string `json:"name"`
		PathToQuery string `json:"path_to_query"`
		Args        string `json:"args"`
	} `json:"statement"`
	Report Report `json:"report"`
}

// GenerateReport renders a completed or partial run to the requested destinations.
// A setup failure has no result and should not create an empty report.
func GenerateReport(result *RunResult, output *OutputConfig) error {
	if result == nil || output == nil || output.ReportConfig == nil {
		return nil
	}
	reportCfg := output.ReportConfig
	if !reportCfg.ToConsole && !reportCfg.ToFile {
		return nil
	}
	if reportCfg.ToConsole {
		printColorReport(result)
	}
	if !reportCfg.ToFile {
		return nil
	}
	data, err := json.MarshalIndent(newReportDocument(result, output), "", "  ")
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

func newReportDocument(result *RunResult, output *OutputConfig) reportDocument {
	doc := reportDocument{SchemaVersion: reportSchemaVersion, LoadHoundVersion: Version, Output: output}
	doc.Pool.WaitCount = result.Pool.WaitCount
	doc.Pool.WaitDurationMS = milliseconds(result.Pool.WaitDuration)
	doc.DB.Driver = result.Driver
	doc.DB.ConnPool = result.ConnPool
	doc.Workflow.Scenarios = make([]scenarioReport, len(result.Scenarios))
	for i, sc := range result.Scenarios {
		row := &doc.Workflow.Scenarios[i]
		row.Name = sc.Name
		row.Iterations = sc.settings.iterations
		row.Duration = sc.settings.duration.String()
		row.Threads = sc.settings.threads
		row.Pacing = sc.settings.pacing.String()
		row.RampUp = sc.settings.rampUp.String()
		if sc.settings.queryTimeout > 0 {
			row.QueryTimeout = sc.settings.queryTimeout.String()
		}
		row.Statement.Name = sc.settings.statementName
		row.Statement.PathToQuery = sc.settings.pathToQuery
		row.Statement.Args = sc.settings.args
		row.Report = formatReport(sc)
	}
	return doc
}

func formatReport(sc ScenarioResult) Report {
	report := Report{
		StopReason:        sc.StopReason,
		Status:            sc.Status,
		Duration:          sc.Elapsed.String(),
		ThreadsTotal:      sc.ThreadsTotal,
		IterationsTotal:   sc.IterationsTotal,
		QueriesTotal:      sc.QueriesTotal,
		QPS:               fmt.Sprintf("%.2f", sc.QPS),
		SuccessRate:       fmt.Sprintf("%.2f%%", sc.SuccessRate),
		FailedRate:        fmt.Sprintf("%.2f%%", sc.FailedRate),
		RowsAffectedTotal: sc.RowsAffectedTotal,
		ErrCount:          sc.ErrCount,
		TopErrors:         sc.TopErrors,
		TopErrorCounts:    sc.TopErrorCounts,
		Metrics: reportMetrics{
			DurationMS:       milliseconds(sc.Elapsed),
			QPS:              sc.QPS,
			SuccessfulTotal:  sc.SuccessfulTotal,
			TimeoutsTotal:    sc.TimeoutsTotal,
			RowsRead:         sc.RowsRead,
			RowsAffected:     sc.RowsAffected,
			LatencyAllMS:     numericLatency(sc.Latency),
			LatencySuccessMS: numericLatency(sc.SuccessLatency),
		},
	}
	if sc.QueriesTotal > 0 {
		report.Metrics.SuccessRatePct = &sc.SuccessRate
		report.Metrics.FailedRatePct = &sc.FailedRate
	}
	if sample := sc.Latency; sample != nil {
		report.RespMin = latency(sample.Min.String())
		report.RespMax = latency(sample.Max.String())
		report.P50 = latency(sample.P50.String())
		report.P90 = latency(sample.P90.String())
		report.P95 = latency(sample.P95.String())
		report.P99 = latency(sample.P99.String())
	}
	return report
}

func printColorReport(result *RunResult) {
	bold := color.New(color.Bold).SprintFunc()
	green := color.New(color.FgGreen).SprintFunc()
	cyan := color.New(color.FgCyan).SprintFunc()

	printLatency := func(label string, s *LatencyStats) {
		if s == nil {
			fmt.Printf("%s (n=0): N/A\n", label)
			return
		}
		fmt.Printf("%s (n=%d) - min: %s  max: %s\n", label, s.Count, cyan(s.Min), cyan(s.Max))
		fmt.Printf("  p50: %s  p90: %s  p95: %s  p99: %s\n",
			cyan(s.P50), cyan(s.P90), cyan(s.P95), cyan(s.P99))
	}

	fmt.Print(bold("\n========== LoadHound Report ==========\n"))
	fmt.Printf("pool waits: %s  total wait time: %s\n", cyan(result.Pool.WaitCount), cyan(result.Pool.WaitDuration))
	for _, report := range result.Scenarios {
		fmt.Println()
		fmt.Println(bold(fmt.Sprintf("Name: %s", report.Name)))
		fmt.Printf("status: %s  stop reason: %s\n", report.Status, report.StopReason)
		fmt.Printf("duration: %s\n", cyan(report.Elapsed))
		fmt.Printf("queries total: %s  successful: %s  qps: %s\n",
			cyan(report.QueriesTotal), cyan(report.SuccessfulTotal), cyan(fmt.Sprintf("%.2f", report.QPS)))
		if report.QueriesTotal > 0 {
			fmt.Printf("success_rate: %.2f%%  failed_rate: %.2f%%\n", report.SuccessRate, report.FailedRate)
		} else {
			fmt.Println("success_rate: N/A  failed_rate: N/A")
		}
		fmt.Printf("rows read: %s  rows affected: %s\n", cyan(report.RowsRead), cyan(report.RowsAffected))
		printLatency("all attempts", report.Latency)
		printLatency("successful attempts", report.SuccessLatency)
		fmt.Println()

		fmt.Println(bold("Thread"))
		fmt.Printf("thread count: %s\n", cyan(report.ThreadsTotal))
		fmt.Printf("iteration count: %s\n", cyan(report.IterationsTotal))
		fmt.Println()

		fmt.Println(bold("Errors"))
		fmt.Printf("errors count: %s  query timeouts: %s\n", cyan(report.ErrCount), cyan(report.TimeoutsTotal))
		if len(report.TopErrors) == 0 {
			fmt.Println(green("No errors recorded."))
		} else {
			for idx, err := range report.TopErrors {
				fmt.Printf("%d. %s (%d)\n", idx+1, err, report.TopErrorCounts[err])
			}
		}
	}
}
