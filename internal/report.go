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

// The file format is a projection of the result. Keep configuration inputs
// such as DSNs and SQL out of the document by construction.
type reportDocument struct {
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
	Duration   string `json:"duration"`
	Pacing     string `json:"pacing"`
	RampUp     string `json:"ramp_up"`
	Name       string `json:"name"`
	Iterations int    `json:"iterations"`
	Threads    int    `json:"threads"`
	Statement  struct {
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
	doc := newReportDocument(result, output)
	if reportCfg.ToConsole {
		printColorReport(doc.Workflow.Scenarios)
	}
	if !reportCfg.ToFile {
		return nil
	}
	data, err := json.MarshalIndent(doc, "", "  ")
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
	doc := reportDocument{Output: output}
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
		row.Statement.Name = sc.settings.statementName
		row.Statement.PathToQuery = sc.settings.pathToQuery
		row.Statement.Args = sc.settings.args
		row.Report = formatReport(sc)
	}
	return doc
}

func formatReport(sc ScenarioResult) Report {
	report := Report{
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
	}
	if sample := sc.Latency; sample != nil {
		report.RespMin = latency(sample.Min.String())
		report.RespMax = latency(sample.Max.String())
		report.P50 = latency(sample.P50.String())
		report.P90 = latency(sample.P90.String())
		report.P95 = latency(sample.P95.String())
	}
	return report
}

func printColorReport(scenarios []scenarioReport) {
	bold := color.New(color.Bold).SprintFunc()
	green := color.New(color.FgGreen).SprintFunc()
	cyan := color.New(color.FgCyan).SprintFunc()

	fmt.Print(bold("\n========== LoadHound Report ==========\n"))
	for _, sc := range scenarios {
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
