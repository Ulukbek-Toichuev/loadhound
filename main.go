/*
LoadHound — Relentless load testing tool for SQL databases.
Copyright © 2025 Toichuev Ulukbek t.ulukbek01@gmail.com

Licensed under the MIT License.
*/

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/Ulukbek-Toichuev/loadhound/internal"

	"github.com/common-nighthawk/go-figure"
	"github.com/rs/zerolog"
)

const version = internal.Version

func main() {
	os.Exit(cli(os.Args[1:], internal.GenerateReport))
}

type reportFunc func(*internal.RunResult, *internal.OutputConfig) error

func cli(args []string, report reportFunc) int {
	result, err := execute(args, report)
	// Wait for all deferred cleanup before choosing the CI exit code.
	violations := result.ThresholdError()
	if err != nil {
		fmt.Fprintln(os.Stderr, errors.Join(err, violations))
		return 1
	}
	if violations != nil {
		fmt.Fprintln(os.Stderr, violations)
		return 2
	}
	return 0
}

func execute(args []string, report reportFunc) (result *internal.RunResult, runErr error) {
	flags := flag.NewFlagSet("loadhound", flag.ContinueOnError)
	flags.Usage = usage
	runFlag := flags.String("run", "", "Path to *.toml file with test configuration")
	validateFlag := flags.String("validate", "", "Validate a TOML configuration without connecting to the database")
	versionFlag := flags.Bool("version", false, "Get LoadHound current version")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil, nil
		}
		return nil, err
	}
	if len(args) == 0 {
		usage()
		return nil, nil
	}
	if flags.NArg() != 0 {
		return nil, fmt.Errorf("unexpected argument %q", flags.Arg(0))
	}
	// Check flag presence so an explicitly empty path cannot bypass a conflict.
	var hasRun, hasValidate bool
	flags.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "run":
			hasRun = true
		case "validate":
			hasValidate = true
		}
	})
	if hasRun && hasValidate {
		return nil, errors.New("-run and -validate are mutually exclusive")
	}
	if *versionFlag {
		if hasValidate {
			return nil, errors.New("-validate and -version are mutually exclusive")
		}
		fmt.Println(version)
		return nil, nil
	}
	path := *runFlag
	if hasValidate {
		path = *validateFlag
	}
	plan, err := internal.LoadExecutionPlan(path)
	if err != nil {
		return nil, err
	}
	if hasValidate {
		_, err := fmt.Print(plan.Summary())
		return nil, err
	}

	globalCtx, globalStop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGHUP, syscall.SIGTERM, syscall.SIGQUIT)
	defer globalStop()
	logger, err := plan.NewLogger()
	if err != nil {
		return nil, err
	}

	defer func() { runErr = errors.Join(runErr, logger.Close()) }()
	printWelcome(&logger.Logger, path, plan.ScenarioCount())
	workflow := internal.NewWorkflow(plan, &logger.Logger)
	result, err = workflow.Run(globalCtx)
	// Failed and canceled scenarios still have useful partial results.
	if reportErr := report(result, plan.OutputConfig()); reportErr != nil {
		err = errors.Join(err, fmt.Errorf("write report: %w", reportErr))
	}
	if err != nil {
		logger.Error().Err(err).Msg("Test ended with errors")
	}
	return result, err
}

func usage() {
	usage := `Usage of LoadHound:
  -run <file.toml>
      Run a load test
  -validate <file.toml>
      Check configuration and print the plan without connecting to a database
  -version
      Print the LoadHound version

Exit codes:
  0  Success
  1  Configuration, execution or output error
  2  Performance threshold failed`
	fmt.Println(usage)
}

func printWelcome(logger *zerolog.Logger, path string, sc int) {
	printBanner()
	logger.Info().Msg("LoadHound started")
	logger.Debug().Str("config_file", path).Int("scenarios_count", sc).Msg("Configuration loaded")
}

func printBanner() {
	myFigure := figure.NewColorFigure("LoadHound", "", "red", true)
	myFigure.Print()

	fmt.Printf("\nRelentless load testing tool for SQL databases.\nCopyright © 2025 Toichuev Ulukbek t.ulukbek01@gmail.com.\n%s\n\n", version)
}
