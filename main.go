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

const version = "v0.2.1"

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string) (runErr error) {
	flags := flag.NewFlagSet("loadhound", flag.ContinueOnError)
	flags.Usage = usage
	runFlag := flags.String("run", "", "Path to *.toml file with test configuration")
	versionFlag := flags.Bool("version", false, "Get LoadHound current version")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if len(args) == 0 {
		usage()
		return nil
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected argument %q", flags.Arg(0))
	}
	if *versionFlag {
		fmt.Println(version)
		return nil
	}
	globalCtx, globalStop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGHUP, syscall.SIGTERM, syscall.SIGQUIT)
	defer globalStop()

	// Get configuration from file
	cfg, err := internal.GetConfig(*runFlag)
	if err != nil {
		return err
	}

	// Get logger instance
	logger, err := internal.GetLogger(cfg.OutputConfig)
	if err != nil {
		return err
	}

	defer func() { runErr = errors.Join(runErr, logger.Close()) }()
	printWelcome(&logger.Logger, *runFlag, len(cfg.WorkflowConfig.Scenarios))
	workflow := internal.NewWorkflow(cfg, &logger.Logger)
	result, err := workflow.Run(globalCtx)
	// Failed and canceled scenarios still have useful partial results.
	reportErr := internal.GenerateReport(result, cfg.OutputConfig)
	if err := errors.Join(err, reportErr); err != nil {
		logger.Error().Err(err).Msg("Test ended with errors")
		return err
	}
	return nil
}

func usage() {
	usage := `Usage of LoadHound:
  -run
      Path to your *.toml file for running test
  -version
      Get LoadHound version`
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
