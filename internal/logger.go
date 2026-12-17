/*
LoadHound — Relentless load testing tool for SQL databases.
Copyright © 2025 Toichuev Ulukbek t.ulukbek01@gmail.com

Licensed under the MIT License.
*/

package internal

import (
	"fmt"
	"io"
	"os"
	"time"

	"github.com/rs/zerolog"
)

type Logger struct {
	zerolog.Logger
	file *os.File
}

func (l *Logger) Close() error {
	if l.file != nil {
		return l.file.Close()
	}
	return nil
}

// UTC makes filenames sortable. CreateTemp adds an exclusive random suffix
// even when two processes observe the same clock value.
func outputFile(prefix, extension string) (*os.File, error) {
	stamp := time.Now().UTC().Format("20060102T150405.000000000Z")
	return os.CreateTemp(".", prefix+stamp+"_*"+extension)
}

func parseLogLevel(cfg *OutputConfig) (zerolog.Level, error) {
	if cfg == nil || cfg.LogConfig == nil || cfg.LogConfig.Level == "" {
		return zerolog.InfoLevel, nil
	}
	level, err := zerolog.ParseLevel(cfg.LogConfig.Level)
	if err != nil {
		return zerolog.NoLevel, fmt.Errorf("output.log.level: invalid level %q (expected trace, debug, info, warn, error, fatal or panic)", cfg.LogConfig.Level)
	}
	return level, nil
}

// NewLogger opens destinations only when the validated plan is executed.
func (p *ExecutionPlan) NewLogger() (*Logger, error) {
	cfg := p.output
	if cfg == nil || cfg.LogConfig == nil || (!cfg.LogConfig.ToConsole && !cfg.LogConfig.ToFile) {
		return &Logger{Logger: zerolog.Nop()}, nil
	}
	var writers []io.Writer
	if cfg.LogConfig.ToConsole {
		writers = append(writers, &zerolog.ConsoleWriter{Out: os.Stderr, TimeFormat: time.TimeOnly})
	}
	var file *os.File
	if cfg.LogConfig.ToFile {
		f, err := outputFile("loadhound_", ".log")
		if err != nil {
			return nil, err
		}
		file = f
		writers = append(writers, f)
	}
	logger := zerolog.New(zerolog.MultiLevelWriter(writers...)).Level(p.logLevel).With().Timestamp().Logger()
	return &Logger{Logger: logger, file: file}, nil
}
