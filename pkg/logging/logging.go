// SPDX-License-Identifier: Apache-2.0

// Package logging registers and applies uniform glog-backed logging flags
// across all infra-fuse daemons.
package logging

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	// Ensure glog's init() registers its standard flags on flag.CommandLine.
	_ "github.com/golang/glog"
)

// Options holds common logging and glog flags supported by every infra-fuse daemon.
type Options struct {
	// Verbose enables INFO-level operational logs on stderr and V(1) verbosity.
	Verbose bool
	// Debug enables debug logging (implies Verbose and sets verbosity to at least 2).
	Debug bool
	// Verbosity sets the glog -v verbosity level (0 = standard, 1 = verbose, 2+ = debug).
	Verbosity int
	// VModule sets the glog -vmodule file-filtered verbosity list (pattern=N,...).
	VModule string
	// LogBacktraceAt sets the glog -log_backtrace_at file:N stack trace location.
	LogBacktraceAt string
	// LogToStderr writes logs directly to stderr instead of files. Defaults to true
	// unless LogDir or a file path LogTo is specified.
	LogToStderr bool
	// AlsoLogToStderr writes logs to stderr in addition to log files.
	AlsoLogToStderr bool
	// StderrThreshold sets the minimum severity copied to stderr (INFO, WARNING,
	// ERROR, FATAL). Default "ERROR".
	StderrThreshold string
	// LogDir writes glog files into this directory instead of stderr.
	LogDir string
	// LogLink adds symbolic links in this directory to the log files (-log_link).
	LogLink string
	// LogBufLevel buffers log messages at this severity or lower (-logbuflevel).
	LogBufLevel int
	// LogTo accepts "stderr", "stdout", "-", or a file path whose parent directory
	// is used for glog log files.
	LogTo string
}

// DefaultOptions returns recommended logging defaults for infra-fuse daemons.
func DefaultOptions() Options {
	return Options{
		LogToStderr:     true,
		StderrThreshold: "ERROR",
	}
}

// RegisterFlags binds every standard glog flag plus common infra-fuse logging
// flags onto fs.
func RegisterFlags(fs *flag.FlagSet, opts *Options) {
	if opts.StderrThreshold == "" {
		*opts = DefaultOptions()
	}
	fs.BoolVar(&opts.Verbose, "verbose", opts.Verbose, "enable verbose operational logging (INFO and V(1) to stderr)")
	fs.BoolVar(&opts.Debug, "debug", opts.Debug, "enable debug logging (implies -verbose and V(2))")
	fs.IntVar(&opts.Verbosity, "v", opts.Verbosity, "log level for V logs (higher values emit more detail)")
	fs.StringVar(&opts.VModule, "vmodule", opts.VModule, "comma-separated list of pattern=N settings for file-filtered logging")
	fs.StringVar(&opts.LogBacktraceAt, "log_backtrace_at", opts.LogBacktraceAt, "when logging hits line file:N, emit a stack trace")
	fs.BoolVar(&opts.LogToStderr, "logtostderr", opts.LogToStderr, "write logs to standard error instead of files")
	fs.BoolVar(&opts.AlsoLogToStderr, "alsologtostderr", opts.AlsoLogToStderr, "write logs to standard error as well as log files")
	fs.StringVar(&opts.StderrThreshold, "stderrthreshold", opts.StderrThreshold, "minimum severity logged to stderr (INFO, WARNING, ERROR, FATAL)")
	fs.StringVar(&opts.LogDir, "log_dir", opts.LogDir, "directory for log files (disables -logtostderr unless -alsologtostderr is set)")
	fs.StringVar(&opts.LogLink, "log_link", opts.LogLink, "if non-empty, add symbolic links in this directory to the log files")
	fs.IntVar(&opts.LogBufLevel, "logbuflevel", opts.LogBufLevel, "buffer log messages logged at this level or lower (-1 means don't buffer)")
	fs.StringVar(&opts.LogTo, "log_to", opts.LogTo, "log destination (stderr, stdout, -, or file path)")
}

// Validate checks logging option values before applying them.
func (o Options) Validate() error {
	if o.Verbosity < 0 {
		return fmt.Errorf("logging: -v must be >= 0 (got %d)", o.Verbosity)
	}
	switch strings.ToUpper(strings.TrimSpace(o.StderrThreshold)) {
	case "", "INFO", "WARNING", "ERROR", "FATAL":
		return nil
	default:
		return fmt.Errorf("logging: invalid -stderrthreshold %q (expected INFO, WARNING, ERROR, or FATAL)", o.StderrThreshold)
	}
}

// Configure initializes the global glog flags from opts so daemons using a
// custom flag.FlagSet emit clean logs without "logging before flag.Parse".
func Configure(opts Options) error {
	if err := opts.Validate(); err != nil {
		return err
	}

	// Mark the global flag.CommandLine as parsed so glog never emits
	// "ERROR: logging before flag.Parse".
	if !flag.Parsed() {
		_ = flag.CommandLine.Parse([]string{})
	}

	verbosity := opts.Verbosity
	if opts.Debug && verbosity < 2 {
		verbosity = 2
	} else if opts.Verbose && verbosity < 1 {
		verbosity = 1
	}

	threshold := strings.ToUpper(strings.TrimSpace(opts.StderrThreshold))
	if threshold == "" {
		threshold = "ERROR"
	}
	if opts.Verbose || opts.Debug || verbosity > 0 {
		threshold = "INFO"
	}

	logToStderr := opts.LogToStderr
	alsoLogToStderr := opts.AlsoLogToStderr
	logDir := strings.TrimSpace(opts.LogDir)
	logTo := strings.TrimSpace(opts.LogTo)

	switch strings.ToLower(logTo) {
	case "":
	case "stderr", "stdout", "-":
		logToStderr = true
	default:
		if logDir == "" {
			logDir = filepath.Dir(logTo)
		}
		logToStderr = false
	}

	if logDir != "" {
		if err := os.MkdirAll(logDir, 0o700); err != nil {
			return fmt.Errorf("logging: creating log directory %s: %w", logDir, err)
		}
		if opts.LogTo == "" && opts.LogDir != "" {
			logToStderr = false
		}
	}

	if err := setGlogFlag("log_dir", logDir); err != nil {
		return err
	}
	if err := setGlogFlag("log_link", strings.TrimSpace(opts.LogLink)); err != nil {
		return err
	}
	if err := setGlogFlag("logbuflevel", strconv.Itoa(opts.LogBufLevel)); err != nil {
		return err
	}
	if err := setGlogFlag("logtostderr", strconv.FormatBool(logToStderr)); err != nil {
		return err
	}
	if err := setGlogFlag("alsologtostderr", strconv.FormatBool(alsoLogToStderr)); err != nil {
		return err
	}
	if err := setGlogFlag("stderrthreshold", threshold); err != nil {
		return err
	}
	if err := setGlogFlag("v", strconv.Itoa(verbosity)); err != nil {
		return err
	}
	if opts.VModule != "" {
		if err := setGlogFlag("vmodule", opts.VModule); err != nil {
			return err
		}
	}
	if opts.LogBacktraceAt != "" {
		if err := setGlogFlag("log_backtrace_at", opts.LogBacktraceAt); err != nil {
			return err
		}
	}
	return nil
}

func setGlogFlag(name, value string) error {
	if f := flag.CommandLine.Lookup(name); f != nil {
		if err := flag.CommandLine.Set(name, value); err != nil {
			return fmt.Errorf("logging: setting -%s=%q: %w", name, value, err)
		}
	}
	return nil
}
