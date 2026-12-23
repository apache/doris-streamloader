// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package main

import (
	"doris-streamloader/precheck"
	"doris-streamloader/result"
	"errors"
	flagpkg "flag"
	"fmt"
	"io"
	"math"
	neturl "net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"doris-streamloader/loader"
	file "doris-streamloader/reader"
	"doris-streamloader/report"
	"doris-streamloader/utils"

	log "github.com/sirupsen/logrus"
)

const (
	fileBufferSize              = 16 * 1024 * 1024 // 16MB
	bufferSize                  = 1 * 1024 * 1024  // 1MB
	defaultQueueSize            = 100
	defaultTimeout              = 60 * 60 * 10
	defaultBatchRows            = 4096
	defaultBatchBytes           = 943718400
	defaultMaxBytesPerTask      = 9663676416
	defaultReportDuration       = 1
	defaultMaxRetryTimes        = 3
	defaultRetryInterval        = 60
	defaultDiskThroughput       = 800 // 800MB/s
	defaultStreamLoadThroughput = 100 // 100MB/s
)

var (
	sourceFilePaths string

	url       string
	dbName    string
	tableName string
	userName  string
	password  string
	compress  bool
	header    string
	headers   map[string]string

	timeout int

	batchRows              int
	batchBytes             int
	maxRowsPerTask         int
	maxBytesPerTask        int
	debug                  bool
	workers                int
	enableConcurrency      bool
	diskThroughput         int
	streamLoadThroughput   int
	checkUTF8              bool
	reportDuration         int
	retry                  string
	maxRetryTimes          int
	retryInterval          int
	retryInfo              map[int]int
	outputFormat           string
	precheckMode           string
	precheckRecords        int64
	precheckMaxRecordBytes int
	checkConfig            precheck.Config
	cliRedactor            *utils.Redactor
	showVersion            bool
	queueSize              int
	lineDelimiter          byte = '\n'
	bufferPool                  = sync.Pool{
		New: func() interface{} {
			return make([]byte, 0, bufferSize)
		},
	}
	loadInfo  *loader.LoadInfo
	loadResp  *loader.Resp
	startTime time.Time
)

func initFlags(args []string) error {
	headers = nil
	checkConfig = precheck.Config{}
	flag := flagpkg.NewFlagSet("doris-streamloader", flagpkg.ContinueOnError)
	flag.SetOutput(io.Discard)
	flag.StringVar(&sourceFilePaths, "source_file", "", "source file paths")
	flag.StringVar(&url, "url", "", "url")
	flag.StringVar(&dbName, "db", "", "db name")
	flag.StringVar(&tableName, "table", "", "table name")
	flag.StringVar(&userName, "u", "root", "username")
	flag.StringVar(&password, "p", "", "password")
	flag.StringVar(&header, "header", "", "header")
	flag.BoolVar(&compress, "compress", false, "compress")
	flag.IntVar(&timeout, "timeout", defaultTimeout, "connect/read/write timeout seconds for rw and wait fe/be header") // 10h
	flag.IntVar(&batchRows, "batch", defaultBatchRows, "batch row size")
	flag.IntVar(&batchBytes, "batch_byte", defaultBatchBytes, "batch byte size")
	flag.IntVar(&maxBytesPerTask, "max_byte_per_task", defaultMaxBytesPerTask, "max byte per task") // 100G
	flag.IntVar(&workers, "workers", 0, "workers")
	flag.IntVar(&diskThroughput, "disk_throughput", defaultDiskThroughput, "disk throughput")
	flag.IntVar(&streamLoadThroughput, "streamload_throughput", defaultStreamLoadThroughput, "estimate streamload throughput")
	flag.BoolVar(&checkUTF8, "check_utf8", true, "check utf8")
	flag.IntVar(&reportDuration, "report_duration", defaultReportDuration, "report duration") // 1s
	flag.StringVar(&retry, "auto_retry", "", "retry failure")
	flag.IntVar(&maxRetryTimes, "auto_retry_times", defaultMaxRetryTimes, "retry failure")
	flag.IntVar(&retryInterval, "auto_retry_interval", defaultRetryInterval, "retry failure")
	flag.BoolVar(&debug, "debug", false, "enable debug")
	flag.BoolVar(&showVersion, "version", false, "Display the version")
	flag.IntVar(&queueSize, "queue_size", defaultQueueSize, "memory queue size")

	flag.StringVar(&outputFormat, "output", "text", "final result format: text or json (logs go to stderr)")
	flag.StringVar(&precheckMode, "precheck", "full", "full or sample: validate before importing (full reads input once before normal upload)")
	flag.Int64Var(&precheckRecords, "precheck_records", 0, "explicit first N records per file, only in sample mode; imports the entire input")
	flag.IntVar(&precheckMaxRecordBytes, "precheck_max_record_bytes", precheck.DefaultMaxRecordBytes, "maximum bytes in a checked record, including delimiter")
	parseErr := flag.Parse(args)
	// Recover output selection after a parse error without treating another option's
	// value (for example a password) as an output flag.
	if parseErr != nil {
		outputFormat = requestedOutput(flag, args)
	}

	// Initialize redaction before configuration diagnostics can log user input.
	sensitiveHeaders := make(map[string]string)
	for _, item := range strings.Split(header, "?") {
		parts := strings.SplitN(item, ":", 2)
		if len(parts) == 2 {
			sensitiveHeaders[parts[0]] = parts[1]
		}
	}
	logLevel := "info"
	if debug {
		logLevel = "debug"
	}
	cliRedactor = utils.NewRedactor(userName, password, sensitiveHeaders)
	utils.InitLog(logLevel, cliRedactor)
	if outputFormat != "text" && outputFormat != "json" {
		return errors.New("output must be text or json")
	}
	if errors.Is(parseErr, flagpkg.ErrHelp) {
		flag.SetOutput(os.Stdout)
		flag.PrintDefaults()
		return flagpkg.ErrHelp
	}
	if parseErr != nil {
		return precheck.Option("arguments", "Cannot parse command-line options; check --help for names and value types.")
	}
	if len(flag.Args()) > 0 {
		return precheck.Option("arguments", "Unexpected positional arguments.")
	}
	if showVersion {
		fmt.Printf("version %s, git commit %s\n", Version, GitCommit)
		return flagpkg.ErrHelp
	}
	limitSet := false
	flag.Visit(func(f *flagpkg.Flag) {
		if f.Name == "precheck_records" {
			limitSet = true
		}
	})
	checkConfig = precheck.Config{Mode: precheckMode, Limit: precheckRecords, LimitSet: limitSet, MaxRecordBytes: precheckMaxRecordBytes, CheckUTF8: checkUTF8}
	if issue := paramCheck(); issue != nil {
		return issue
	}

	loadInfo = &loader.LoadInfo{
		Output:               outputFormat,
		SourceFilePaths:      sourceFilePaths,
		Url:                  url,
		DbName:               dbName,
		TableName:            tableName,
		UserName:             userName,
		Password:             password,
		Compress:             compress,
		Headers:              headers,
		Timeout:              timeout,
		BatchRows:            batchRows,
		BatchBytes:           batchBytes,
		MaxBytesPerTask:      maxBytesPerTask,
		Debug:                debug,
		Workers:              workers,
		DiskThroughput:       diskThroughput,
		StreamLoadThroughput: streamLoadThroughput,
		CheckUTF8:            checkUTF8,
		ReportDuration:       reportDuration,
		NeedRetry:            true,
		RetryTimes:           maxRetryTimes,
		RetryInterval:        retryInterval,
	}

	loadResp = &loader.Resp{LoadFiles: []string{}}
	if debug {
		log.Debugf("source_file=%s url=%s db=%s table=%s workers=%d output=%s", sourceFilePaths, url, dbName, tableName, workers, outputFormat)
		log.Debug("Credentials and request headers are omitted from debug output.")
	}
	return nil
}

func requestedOutput(fs *flagpkg.FlagSet, args []string) string {
	format := "text"
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			break
		}
		if !strings.HasPrefix(arg, "-") {
			continue
		}
		name, value, assigned := strings.Cut(strings.TrimLeft(arg, "-"), "=")
		option := fs.Lookup(name)
		if option == nil {
			continue
		}
		boolean, ok := option.Value.(interface{ IsBoolFlag() bool })
		if !assigned && !(ok && boolean.IsBoolFlag()) {
			if i+1 == len(args) {
				if name == "output" {
					return ""
				}
				break
			}
			i++
			value = args[i]
		}
		if name == "output" {
			format = value
		}
	}
	return format
}

//go:generate go run gen_version.go
func paramCheck() *precheck.Issue {
	for _, p := range []struct{ name, value string }{{"source_file", sourceFilePaths}, {"url", url}, {"db", dbName}, {"table", tableName}} {
		if strings.TrimSpace(p.value) == "" {
			return precheck.Option(p.name, "Required option is missing.")
		}
	}
	u, err := neturl.Parse(url)
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") || u.RawQuery != "" || u.Fragment != "" {
		return precheck.Option("url", "Expected an HTTP/HTTPS endpoint without query or fragment.")
	}
	for _, p := range []struct {
		name  string
		value int
	}{{"timeout", timeout}, {"batch", batchRows}, {"batch_byte", batchBytes}, {"max_byte_per_task", maxBytesPerTask}, {"queue_size", queueSize}, {"disk_throughput", diskThroughput}, {"streamload_throughput", streamLoadThroughput}, {"report_duration", reportDuration}} {
		if p.value <= 0 {
			return precheck.Option(p.name, "Expected a positive integer.")
		}
	}
	for _, p := range []struct {
		name  string
		value int
	}{{"workers", workers}, {"auto_retry_times", maxRetryTimes}, {"auto_retry_interval", retryInterval}} {
		if p.value < 0 {
			return precheck.Option(p.name, "Expected a nonnegative integer.")
		}
	}
	for _, p := range []struct {
		name  string
		value int
	}{{"timeout", timeout}, {"report_duration", reportDuration}, {"auto_retry_interval", retryInterval}} {
		if int64(p.value) > math.MaxInt64/int64(time.Second) {
			return precheck.Option(p.name, "Seconds exceed the supported duration range.")
		}
	}
	var issue *precheck.Issue
	headers, issue = precheck.ParseHeaders(header)
	if issue != nil {
		return issue
	}
	checkConfig, issue = precheck.Normalize(checkConfig, headers, compress)
	if issue != nil {
		return issue
	}
	lineDelimiter = checkConfig.Delimiter
	enableConcurrency = checkConfig.Format == "csv"
	retryInfo = map[int]int{}
	if retry != "" {
		for _, entry := range strings.Split(retry, ";") {
			parts := strings.Split(entry, ",")
			if len(parts) != 2 {
				return precheck.Option("auto_retry", "Expected worker,task entries separated by semicolons.")
			}
			// Retain the existing base-20 retry index format for compatibility.
			w, e1 := strconv.ParseInt(parts[0], 20, 0)
			task, e2 := strconv.ParseInt(parts[1], 20, 0)
			if e1 != nil || e2 != nil || w < 0 || task < 1 {
				return precheck.Option("auto_retry", "Invalid worker or task index.")
			}
			if _, ok := retryInfo[int(w)]; ok {
				return precheck.Option("auto_retry", "Duplicate worker index.")
			}
			retryInfo[int(w)] = int(task)
		}
	}
	return nil
}

func calculateAndCheckWorkers(size int64) {
	if workers > 0 {
		return
	}

	if !enableConcurrency {
		loadInfo.Workers = 1
		workers = 1
		return
	}

	ratio := float64(size) / float64(maxBytesPerTask)
	tmpWorkers := 0

	if ratio > 0.0 && ratio <= 0.001 {
		tmpWorkers = 1
	} else if ratio > 0.001 && ratio <= 0.01 {
		tmpWorkers = 2
	} else if ratio > 0.01 && ratio <= 0.1 {
		tmpWorkers = 4
	} else {
		tmpWorkers = 8
	}
	tmpWorkers = int(math.Max(1, math.Min(float64(tmpWorkers), float64(diskThroughput)/float64(streamLoadThroughput))))

	log.Infof("worker number is %d, which is <= 0, trigger automatic inference. Final worker number is %d", workers, tmpWorkers)
	workers = tmpWorkers
	loadInfo.Workers = workers
}

func createStreamLoad(report *report.Reporter, queues []chan []byte) *loader.StreamLoad {
	// create StreamLoadOption && StreamLoad from flags
	streamLoadOption := loader.StreamLoadOption{
		Compress:  compress,
		CheckUTF8: checkUTF8,
		Timeout:   timeout,
	}
	return loader.NewStreamLoad(url, dbName, tableName, userName, password, headers, queues, &bufferPool, streamLoadOption, report, loadResp)
}

func createQueues(queues *[]chan []byte) {
	for i := 0; i < workers; i++ {
		*queues = append(*queues, make(chan []byte, queueSize))
	}
}

// executeImport calls scan exactly once, before any workers or retry attempts.
// Injecting the scanner makes ordering and retry reuse observable in tests.
func executeImport(scan func([]precheck.Source, precheck.Config) precheck.Result) result.Summary {
	sources, issue := precheck.ResolveSourceFiles(sourceFilePaths)
	checked := precheck.NewResult(checkConfig)
	if issue != nil {
		checked.Add(issue)
		return finishSummary(checked, false, nil, nil)
	}
	log.Info("Prechecking local input before starting Stream Load workers")
	checked = scan(sources, checkConfig)
	if checked.Status != "passed" {
		return finishSummary(checked, false, nil, nil)
	}
	size := int64(0)
	for _, s := range sources {
		size += s.Info.Size()
	}
	calculateAndCheckWorkers(size)
	for worker := range retryInfo {
		if worker >= workers {
			checked.Add(precheck.Option("auto_retry", "Worker index exceeds the configured worker count."))
			return finishSummary(checked, false, nil, nil)
		}
	}
	started := false
	var localIssues []precheck.Issue
	startTime = time.Now()
	for retryCount := 0; ; retryCount++ {
		if issue = precheck.VerifySources(sources); issue != nil {
			if !started {
				checked.Add(issue)
			} else {
				localIssues = append(localIssues, *issue)
			}
			break
		}
		var queues []chan []byte
		createQueues(&queues)
		reader := file.NewFileReader(sources, batchRows, batchBytes, fileBufferSize, &queues, &bufferPool)
		reporter := report.NewReporter(reportDuration, size, uint64(workers))
		streamLoad := createStreamLoad(reporter, queues)
		maxRowsPerTask = math.MinInt32
		started = true
		streamLoad.Load(workers, maxRowsPerTask, maxBytesPerTask, &retryInfo)
		reporter.Report()
		readIssue := reader.Read(reporter, workers, maxBytesPerTask, &retryInfo, loadResp, retryCount, lineDelimiter)
		reader.Close()
		if readIssue != nil {
			localIssues = append(localIssues, *readIssue)
			loadInfo.RetryTimes = 0
		}
		streamLoad.Wait(loadInfo, retryCount, &retryInfo, startTime)
		reporter.CloseWait()
		if readIssue != nil || !loadInfo.NeedRetry || retryCount >= loadInfo.RetryTimes-1 {
			break
		}
		time.Sleep(time.Duration(loadInfo.RetryInterval) * time.Second)
	}
	return finishSummary(checked, started, loadResp.Results, localIssues)
}
func finishSummary(checked precheck.Result, started bool, collector *result.Collector, localIssues []precheck.Issue) result.Summary {
	s := result.Summary{SchemaVersion: 2, Category: result.InputError, Tasks: []result.Task{}}
	if collector != nil {
		s = collector.Summary(time.Since(startTime).Milliseconds())
	}
	s.Precheck = &checked
	s.ImportStarted = started
	s.LocalIssues = localIssues
	if len(localIssues) > 0 && s.UnconfirmedTasks == 0 {
		s.Category = result.InputError
	}
	if !started {
		s.Scope = "No Stream Load workers started; no import requests were sent."
	}
	options := map[string]string{}
	for _, key := range []string{"format", "columns", "column_separator", "line_delimiter", "enclose", "escape", "read_json_by_line", "strip_outer_array", "strict_mode", "max_filter_ratio"} {
		if v, ok := headers[key]; ok {
			options[key] = cliRedactor.Redact(v)
		}
	}
	s.Context = &result.Context{Endpoint: cliRedactor.Redact(url), Database: cliRedactor.Redact(dbName), Table: cliRedactor.Redact(tableName), Options: options}
	s.Precheck.Redact(cliRedactor.Redact)
	for i := range s.LocalIssues {
		s.LocalIssues[i].File = cliRedactor.Redact(s.LocalIssues[i].File)
	}
	return s
}
func run(args []string) int {
	err := initFlags(args)
	if errors.Is(err, flagpkg.ErrHelp) {
		return 0
	}
	var summary result.Summary
	if err != nil {
		var issue *precheck.Issue
		if !errors.As(err, &issue) {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		checked := precheck.NewResult(precheck.Config{Mode: precheckMode, Limit: precheckRecords})
		checked.Add(issue)
		summary = finishSummary(checked, false, nil, nil)
	} else {
		summary = executeImport(precheck.Scan)
	}
	if err := summary.Write(os.Stdout, outputFormat); err != nil {
		log.Error("Cannot write final report")
		return 1
	}
	return summary.ExitCode()
}
func main() { os.Exit(run(os.Args[1:])) }
