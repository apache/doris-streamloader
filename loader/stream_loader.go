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

package loader

import (
	"doris-streamloader/report"
	"doris-streamloader/result"
	"doris-streamloader/utils"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/pierrec/lz4/v4"
	log "github.com/sirupsen/logrus"
)

type StreamLoadOption struct {
	Compress  bool
	CheckUTF8 bool
	Timeout   int
}

type StreamLoad struct {
	url       string
	dbName    string
	tableName string
	userName  string
	password  string
	headers   map[string]string

	queues []chan []byte
	pool   *sync.Pool
	wg     sync.WaitGroup
	report *report.Reporter

	redact   *utils.Redactor
	loadResp *Resp
	StreamLoadOption
}

// Resp retains file-reader bookkeeping and the cross-attempt result collector.
type Resp struct {
	TotalRows  uint64
	LoadFiles  []string
	Results    *result.Collector
	ExitStatus int
}

type ReadOption struct {
	maxBytesPerTask int
	workerIndex     int
	taskIndex       int
}

type LoadInfo struct {
	Output               string
	SourceFilePaths      string
	Url                  string
	DbName               string
	TableName            string
	UserName             string
	Password             string
	Compress             bool
	Headers              map[string]string
	Timeout              int
	BatchRows            int
	BatchBytes           int
	MaxBytesPerTask      int
	Debug                bool
	Workers              int
	DiskThroughput       int
	StreamLoadThroughput int
	CheckUTF8            bool
	ReportDuration       int
	NeedRetry            bool
	RetryTimes           int
	RetryInterval        int
}

// create stream load from flags
func NewStreamLoad(url, dbName, tableName, userName, password string, headers map[string]string, queues []chan []byte, pool *sync.Pool, option StreamLoadOption, report *report.Reporter, loadResp *Resp) *StreamLoad {
	if loadResp.Results == nil {
		loadResp.Results = &result.Collector{}
	}
	return &StreamLoad{
		redact:           utils.NewRedactor(userName, password, headers),
		url:              url,
		dbName:           dbName,
		tableName:        tableName,
		userName:         userName,
		password:         password,
		headers:          headers,
		queues:           queues,
		pool:             pool,
		wg:               sync.WaitGroup{},
		report:           report,
		loadResp:         loadResp,
		StreamLoadOption: option,
	}
}

// stream load create url
func (s *StreamLoad) createUrl() string {
	return fmt.Sprintf("%s/api/%s/%s/_stream_load", s.url, s.dbName, s.tableName)
}

// stream load create http request with string data
func (s *StreamLoad) createRequest(url string, reader io.Reader, workerIndex int, taskIndex int) (req *http.Request, err error) {
	req, err = http.NewRequest("PUT", url, reader)
	if err != nil {
		return
	}

	// set auth
	req.SetBasicAuth(s.userName, s.password)
	req.Header.Set("Expect", "100-continue")
	req.Header.Set("Content-Type", "text/plain")
	for k, v := range s.headers {
		req.Header.Set(k, v)
		// If a label has already been set in the headers, to prevent conflicts,
		//generate a unique label by combining the original label, worker index, and task index.
		if strings.EqualFold(k, "label") {
			var builder strings.Builder
			builder.WriteString(v)
			builder.WriteString("_")
			builder.WriteString(strconv.Itoa(workerIndex))
			builder.WriteString("_")
			builder.WriteString(strconv.Itoa(taskIndex))

			req.Header.Set("label", builder.String())
		}

	}

	if s.Compress {
		req.Header.Set("Content-Encoding", "lz4")
		req.Header.Set("compress_type", "LZ4")
	}

	return
}

// read data from queue, write data to pipe pw
func (s *StreamLoad) readData(isEOS *atomic.Bool, rawWriter *io.PipeWriter, readOption *ReadOption, cancel <-chan struct{}) {
	defer rawWriter.Close()

	var writer io.Writer = rawWriter
	if s.Compress {
		// cWriter := gzip.NewWriter(rawWriter)
		cWriter := lz4.NewWriter(rawWriter)

		defer cWriter.Close()
		writer = cWriter
	}

	max_bytes_rows := readOption.maxBytesPerTask

	for {
		if max_bytes_rows <= 0 {
			break
		}

		// get data
		var data []byte
		var ok bool
		select {
		case <-cancel:
			return
		case data, ok = <-s.queues[readOption.workerIndex]:
		}
		if !ok {
			isEOS.Store(true)
			break
		}

		max_bytes_rows -= len(data)

		// write all data to writer
		// s := string(data)
		// println(s)
		// println("xxxxxxxx")
		// if _, err := writer.Write([]byte(s)); err != nil {
		// 	panic(err)
		// }
		// var a string
		// TODO(Drogon): delete or valid
		var validUTF8Buffer []byte
		if s.CheckUTF8 {
			if utf8.Valid(data) {
				validUTF8Buffer = data
			} else {
				validUTF8Buffer = s.toValidUTF8(data)
				defer s.pool.Put(validUTF8Buffer[:0])
				log.Error("The byte slice is not valid UTF-8 encoding")
			}
		} else {
			validUTF8Buffer = data
		}
		// b := []byte(string([]rune(string(data))))
		// b := []byte(string(data))
		// strings.ToValidUTF8("a\xc5z", "")
		if _, err := writer.Write(validUTF8Buffer); err != nil {
			log.Errorf("send error: %v", err)
			return
		}

		s.pool.Put(data[:0])
	}
}

// Every terminal path records an observation, including unreadable responses.
func (s *StreamLoad) send(url string, reader io.Reader, workerIndex int, taskIndex int) (response *http.Response, sendErr error) {
	observation := result.Observation{}
	requestLabel := ""
	defer func() {
		task := result.Classify(observation, s.redact)
		task.RequestLabel = s.redact.Redact(requestLabel)
		s.loadResp.Results.Record(workerIndex, taskIndex, task)
		sendErr = task.Failure()
		log.Infof("worker %d task %d: %s; %s", workerIndex, taskIndex, task.Code, task.Explanation)
	}()
	client := &http.Client{CheckRedirect: func(req *http.Request, via []*http.Request) error { return http.ErrUseLastResponse }, Timeout: time.Duration(s.Timeout) * time.Second}
	realURL := url
	for redirects := 0; redirects <= 10; redirects++ {
		req, err := s.createRequest(realURL, reader, workerIndex, taskIndex)
		if err != nil {
			observation.Err = err
			observation.NotSent = redirects == 0
			return nil, err
		}
		requestLabel = req.Header.Get("label")
		response, err = client.Do(req)
		if err != nil {
			observation.Err = err
			var operation *net.OpError
			observation.NotSent = redirects == 0 && errors.As(err, &operation) && operation.Op == "dial"
			return response, err
		}
		observation.HTTPStatus = response.StatusCode
		// A broken server must not exhaust memory with an unbounded response.
		const maxResponseBytes = 1024 * 1024
		observation.Body, err = io.ReadAll(io.LimitReader(response.Body, maxResponseBytes+1))
		response.Body.Close()
		if err != nil {
			observation.Err = err
			return response, err
		}
		if len(observation.Body) > maxResponseBytes {
			observation.Err = fmt.Errorf("response exceeds %d bytes", maxResponseBytes)
			return response, observation.Err
		}
		if response.StatusCode != http.StatusTemporaryRedirect {
			return response, nil
		}
		location, err := response.Location()
		if err != nil {
			observation.Err = fmt.Errorf("invalid redirect: %w", err)
			return response, observation.Err
		}
		realURL = location.String()
	}
	observation.Err = fmt.Errorf("too many Stream Load redirects")
	return response, observation.Err
}

// convert []byte to utf-8 valid [] byte, if not valid, replace invalid char with U+FFFD
func (s *StreamLoad) toValidUTF8(b []byte) []byte {
	invalid := []byte("\uFFFD")
	buf := s.pool.Get().([]byte)

	for len(b) > 0 {
		r, size := utf8.DecodeRune(b)
		if r == utf8.RuneError && size == 1 {
			buf = append(buf, invalid...)
		} else {
			buf = append(buf, b[:size]...)
		}
		b = b[size:]
	}

	return buf
}

func (s *StreamLoad) handleSendError(workerIndex int, taskIndex int) {
	s.report.Lock.Lock()
	s.report.FailedWorkers[workerIndex] = taskIndex
	s.report.Lock.Unlock()
}

// StreamLoad executeGetAndSend: get data from queue and send to server
func (s *StreamLoad) executeGetAndSend(maxRowsPerTask int, maxBytesPerTask int, workerIndex int, taskIndex int) {
	defer s.wg.Done()
	defer atomic.AddUint64(&s.report.FinishedWorkers, 1)
	for {
		var isEOS atomic.Bool
		pr, pw := io.Pipe()
		cancel := make(chan struct{})
		writerDone := make(chan struct{})
		go func() {
			defer close(writerDone)
			s.readData(&isEOS, pw, &ReadOption{maxBytesPerTask: maxBytesPerTask, workerIndex: workerIndex, taskIndex: taskIndex}, cancel)
		}()
		_, err := s.send(s.createUrl(), NopCloser(pr), workerIndex, taskIndex)
		close(cancel)
		pr.Close()
		<-writerDone
		if err != nil {
			s.handleSendError(workerIndex, taskIndex)
			log.Errorf("worker %d task %d: %v", workerIndex, taskIndex, err)
			return
		}
		if isEOS.Load() {
			return
		}
		taskIndex++
	}
}

func (s *StreamLoad) ExecuteGetAndSend(maxRowsPerTask int, maxBytesPerTask int, workerIndex int) {
	s.wg.Add(1)
	go s.executeGetAndSend(maxRowsPerTask, maxBytesPerTask, workerIndex, 1)
}

func (s *StreamLoad) Load(workers int, maxRowsPerTask int, maxBytesPerTask int, retryInfo *map[int]int) {
	if len(*retryInfo) > 0 {
		atomic.StoreUint64(&s.report.TotalWorkers, uint64(len(*retryInfo)))
		for workerIndex, taskIndex := range *retryInfo {
			s.wg.Add(1)
			go s.executeGetAndSend(maxRowsPerTask, maxBytesPerTask, workerIndex, taskIndex)
		}
	} else {
		for i := 0; i < workers; i++ {
			s.ExecuteGetAndSend(maxRowsPerTask, maxBytesPerTask, i)
		}
	}
}

// Wait joins workers and decides whether another attempt is safe. The caller renders the report.
func (s *StreamLoad) Wait(loadInfo *LoadInfo, retryCount int, retryInfo *map[int]int, startTime time.Time) {
	s.wg.Wait()
	if len(s.report.FailedWorkers) > 0 && s.loadResp.Results.CanRetry() && retryCount < loadInfo.RetryTimes-1 {
		log.Infof("Auto retrying, attempt %d, waiting %ds", retryCount+2, loadInfo.RetryInterval)
		*retryInfo = make(map[int]int)
		for worker, task := range s.report.FailedWorkers {
			(*retryInfo)[worker] = task
		}
		s.loadResp.LoadFiles = []string{}
		return
	}
	if len(s.report.FailedWorkers) > 0 {
		log.Warn("Load stopped. Inspect the per-batch result and confirm any uncertain transaction before retrying. Credentials are intentionally omitted from diagnostics.")
	}
	s.loadResp.ExitStatus = s.loadResp.Results.Summary(time.Since(startTime).Milliseconds()).ExitCode()
	loadInfo.NeedRetry = false
}
