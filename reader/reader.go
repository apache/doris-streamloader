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

package file

import (
	"bufio"
	"doris-streamloader/loader"
	"doris-streamloader/precheck"
	"doris-streamloader/report"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

type FileReader struct {
	batchRows  int
	batchBytes int
	bufferSize int
	queues     *[]chan []byte
	sources    []precheck.Source
	pool       *sync.Pool
}

func NewFileReader(sources []precheck.Source, batchRows, batchBytes, bufferSize int, queues *[]chan []byte, pool *sync.Pool) *FileReader {
	return &FileReader{batchRows: batchRows, batchBytes: batchBytes, bufferSize: bufferSize, queues: queues, sources: sources, pool: pool}
}

// Read keeps batch/task assignment identical across attempts, including skipped
// batches and the final partial batch. File handles are closed on every path.
func (f *FileReader) Read(reporter *report.Reporter, workers, maxBytesPerTask int, retryInfo *map[int]int, loadResp *loader.Resp, retryCount int, lineDelimiter byte) *precheck.Issue {
	index, count := 0, f.batchRows
	data := f.pool.Get().([]byte)[:0]
	defer func() {
		if data != nil {
			f.pool.Put(data[:0])
		}
	}()
	remaining := make([]int, workers)
	task := make([]int, workers)
	for i := range task {
		remaining[i] = maxBytesPerTask
		task[i] = 1
	}
	flush := func() {
		worker := index % workers
		reporter.Lock.Lock()
		_, failed := reporter.FailedWorkers[worker]
		reporter.Lock.Unlock()
		resume, selected := (*retryInfo)[worker]
		send := !failed && (len(*retryInfo) == 0 || (selected && task[worker] >= resume))
		size := len(data)
		if send && f.sendToQueue(reporter, data, worker) {
			data = nil
		}
		if data != nil {
			f.pool.Put(data[:0])
		}
		reporter.IncrSendBytes(int64(size))
		remaining[worker] -= size
		if remaining[worker] <= 0 {
			remaining[worker] = maxBytesPerTask
			task[worker]++
		}
		data = f.pool.Get().([]byte)[:0]
		count = f.batchRows
		index++
	}
	for _, source := range f.sources {
		if issue := source.Verify(); issue != nil {
			return issue
		}
		file, err := os.Open(source.Path)
		if err != nil {
			return precheck.IOError(source.Path, err)
		}
		issue := func() *precheck.Issue {
			defer file.Close()
			info, err := file.Stat()
			if err != nil || !os.SameFile(source.Info, info) || info.Size() != source.Info.Size() || !info.ModTime().Equal(source.Info.ModTime()) {
				return precheck.FileIssue("SOURCE_CHANGED", source.Path, "Input changed before it could be read for upload.")
			}
			loadResp.LoadFiles = append(loadResp.LoadFiles, source.Path)
			reader := bufio.NewReaderSize(file, f.bufferSize)
			for {
				if atomic.LoadUint64(&reporter.FinishedWorkers) == atomic.LoadUint64(&reporter.TotalWorkers) {
					return nil
				}
				line, err := reader.ReadBytes(lineDelimiter)
				if err == io.EOF && len(line) == 0 {
					break
				}
				if err != nil && err != io.EOF {
					return precheck.IOError(source.Path, err)
				}
				if err == io.EOF {
					line = append(line, lineDelimiter)
				}
				data = append(data, line...)
				count--
				if retryCount == 0 {
					loadResp.TotalRows++
				}
				if count == 0 || len(data) > f.batchBytes {
					flush()
				}
				if err == io.EOF {
					break
				}
			}
			return source.Verify()
		}()
		if issue != nil {
			return issue
		}
	}
	if len(data) > 0 {
		flush()
	}
	return nil
}
func (f *FileReader) sendToQueue(reporter *report.Reporter, data []byte, worker int) bool {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		reporter.Lock.Lock()
		_, failed := reporter.FailedWorkers[worker]
		reporter.Lock.Unlock()
		if failed || atomic.LoadUint64(&reporter.FinishedWorkers) == atomic.LoadUint64(&reporter.TotalWorkers) {
			return false
		}
		select {
		case (*f.queues)[worker] <- data:
			return true
		case <-ticker.C:
		}
	}
}
func (f *FileReader) Close() {
	for _, queue := range *f.queues {
		close(queue)
	}
}
