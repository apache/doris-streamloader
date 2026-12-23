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
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"doris-streamloader/report"
	"doris-streamloader/result"
)

const successResponse = `{"Status":"Success","TxnId":12,"Label":"test_0_1","NumberTotalRows":2,"NumberLoadedRows":2,"NumberFilteredRows":0,"NumberUnselectedRows":0,"LoadBytes":4}`

func testLoader(url string, workers int) *StreamLoad {
	queues := make([]chan []byte, workers)
	for i := range queues {
		queues[i] = make(chan []byte, 2)
	}
	pool := &sync.Pool{New: func() interface{} { return make([]byte, 0, 1024) }}
	return NewStreamLoad(url, "db", "table", "root", "private-pass", map[string]string{"label": "test"}, queues, pool, StreamLoadOption{Timeout: 2}, report.NewReporter(1, 4, uint64(workers)), &Resp{})
}
func TestSendHTTPOutcomes(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
		want   result.Category
	}{
		{"success", 200, successResponse, result.Success},
		{"failure", 200, `{"Status":"Fail","Message":"bad integer"}`, result.BusinessFailure},
		{"unparseable", 200, `{broken`, result.Unconfirmed},
		{"http_failure", 503, `unavailable`, result.RequestFailure},
		{"publish_timeout", 200, `{"Status":"Publish Timeout"}`, result.Success},
		{"missing_redirect", 307, ``, result.Unconfirmed},
		{"oversized", 200, strings.Repeat("x", 1024*1024+1), result.Unconfirmed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				user, password, ok := r.BasicAuth()
				if !ok || user != "root" || password != "private-pass" {
					t.Error("request authentication changed")
				}
				if r.Header.Get("label") != "test_0_1" {
					t.Errorf("label: %s", r.Header.Get("label"))
				}
				io.Copy(io.Discard, r.Body)
				w.WriteHeader(tc.status)
				io.WriteString(w, tc.body)
			}))
			defer server.Close()
			s := testLoader(server.URL, 1)
			_, err := s.send(s.createUrl(), strings.NewReader("1\n2\n"), 0, 1)
			got := s.loadResp.Results.Summary(0)
			if got.Category != tc.want || (err == nil) != (tc.want == result.Success) {
				t.Fatalf("got %s, error %v", got.Category, err)
			}
			encoded, _ := json.Marshal(got)
			if bytes.Contains(encoded, []byte("private-pass")) {
				t.Fatal("credentials in report")
			}
		})
	}
}
func TestRedirectKeepsBody(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if string(body) != "1\n2\n" {
			t.Errorf("redirect lost body: %q", body)
		}
		io.WriteString(w, successResponse)
	}))
	defer target.Close()
	source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", target.URL)
		w.WriteHeader(307)
	}))
	defer source.Close()
	s := testLoader(source.URL, 1)
	if _, err := s.send(s.createUrl(), strings.NewReader("1\n2\n"), 0, 1); err != nil {
		t.Fatal(err)
	}
	if len(s.loadResp.Results.Summary(0).Tasks) != 1 {
		t.Fatal("redirect counted as second task")
	}
}
func TestTruncatedResponse(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Length", "1000")
		io.WriteString(w, `{"Status":"Success"}`)
	}))
	defer server.Close()
	s := testLoader(server.URL, 1)
	if _, err := s.send(s.createUrl(), strings.NewReader("1\n"), 0, 1); err == nil {
		t.Fatal("read failure reported success")
	}
	if got := s.loadResp.Results.Summary(0); got.Category != result.Unconfirmed || s.loadResp.Results.CanRetry() {
		t.Fatal("response loss must stop retry")
	}
}
func TestConnectionFailure(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	listener.Close()
	s := testLoader("http://"+addr, 1)
	_, err = s.send(s.createUrl(), strings.NewReader("1\n"), 0, 1)
	got := s.loadResp.Results.Summary(0)
	if err == nil || got.Category != result.RequestFailure || !s.loadResp.Results.CanRetry() {
		t.Fatalf("unexpected connection result %+v", got)
	}
}
func TestWorkersRetryIdentityAndCleanup(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("label") != "test_0_3" {
			t.Errorf("retry used wrong task: %s", r.Header.Get("label"))
		}
		io.Copy(io.Discard, r.Body)
		io.WriteString(w, successResponse)
	}))
	defer server.Close()
	s := testLoader(server.URL, 1)
	s.loadResp.Results.Record(0, 3, result.Task{Category: result.BusinessFailure, Retryable: true})
	s.queues[0] <- []byte("1\n2\n")
	close(s.queues[0])
	retry := map[int]int{0: 3}
	s.Load(1, 100, 100, &retry)
	done := make(chan struct{})
	go func() { s.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not terminate")
	}
	got := s.loadResp.Results.Summary(0)
	if len(got.Tasks) != 1 || got.Tasks[0].Attempts != 2 || *got.Confirmed.LoadedRows != 2 {
		t.Fatalf("retry double-counted or wrong identity: %+v", got)
	}
	if atomic.LoadUint64(&s.report.FinishedWorkers) != 1 || atomic.LoadUint64(&s.report.TotalWorkers) != 1 {
		t.Fatal("worker lifecycle counters")
	}
}
func TestEarlyRejectionStopsPipe(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(401) }))
	defer server.Close()
	s := testLoader(server.URL, 1)
	// No source data arrives. The worker must cancel its waiting pipe writer.
	retry := map[int]int{}
	s.Load(1, 100, 100, &retry)
	done := make(chan struct{})
	go func() { s.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("pipe writer leaked")
	}
	if len(s.report.FailedWorkers) != 1 || atomic.LoadUint64(&s.report.FinishedWorkers) != 1 {
		t.Fatal("failure counted incorrectly")
	}
}
func TestUnconfirmedWaitDoesNotRetry(t *testing.T) {
	s := testLoader("http://unused", 1)
	s.loadResp.Results.Record(0, 1, result.Task{Category: result.Unconfirmed})
	s.report.FailedWorkers[0] = 1
	info := &LoadInfo{Output: "json", NeedRetry: true, RetryTimes: 3}
	retry := map[int]int{}
	s.Wait(info, 0, &retry, time.Now())
	if info.NeedRetry || s.loadResp.ExitStatus != 2 {
		t.Fatal("unsafe retry")
	}
	summary := s.loadResp.Results.Summary(0)
	if summary.Category != result.Unconfirmed {
		t.Fatal("incorrect report")
	}
}
func TestParallelBatches(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		fmt.Fprint(w, successResponse)
	}))
	defer server.Close()
	s := testLoader(server.URL, 3)
	for _, q := range s.queues {
		q <- []byte("1\n2\n")
		close(q)
	}
	retry := map[int]int{}
	s.Load(3, 100, 100, &retry)
	s.wg.Wait()
	if got := s.loadResp.Results.Summary(0); got.SuccessfulTasks != 3 || *got.Confirmed.LoadedRows != 6 {
		t.Fatalf("incorrect parallel totals %+v", got)
	}
}
