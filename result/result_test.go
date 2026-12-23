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

package result

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"

	"doris-streamloader/utils"
)

func TestResponseFixtures(t *testing.T) {
	data, err := os.ReadFile("testdata/responses.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixtures []struct {
		Name       string   `json:"name"`
		HTTPStatus int      `json:"http_status"`
		Body       string   `json:"body"`
		Category   Category `json:"category"`
		Code       string   `json:"code"`
		Retryable  bool     `json:"retryable"`
		Error      string   `json:"error"`
		NotSent    bool     `json:"not_sent"`
	}
	if err = json.Unmarshal(data, &fixtures); err != nil {
		t.Fatal(err)
	}
	if len(fixtures) < 10 {
		t.Fatal("at least ten fixtures required")
	}
	redact := utils.NewRedactor("root", "top-secret", map[string]string{"Authorization": "Bearer auth-secret"})
	for _, f := range fixtures {
		t.Run(f.Name, func(t *testing.T) {
			o := Observation{HTTPStatus: f.HTTPStatus, Body: []byte(f.Body), NotSent: f.NotSent}
			if f.Error != "" {
				o.Err = errors.New(f.Error)
			}
			got := Classify(o, redact)
			if got.Category != f.Category || got.Code != f.Code || got.Retryable != f.Retryable {
				t.Fatalf("classification: %+v", got)
			}
			if (got.Failure() == nil) != (f.Category == Success) {
				t.Fatal("failure propagation")
			}
			if got.Documentation == "" || got.Explanation == "" {
				t.Fatal("missing explanation")
			}
			var want Response
			if err := json.Unmarshal([]byte(f.Body), &want); err == nil {
				if !reflect.DeepEqual(got.Response.LoadedRows, want.LoadedRows) || got.Response.Status != want.Status || got.Response.ExistingJobStatus != want.ExistingJobStatus || !reflect.DeepEqual(got.Response.TxnID, want.TxnID) {
					t.Fatal("response fields not preserved")
				}
			}
			if f.HTTPStatus == 0 && got.HTTPStatus != nil {
				t.Fatal("missing HTTP status must remain null")
			}
			if f.Name == "missing_counters" && got.Response.LoadedRows != nil {
				t.Fatal("missing is not zero")
			}
			if f.Name == "publish_timeout" && !got.VisibilityDelayed {
				t.Fatal("missing visibility warning")
			}
			if f.Name == "credentials" {
				encoded, _ := json.Marshal(got)
				for _, secret := range []string{"top-secret", "auth-secret", "remote-secret"} {
					if bytes.Contains(encoded, []byte(secret)) {
						t.Fatalf("leaked %s", secret)
					}
				}
			}
		})
	}
}

func successful(rows int64) Task {
	zero := int64(0)
	return Task{Category: Success, Response: Response{Status: "Success", LoadedRows: &rows, FilteredRows: &zero, UnselectedRows: &zero, LoadBytes: &zero}}
}
func TestCollectorRetriesAndOutput(t *testing.T) {
	c := &Collector{}
	c.Record(0, 2, Task{Category: BusinessFailure, Retryable: true})
	c.Record(0, 2, successful(3))
	c.Record(0, 1, successful(2))
	s := c.Summary(123)
	if *s.Confirmed.LoadedRows != 5 || s.SuccessfulTasks != 2 || s.Tasks[1].Attempts != 2 || s.Tasks[0].Task != 1 {
		t.Fatalf("incorrect totals/order: %+v", s)
	}
	var plain, machine bytes.Buffer
	if err := s.Write(&plain, "text"); err != nil {
		t.Fatal(err)
	}
	if err := s.Write(&machine, "json"); err != nil {
		t.Fatal(err)
	}
	// Text ends in the same JSON document, so fields cannot drift between modes.
	if !strings.HasSuffix(plain.String(), machine.String()) {
		t.Fatal("output modes disagree")
	}
	var decoded Summary
	if err := json.Unmarshal(machine.Bytes(), &decoded); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(decoded, s) {
		t.Fatal("JSON round trip changed report")
	}
	if s.ExitCode() != 0 {
		t.Fatal("success exit code")
	}
	c.Record(1, 1, Task{Category: BusinessFailure, Response: Response{LoadedRows: new(int64)}, Retryable: true})
	s = c.Summary(0)
	if s.ExitCode() != 1 || *s.Confirmed.LoadedRows != 5 {
		t.Fatal("failed batches must not affect committed totals")
	}
	c.Record(2, 1, Task{Category: Unconfirmed})
	if c.CanRetry() || c.Summary(0).ExitCode() != 2 {
		t.Fatal("uncertain batches must stop retries")
	}
}
func TestMissingTotalsAndEmptyRun(t *testing.T) {
	c := &Collector{}
	if c.Summary(0).Category != Unconfirmed {
		t.Fatal("empty run cannot prove success")
	}
	c.Record(0, 1, Task{Category: Success})
	c.Record(0, 2, successful(5))
	if c.Summary(0).Confirmed.LoadedRows != nil {
		t.Fatal("incomplete counters cannot produce exact totals")
	}
}
func TestCollectorConcurrent(t *testing.T) {
	c := &Collector{}
	var wg sync.WaitGroup
	for worker := 0; worker < 10; worker++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for task := 1; task <= 20; task++ {
				c.Record(w, task, successful(1))
				_ = c.Summary(0)
				_ = c.CanRetry()
			}
		}(worker)
	}
	wg.Wait()
	if *c.Summary(0).Confirmed.LoadedRows != 200 {
		t.Fatal("lost results")
	}
}
func TestResponseExcerptBounded(t *testing.T) {
	body, _ := json.Marshal(map[string]string{"Status": "Success", "Message": strings.Repeat("x", 10000)})
	got := Classify(Observation{HTTPStatus: 200, Body: body}, nil)
	if !got.ResponseTruncated || len(got.RawResponse) != 4096 {
		t.Fatal("unbounded excerpt")
	}
}

func TestRedactionDoesNotChangeClassification(t *testing.T) {
	got := Classify(Observation{HTTPStatus: 200, Body: []byte(`{"Status":"Success"}`)}, utils.NewRedactor("root", "Success", nil))
	if got.Category != Success {
		t.Fatal("redaction changed status interpretation")
	}
}
