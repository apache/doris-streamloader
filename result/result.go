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

// Package result classifies Stream Load observations without performing I/O.
package result

import (
	"encoding/json"
	"fmt"
	"strings"

	"doris-streamloader/utils"
)

type Category string

const (
	Success         Category = "success"
	InputError      Category = "input_error"
	BusinessFailure Category = "business_failure"
	RequestFailure  Category = "request_failure"
	Unconfirmed     Category = "unconfirmed"
	Documentation            = "https://doris.apache.org/docs/4.x/data-operate/import/import-way/stream-load-manual/"
)

// Doris versions may encode TwoPhaseCommit as a boolean or a boolean string.
type Boolean bool

func (b *Boolean) UnmarshalJSON(data []byte) error {
	switch string(data) {
	case "true", `"true"`:
		*b = true
	case "false", `"false"`:
		*b = false
	default:
		return fmt.Errorf("invalid boolean field")
	}
	return nil
}

// Pointers preserve the distinction between absent counters and zero.
type Response struct {
	FirstErrorMessage string   `json:"FirstErrorMsg"`
	TwoPhaseCommit    *Boolean `json:"TwoPhaseCommit,omitempty"`
	TxnID             *int64   `json:"TxnId"`
	Label             string   `json:"Label"`
	Status            string   `json:"Status"`
	ExistingJobStatus string   `json:"ExistingJobStatus"`
	Message           string   `json:"Message"`
	TotalRows         *int64   `json:"NumberTotalRows"`
	LoadedRows        *int64   `json:"NumberLoadedRows"`
	FilteredRows      *int64   `json:"NumberFilteredRows"`
	UnselectedRows    *int64   `json:"NumberUnselectedRows"`
	LoadBytes         *int64   `json:"LoadBytes"`
	ErrorURL          string   `json:"ErrorURL"`
}

type Observation struct {
	HTTPStatus int
	Body       []byte
	Err        error
	// NotSent is true only when construction or connection failed before sending.
	NotSent bool
}

type Task struct {
	RequestLabel      string   `json:"request_label"`
	Worker            int      `json:"worker"`
	Task              int      `json:"task"`
	Attempts          int      `json:"attempts"`
	Category          Category `json:"category"`
	Code              string   `json:"code"`
	HTTPStatus        *int     `json:"http_status"`
	Response          Response `json:"doris"`
	RawResponse       string   `json:"raw_response"`
	ResponseTruncated bool     `json:"response_truncated"`
	Error             string   `json:"error"`
	Explanation       string   `json:"explanation"`
	Suggestions       []string `json:"suggestions"`
	Documentation     string   `json:"documentation"`
	VisibilityDelayed bool     `json:"visibility_delayed"`
	Retryable         bool     `json:"retryable"`
}

func Classify(o Observation, redact *utils.Redactor) (t Task) {
	t = Task{Category: Unconfirmed, Code: "UNKNOWN_STATUS", Documentation: Documentation,
		Suggestions: []string{"Check the transaction or label and target data before retrying; do not assume that no rows were committed."},
		Explanation: "The final load outcome is not confirmed."}
	if o.HTTPStatus != 0 {
		status := o.HTTPStatus
		t.HTTPStatus = &status
	}
	// Parse original bytes before redaction, which may intentionally change syntax.
	parseErr := json.Unmarshal(o.Body, &t.Response)
	// Classification must use server values, even if a credential happens to
	// match a status string. Sanitize string fields only after making the decision.
	defer func() {
		t.Response.Label = redact.Redact(t.Response.Label)
		t.Response.Status = redact.Redact(t.Response.Status)
		t.Response.ExistingJobStatus = redact.Redact(t.Response.ExistingJobStatus)
		t.Response.Message = redact.Redact(t.Response.Message)
		t.Response.FirstErrorMessage = redact.Redact(t.Response.FirstErrorMessage)
		t.Response.ErrorURL = redact.Redact(t.Response.ErrorURL)
	}()
	t.RawResponse = redact.Redact(string(o.Body))
	if len(t.RawResponse) > 4096 {
		t.RawResponse = t.RawResponse[:4096]
		t.ResponseTruncated = true
	}
	if o.Err != nil {
		t.Error = redact.Redact(o.Err.Error())
		t.Code = "REQUEST_OUTCOME_UNKNOWN"
		if o.NotSent {
			t.Category = RequestFailure
			t.Code = "REQUEST_NOT_SENT"
			t.Retryable = true
			t.Explanation = "The request could not be sent."
			t.Suggestions = []string{"Check the endpoint, DNS, connection and TLS settings."}
		}
		return t
	}
	if o.HTTPStatus != 200 {
		t.Category = RequestFailure
		t.Code = "HTTP_ERROR"
		t.Explanation = "The HTTP request failed; this alone does not establish whether data was committed."
		if o.HTTPStatus == 401 || o.HTTPStatus == 403 {
			t.Suggestions = []string{"Check the credentials and INSERT privileges on the target table."}
		}
		return t
	}
	if parseErr != nil {
		t.Code = "INVALID_RESPONSE"
		t.Error = redact.Redact(parseErr.Error())
		return t
	}
	for _, count := range []*int64{t.Response.TotalRows, t.Response.LoadedRows, t.Response.FilteredRows, t.Response.UnselectedRows, t.Response.LoadBytes} {
		if count != nil && *count < 0 {
			t.Code = "INVALID_COUNTER"
			t.Error = "The response contains a negative counter."
			return t
		}
	}
	if t.Response.TwoPhaseCommit != nil && bool(*t.Response.TwoPhaseCommit) {
		t.Code = "TRANSACTION_PREPARED"
		t.Explanation = "A two-phase load response does not establish that the transaction has been committed."
		t.Suggestions = []string{"Check the transaction state and complete the two-phase commit protocol; do not resubmit the data blindly."}
		return t
	}
	switch t.Response.Status {
	case "Success", "Publish Timeout":
		t.Category = Success
		t.Code = "LOAD_SUCCEEDED"
		t.Explanation = "The load succeeded."
		t.Suggestions = []string{}
		if t.Response.FilteredRows != nil && *t.Response.FilteredRows > 0 {
			t.Code = "ROWS_FILTERED"
			t.Explanation = "The load succeeded with filtered rows."
			t.Suggestions = append(t.Suggestions, "Inspect ErrorURL and the input values; review strict_mode and max_filter_ratio.")
		}
		if t.Response.Status == "Publish Timeout" {
			t.VisibilityDelayed = true
			t.Code = "VISIBILITY_DELAYED"
			t.Explanation = "The load completed, but data visibility may be delayed. Do not resubmit this batch."
			t.Suggestions = append(t.Suggestions, "Wait for publication and check data visibility.")
		}
	case "Fail":
		t.Category = BusinessFailure
		t.Code = "LOAD_FAILED"
		t.Retryable = true
		t.Explanation = "Doris rejected this load; reported processing counters are not committed row counts."
		t.Suggestions = []string{"Inspect Message and ErrorURL. Check the target table, input format, columns mapping, strict_mode and max_filter_ratio before retrying."}
	case "Label Already Exists":
		t.Code = "LABEL_EXISTS"
		t.Explanation = "The label belongs to an existing load. Its status does not prove that this invocation imported the intended batch."
		t.Suggestions = []string{"Compare the label and intended batch with the existing job before retrying; do not blindly switch to a new label."}
	}
	if strings.TrimSpace(t.Response.Status) == "" {
		t.Code = "MISSING_STATUS"
	}
	return t
}

func (t Task) Failure() error {
	if t.Category == Success {
		return nil
	}
	return fmt.Errorf("%s: %s", t.Code, t.Explanation)
}
