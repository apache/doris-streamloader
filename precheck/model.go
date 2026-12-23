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

// Package precheck validates local inputs before any Stream Load workers start.
package precheck

import "fmt"

const DefaultMaxRecordBytes = 16 * 1024 * 1024
const MaxIssues = 100

type Issue struct {
	Code       string `json:"code"`
	File       string `json:"file,omitempty"`
	Record     *int64 `json:"record"`
	Line       *int64 `json:"line"`
	Field      *int   `json:"field"`
	ByteOffset *int64 `json:"byte_offset"`
	Parameter  string `json:"parameter,omitempty"`
	Reason     string `json:"reason"`
	Suggestion string `json:"suggestion"`
	Expected   *int   `json:"expected,omitempty"`
	Actual     *int   `json:"actual,omitempty"`
}

func (i *Issue) Error() string { return i.Code + ": " + i.Reason }
func Option(name, reason string) *Issue {
	return &Issue{Code: "INVALID_OPTION", Parameter: name, Reason: reason, Suggestion: "Correct the named option and run the import again."}
}
func Unsupported(name, reason string) *Issue {
	i := Option(name, reason)
	i.Code = "UNSUPPORTED_INPUT"
	return i
}
func FileIssue(code, path, reason string) *Issue {
	return &Issue{Code: code, File: path, Reason: reason, Suggestion: "Check the selected local file, correct the problem, and run the import again."}
}

type FileResult struct {
	Path            string `json:"path"`
	Size            int64  `json:"size_bytes"`
	CheckedRecords  int64  `json:"checked_records"`
	CheckedBytes    int64  `json:"checked_bytes"`
	FirstRecord     *int64 `json:"first_record"`
	LastRecord      *int64 `json:"last_record"`
	FirstLine       *int64 `json:"first_line"`
	LastLine        *int64 `json:"last_line"`
	Complete        bool   `json:"complete"`
	ExpectedColumns *int   `json:"expected_columns"`
	ColumnBasis     string `json:"column_basis,omitempty"`
}
type Result struct {
	ElapsedMs       int64        `json:"elapsed_ms"`
	Status          string       `json:"status"`
	Mode            string       `json:"mode"`
	RecordLimit     *int64       `json:"record_limit_per_file"`
	Complete        bool         `json:"complete"`
	Scope           string       `json:"scope"`
	Format          string       `json:"format"`
	ColumnSeparator string       `json:"column_separator,omitempty"`
	LineDelimiter   string       `json:"line_delimiter"`
	Files           []FileResult `json:"files"`
	Issues          []Issue      `json:"issues"`
	IssuesTruncated bool         `json:"issues_truncated"`
	UncheckedItems  []string     `json:"unchecked_items"`
}

func NewResult(c Config) Result {
	r := Result{Status: "passed", Mode: c.Mode, Format: c.Format, ColumnSeparator: c.Separator, LineDelimiter: string(c.Delimiter), Files: []FileResult{}, Issues: []Issue{}, Scope: "Local file structure and import configuration only; passing does not guarantee a successful Doris import.", UncheckedItems: []string{"Doris table schema and type conversions", "Doris permissions, partitions and server expressions", "Server-side JSON field extraction"}}
	if c.Mode == "sample" {
		n := c.Limit
		r.RecordLimit = &n
		r.Scope = "Sample only (仅检查样本): first N records per file; unchecked content may fail during import. " + r.Scope
	}
	return r
}
func (r *Result) Add(i *Issue) {
	r.Status = "failed"
	r.Complete = false
	if len(r.Issues) < MaxIssues {
		r.Issues = append(r.Issues, *i)
	}
	if len(r.Issues) >= MaxIssues {
		r.IssuesTruncated = true
	}
}
func (r *Result) Redact(redact func(string) string) {
	for n := range r.Files {
		r.Files[n].Path = redact(r.Files[n].Path)
	}
	for n := range r.Issues {
		r.Issues[n].File = redact(r.Issues[n].File)
		r.Issues[n].Parameter = redact(r.Issues[n].Parameter)
		r.Issues[n].Reason = redact(r.Issues[n].Reason)
		r.Issues[n].Suggestion = redact(r.Issues[n].Suggestion)
	}
	r.ColumnSeparator = redact(r.ColumnSeparator)
	r.LineDelimiter = redact(r.LineDelimiter)
}
func mismatch(expected, actual int) *Issue {
	return &Issue{Code: "CSV_COLUMN_COUNT_MISMATCH", Reason: fmt.Sprintf("Expected %d input fields; parsed %d.", expected, actual), Suggestion: "Correct the delimiter, columns mapping or record field count.", Expected: &expected, Actual: &actual}
}
