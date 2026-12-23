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

package precheck

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"time"
	"unicode/utf8"
)

var ErrRecordTooLarge = errors.New("record exceeds configured byte limit")

// ReadRecord bounds allocation even when the input contains no delimiter.
// The limit includes the delimiter, when present; returned bytes are unchanged.
func ReadRecord(r *bufio.Reader, delimiter byte, limit int) ([]byte, error) {
	var record []byte
	for {
		part, err := r.ReadSlice(delimiter)
		if len(part) > limit-len(record) {
			return nil, ErrRecordTooLarge
		}
		record = append(record, part...)
		if err == bufio.ErrBufferFull {
			continue
		}
		return record, err
	}
}
func compressed(p []byte) bool {
	for _, magic := range [][]byte{{0x1f, 0x8b}, {'B', 'Z', 'h'}, {0x50, 0x4b, 3, 4}, {4, 0x22, 0x4d, 0x18}, {0xfd, '7', 'z', 'X', 'Z', 0}} {
		if bytes.HasPrefix(p, magic) {
			return true
		}
	}
	return false
}

// ScanReader is independently testable, including read failures and bounded reads.
func ScanReader(src io.Reader, path string, size int64, c Config, r *Result) FileResult {
	f := FileResult{Path: path, Size: size}
	expected := c.ExpectedColumns
	if expected > 0 {
		n := expected
		f.ExpectedColumns = &n
		f.ColumnBasis = "columns"
	}
	reader := bufio.NewReaderSize(src, 32*1024)
	line := int64(1)
	for c.Mode != "sample" || f.CheckedRecords < c.Limit {
		start := f.CheckedBytes
		data, err := ReadRecord(reader, c.Delimiter, c.MaxRecordBytes)
		if err == io.EOF && len(data) == 0 {
			f.Complete = true
			break
		}
		if err != nil && err != io.EOF {
			issue := IOError(path, err)
			if errors.Is(err, ErrRecordTooLarge) {
				issue = FileIssue("RECORD_TOO_LARGE", path, "Record exceeds precheck_max_record_bytes.")
				issue.Suggestion = "Increase --precheck_max_record_bytes explicitly or split the oversized record."
			}
			rec := f.CheckedRecords + 1
			pos := line
			issue.Record = &rec
			issue.Line = &pos
			issue.ByteOffset = &start
			r.Add(issue)
			break
		}
		f.CheckedRecords++
		rec := f.CheckedRecords
		pos := line
		f.LastRecord = &rec
		f.LastLine = &pos
		if f.FirstRecord == nil {
			n := rec
			l := line
			f.FirstRecord = &n
			f.FirstLine = &l
		}
		f.CheckedBytes += int64(len(data))
		line += int64(bytes.Count(data, []byte{'\n'}))
		payload := bytes.TrimSuffix(data, []byte{c.Delimiter})
		var issue *Issue
		if f.CheckedRecords == 1 && compressed(data) {
			issue = FileIssue("UNSUPPORTED_INPUT", path, "Compressed input is not supported; select an uncompressed local file.")
		} else if c.CheckUTF8 && !utf8.Valid(payload) {
			issue = FileIssue("INVALID_UTF8", path, "Record is not valid UTF-8.")
		} else if c.Format == "json" {
			trimmed := bytes.TrimSpace(payload)
			if !json.Valid(trimmed) || len(trimmed) == 0 || trimmed[0] != '{' {
				issue = FileIssue("INVALID_JSON", path, "Each JSON Lines record must contain exactly one complete JSON object.")
			}
		} else {
			var actual int
			actual, issue = CSVFields(payload, c)
			if issue == nil {
				if expected == 0 {
					expected = actual
					n := actual
					f.ExpectedColumns = &n
					f.ColumnBasis = "first_record"
				}
				if actual != expected {
					issue = mismatch(expected, actual)
				}
			}
		}
		if issue != nil {
			issue.File = path
			issue.Record = &rec
			issue.Line = &pos
			issue.ByteOffset = &start
			r.Add(issue)
		}
		if r.IssuesTruncated || (issue != nil && (issue.Code == "CSV_UNCLOSED_ENCLOSURE" || issue.Code == "UNSUPPORTED_INPUT")) {
			break
		}
		if err == io.EOF {
			f.Complete = true
			break
		}
	}
	return f
}
func Scan(sources []Source, c Config) Result {
	started := time.Now()
	r := NewResult(c)
	for _, s := range sources {
		if issue := s.Verify(); issue != nil {
			r.Add(issue)
			break
		}
		f, err := os.Open(s.Path)
		if err != nil {
			r.Add(IOError(s.Path, err))
			break
		}
		// Verify the opened descriptor as well as its pathname.
		info, err := f.Stat()
		if err != nil || !os.SameFile(s.Info, info) || info.Size() != s.Info.Size() || !info.ModTime().Equal(s.Info.ModTime()) {
			f.Close()
			r.Add(FileIssue("SOURCE_CHANGED", s.Path, "Input changed before validation."))
			break
		}
		fr := ScanReader(f, s.Path, s.Info.Size(), c, &r)
		f.Close()
		r.Files = append(r.Files, fr)
		if issue := s.Verify(); issue != nil {
			r.Add(issue)
			break
		}
		if r.IssuesTruncated {
			break
		}
	}
	r.Complete = len(r.Files) == len(sources)
	for _, f := range r.Files {
		r.Complete = r.Complete && f.Complete
	}
	if r.Status == "failed" {
		r.Complete = false
	}
	r.ElapsedMs = time.Since(started).Milliseconds()
	return r
}
