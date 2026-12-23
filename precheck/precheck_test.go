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
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func config(t *testing.T, raw string) Config {
	t.Helper()
	h, i := ParseHeaders(raw)
	if i != nil {
		t.Fatal(i)
	}
	c, i := Normalize(Config{Mode: "full", MaxRecordBytes: DefaultMaxRecordBytes, CheckUTF8: true}, h, false)
	if i != nil {
		t.Fatal(i)
	}
	return c
}
func check(t *testing.T, data, header string) Result {
	t.Helper()
	c := config(t, header)
	r := NewResult(c)
	f := ScanReader(strings.NewReader(data), "input", int64(len(data)), c, &r)
	r.Files = append(r.Files, f)
	return r
}
func TestRecordContracts(t *testing.T) {
	cases := []struct {
		name, data, header, code string
		records                  int64
	}{
		{"csv", "1,中文,\n2,,x", "column_separator:,?columns:id,name,note", "", 2},
		{"tab", "1\t中文\n2\tx\n", "columns:id,name", "", 2},
		{"multi separator", "1||中文||\n2||||x", "column_separator:||?columns:id,name,note", "", 2},
		{"custom record separator", "1,a|2,b|", "column_separator:,?line_delimiter:|?columns:id,name", "", 2},
		{"CRLF", "1,a\r\n2,b\r\n", "column_separator:,?columns:id,name", "", 2},
		{"quoted separator", "1,\"a,b\"\n", "column_separator:,?enclose:\"?columns:id,name", "", 1},
		{"escaped quote", "1,\"a\\\"b\"\n", "column_separator:,?enclose:\"?escape:\\?columns:id,name", "", 1},
		{"escaped backslash", "1,\"a\\\\b\"\n", "column_separator:,?enclose:\"?escape:\\?columns:id,name", "", 1},
		{"plain quotes", "1,\"a\n", "column_separator:,?columns:id,name", "", 1},
		{"missing column", "1,a\n2\n", "column_separator:,?columns:id,name", "CSV_COLUMN_COUNT_MISMATCH", 2},
		{"extra column", "1,a,b\n", "column_separator:,?columns:id,name", "CSV_COLUMN_COUNT_MISMATCH", 1},
		{"inferred width", "1,a\n2\n", "column_separator:,", "CSV_COLUMN_COUNT_MISMATCH", 2},
		{"computed", "1,2\n", "column_separator:,?columns:a,b,total=if(a>1,2,3)", "", 1},
		{"unclosed", "1,\"x\n", "column_separator:,?enclose:\"", "CSV_UNCLOSED_ENCLOSURE", 1},
		{"multiline", "1,\"x\ny\"\n", "column_separator:,?enclose:\"", "CSV_UNCLOSED_ENCLOSURE", 1},
		{"after enclosure", "1,\"x\"junk\n", "column_separator:,?enclose:\"", "INVALID_CSV", 1},
		{"json", "{\"id\":12345678901234567890,\"s\":\"中文\",\"v\":[null,{}]}\n{}", "format:json", "", 2},
		{"json CRLF", "{}\r\n{}\r\n", "format:json", "", 2},
		{"invalid JSON", "{}\n{bad}\n", "format:json", "INVALID_JSON", 2},
		{"trailing JSON", "{} {}\n", "format:json", "INVALID_JSON", 1},
		{"blank JSON", " \n", "format:json", "INVALID_JSON", 1},
		{"array JSON", "[]\n", "format:json", "INVALID_JSON", 1},
		{"null JSON", "null\n", "format:json", "INVALID_JSON", 1},
		{"scalar JSON", "2\n", "format:json", "INVALID_JSON", 1},
		{"invalid UTF8", string([]byte{0xff, '\n'}), "", "INVALID_UTF8", 1},
		{"gzip", string([]byte{0x1f, 0x8b, 0x08, 0x00}), "", "UNSUPPORTED_INPUT", 1},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			r := check(t, tt.data, tt.header)
			if r.Files[0].CheckedRecords != tt.records {
				t.Fatalf("records: %+v", r)
			}
			if tt.code == "" {
				if r.Status != "passed" {
					t.Fatal(r.Issues)
				}
			} else {
				if len(r.Issues) == 0 || r.Issues[0].Code != tt.code {
					t.Fatalf("%+v", r)
				}
				if r.Issues[0].Line == nil || r.Issues[0].Record == nil || r.Issues[0].ByteOffset == nil {
					t.Fatal("missing location")
				}
			}
		})
	}
}
func TestColumnMappings(t *testing.T) {
	for _, s := range []string{"a,b", "`a,b`,b,total=concat('x,y',b)", "a,b,total=if(a=1,2,3)", "a,b,total='it''s,a'"} {
		n, i := InputColumns(s)
		if i != nil || n != 2 {
			t.Fatalf("%s: %d %v", s, n, i)
		}
	}
	for _, s := range []string{"", "a,", "a,,b", "a,b=", "a,total=fn(1,2", "a,`b", "fn(a)", "total=1"} {
		if _, i := InputColumns(s); i == nil {
			t.Fatalf("accepted %q", s)
		}
	}
}
func TestConfiguration(t *testing.T) {
	for _, raw := range []string{"format", ":value", "column_separator: ", "column_separator:\t", "x:bad\x00value", "format:csv?FORMAT:json", "format:xml", "format:csv_with_names", "skip_lines:1", "skip_lines:-1", "format:json?read_json_by_line:false", "format:json?strip_outer_array:true", "format:json?column_separator:,", "format:csv?json_root:$", "column_separator:", "column_separator:\\xQ0", "line_delimiter:\\r\\n", "enclose:xx", "enclose:x?escape:x", "max_filter_ratio:NaN", "strict_mode:yes", "compress_type:gz", "format:json?jsonpaths:notjson"} {
		t.Run(raw, func(t *testing.T) {
			h, i := ParseHeaders(raw)
			if i == nil {
				_, i = Normalize(Config{Mode: "full", MaxRecordBytes: 1024}, h, false)
			}
			if i == nil {
				t.Fatal("accepted invalid config")
			}
		})
	}
	h, i := ParseHeaders("FORMAT:JSON?label:a:b")
	if i != nil || h["label"] != "a:b" {
		t.Fatal(h, i)
	}
	_, i = Normalize(Config{Mode: "full", MaxRecordBytes: 1024}, h, false)
	if i != nil || h["read_json_by_line"] != "true" {
		t.Fatal(h, i)
	}
	for _, c := range []Config{{Mode: "off", MaxRecordBytes: 1}, {Mode: "sample", MaxRecordBytes: 1}, {Mode: "sample", LimitSet: true, Limit: 0, MaxRecordBytes: 1}, {Mode: "full", LimitSet: true, Limit: 1, MaxRecordBytes: 1}, {Mode: "full", MaxRecordBytes: 0}} {
		if _, i := Normalize(c, map[string]string{}, false); i == nil {
			t.Fatal(c)
		}
	}
	for _, s := range []string{`\x01`, `\t`, `\n`, `\r`, `|`} {
		if _, e := DecodeDelimiter(s); e != nil {
			t.Fatal(e)
		}
	}
}
func TestSampling(t *testing.T) {
	for _, n := range []int64{1, 2, 3, 4} {
		c := config(t, "format:json")
		c.Mode = "sample"
		c.Limit = n
		r := NewResult(c)
		f := ScanReader(strings.NewReader("{}\n{}\nBAD\n"), "input", 10, c, &r)
		expected := n
		if expected > 3 {
			expected = 3
		}
		if f.CheckedRecords != expected {
			t.Fatal(f)
		}
		if (r.Status == "failed") != (n >= 3) {
			t.Fatal(r)
		}
		if f.Complete != (n > 3) {
			t.Fatalf("must observe EOF: N=%d %+v", n, f)
		}
		if !strings.Contains(r.Scope, "仅检查样本") || r.Mode != "sample" {
			t.Fatal(r)
		}
	}
	c := config(t, "format:json")
	c.Mode = "sample"
	c.Limit = 3
	r := NewResult(c)
	f := ScanReader(strings.NewReader("{}"), "input", 2, c, &r)
	if !f.Complete || f.CheckedRecords != 1 {
		t.Fatal(f)
	}
}

type failingReader struct{}

func (failingReader) Read([]byte) (int, error) { return 0, os.ErrPermission }
func TestReadFailuresAndLimits(t *testing.T) {
	c := config(t, "")
	c.MaxRecordBytes = 4
	r := NewResult(c)
	ScanReader(strings.NewReader("12345\n"), "input", 6, c, &r)
	if r.Issues[0].Code != "RECORD_TOO_LARGE" {
		t.Fatal(r)
	}
	c.MaxRecordBytes = 6
	r = NewResult(c)
	f := ScanReader(strings.NewReader("12345\n"), "input", 6, c, &r)
	if r.Status != "passed" || !f.Complete {
		t.Fatal(r, f)
	}
	r = NewResult(c)
	ScanReader(failingReader{}, "input", 1, c, &r)
	if r.Issues[0].Code != "FILE_NOT_READABLE" {
		t.Fatal(r)
	}
	c = config(t, "format:json")
	r = NewResult(c)
	f = ScanReader(strings.NewReader(strings.Repeat("bad\n", 101)), "input", 404, c, &r)
	if len(r.Issues) != 100 || !r.IssuesTruncated || f.Complete || f.CheckedRecords != 100 {
		t.Fatal(r, f)
	}
	// More than Scanner's 64 KiB default is valid. A record beyond 16 MiB fails boundedly.
	r = check(t, strings.Repeat("x", 70000)+"\n", "")
	if r.Status != "passed" {
		t.Fatal(r)
	}
	c = config(t, "")
	r = NewResult(c)
	ScanReader(io.LimitReader(repeatedByte('x'), int64(DefaultMaxRecordBytes+1)), "large", int64(DefaultMaxRecordBytes+1), c, &r)
	if r.Issues[0].Code != "RECORD_TOO_LARGE" {
		t.Fatal(r)
	}
}

type repeatedByte byte

func (b repeatedByte) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = byte(b)
	}
	return len(p), nil
}
func TestFileSelectionAndChanges(t *testing.T) {
	dir := t.TempDir()
	a := filepath.Join(dir, "a.csv")
	b := filepath.Join(dir, "b.csv")
	os.WriteFile(a, []byte("1,2\n"), 0600)
	os.WriteFile(b, []byte("3,4"), 0600)
	sources, i := ResolveSourceFiles(dir + "," + a)
	if i != nil || len(sources) != 3 || sources[0].Path != a || sources[1].Path != b || sources[2].Path != a {
		t.Fatal(sources, i)
	}
	c := config(t, "column_separator:,")
	r := Scan(sources, c)
	if r.Status != "passed" || !r.Complete {
		t.Fatal(r)
	}
	c.Mode = "sample"
	c.Limit = 1
	r = Scan(sources, c)
	if len(r.Files) != 3 || r.Files[1].CheckedRecords != 1 {
		t.Fatal(r)
	}
	os.WriteFile(a, []byte("changed size\n"), 0600)
	if i = VerifySources(sources); i == nil || i.Code != "SOURCE_CHANGED" {
		t.Fatal(i)
	}
	if _, i = ResolveSourceFiles(filepath.Join(dir, "missing")); i == nil || i.Code != "FILE_NOT_FOUND" {
		t.Fatal(i)
	}
	os.WriteFile(a, nil, 0600)
	if _, i = ResolveSourceFiles(a); i == nil || i.Code != "EMPTY_FILE" {
		t.Fatal(i)
	}
	if _, i = ResolveSourceFiles("["); i == nil {
		t.Fatal("bad glob accepted")
	}
	if _, i = ResolveSourceFiles(t.TempDir()); i == nil {
		t.Fatal("empty directory accepted")
	}
	if i = IOError(a, errors.New("secret record contents")); strings.Contains(i.Reason, "secret") {
		t.Fatal("raw error leak")
	}
}
func TestSampleDoesNotReadWholeFile(t *testing.T) {
	c := config(t, "")
	c.Mode = "sample"
	c.Limit = 1
	count := &countReader{Reader: io.MultiReader(strings.NewReader("ok\n"), io.LimitReader(repeatedByte('x'), 100*1024*1024))}
	r := NewResult(c)
	f := ScanReader(count, "large", 100*1024*1024, c, &r)
	if f.CheckedRecords != 1 || f.CheckedBytes != 3 || count.n > 32*1024 || f.Complete {
		t.Fatal(f, count.n)
	}
}

type countReader struct {
	io.Reader
	n int
}

func (r *countReader) Read(p []byte) (int, error) { n, e := r.Reader.Read(p); r.n += n; return n, e }
func BenchmarkFullScan(b *testing.B) {
	data := bytes.Repeat([]byte("1,中文,\n"), 10000)
	c := Config{Mode: "full", MaxRecordBytes: DefaultMaxRecordBytes, Format: "csv", Separator: ",", Delimiter: '\n', Escape: '\\', ExpectedColumns: 3, CheckUTF8: true}
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r := NewResult(c)
		ScanReader(bytes.NewReader(data), "input", int64(len(data)), c, &r)
		if r.Status != "passed" {
			b.Fatal(r)
		}
	}
}

func TestExplicitEscapeIsNotInvented(t *testing.T) {
	c := config(t, "column_separator:,?enclose:\"")
	if c.Escape != 0 {
		t.Fatal("assumed a version-dependent escape default")
	}
	n, i := CSVFields([]byte("1,\"a\\\""), c)
	if i != nil || n != 2 {
		t.Fatal(n, i)
	}
}
func TestSourceReplacementSameSizeAndTime(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "input")
	os.WriteFile(path, []byte("a\n"), 0600)
	sources, i := ResolveSourceFiles(path)
	if i != nil {
		t.Fatal(i)
	}
	replacement := filepath.Join(dir, "replacement")
	os.WriteFile(replacement, []byte("b\n"), 0600)
	stamp := sources[0].Info.ModTime()
	os.Chtimes(replacement, stamp, stamp)
	os.Rename(replacement, path)
	if i := sources[0].Verify(); i == nil || i.Code != "SOURCE_CHANGED" {
		t.Fatal(i)
	}
	if _, i := ResolveSourceFiles(os.DevNull); i == nil || i.Code != "UNSUPPORTED_INPUT" {
		t.Fatal(i)
	}
}
