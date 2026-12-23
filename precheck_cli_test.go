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
	"bytes"
	"encoding/json"
	flagpkg "flag"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"doris-streamloader/precheck"
	"doris-streamloader/result"
	"doris-streamloader/utils"
)

func TestCLIInputErrorsNeverSend(t *testing.T) {
	var mu sync.Mutex
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requests++
		mu.Unlock()
		io.Copy(io.Discard, r.Body)
		fmt.Fprint(w, `{"Status":"Success"}`)
	}))
	defer server.Close()
	dir := t.TempDir()
	bad := filepath.Join(dir, "late.csv")
	os.WriteFile(bad, []byte(strings.Repeat("1,2\n", 5000)+"bad\n"), 0600)
	empty := filepath.Join(dir, "empty")
	os.WriteFile(empty, nil, 0600)
	cases := [][]string{
		{"--source_file=" + bad, "--header=column_separator:,?columns:a,b"},
		{"--db="}, {"--table="}, {"--url=not-url"}, {"--header=broken"}, {"--auto_retry=0"},
		{"--source_file=" + empty}, {"--source_file=" + filepath.Join(dir, "missing")},
		{"--batch=0"}, {"--workers=-1"}, {"--auto_retry=9,1"},
		{"--precheck=sample"}, {"--precheck_records=2"}, {"--precheck=off"},
		{"--header=format:json?strip_outer_array:true"}, {"--unknown-flag=x"}, {"--batch=not-a-number"},
	}
	for n, args := range cases {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			stdout, stderr, exit := runCLI(t, server.URL, args...)
			var s result.Summary
			if err := json.Unmarshal([]byte(stdout), &s); err != nil {
				t.Fatalf("%v stdout=%s stderr=%s", err, stdout, stderr)
			}
			if exit != 1 || s.Category != result.InputError || s.ImportStarted || len(s.Tasks) != 0 || s.Precheck.Status != "failed" || s.SchemaVersion != 2 || s.Confirmed.LoadedRows != nil {
				t.Fatalf("exit %d: %s", exit, stdout)
			}
		})
	}
	mu.Lock()
	defer mu.Unlock()
	if requests != 0 {
		t.Fatalf("precheck errors made %d requests", requests)
	}
}
func TestCLISampleImportsBeyondSample(t *testing.T) {
	var body bytes.Buffer
	var mu sync.Mutex
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, _ := io.ReadAll(r.Body)
		mu.Lock()
		body.Write(data)
		mu.Unlock()
		fmt.Fprint(w, `{"Status":"Fail","Message":"invalid JSON after sample"}`)
	}))
	defer server.Close()
	path := filepath.Join(t.TempDir(), "data.jsonl")
	os.WriteFile(path, []byte("{}\nBAD\n"), 0600)
	stdout, _, exit := runCLI(t, server.URL, "--source_file="+path, "--header=format:json", "--precheck=sample", "--precheck_records=1", "--auto_retry_times=1")
	var s result.Summary
	json.Unmarshal([]byte(stdout), &s)
	if exit != 1 || s.Category != result.BusinessFailure || s.Precheck.Status != "passed" || s.Precheck.Complete || s.Precheck.Files[0].CheckedRecords != 1 || !strings.Contains(s.Precheck.Scope, "仅检查样本") {
		t.Fatal(stdout)
	}
	mu.Lock()
	defer mu.Unlock()
	if body.String() != "{}\nBAD\n" {
		t.Fatalf("sample incorrectly limited upload: %q", body.String())
	}
}
func TestPrecheckOnceBeforeRetries(t *testing.T) {
	var mu sync.Mutex
	scans, requests := 0, 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		mu.Lock()
		defer mu.Unlock()
		if scans != 1 {
			t.Error("request before validation")
		}
		requests++
		if requests == 1 {
			fmt.Fprint(w, `{"Status":"Fail"}`)
		} else {
			fmt.Fprint(w, `{"Status":"Success","NumberLoadedRows":3}`)
		}
	}))
	defer server.Close()
	path := filepath.Join(t.TempDir(), "data")
	os.WriteFile(path, []byte("a\nb\nc\n"), 0600)
	args := []string{"--url=" + server.URL, "--source_file=" + path, "--db=db", "--table=table", "--workers=1", "--auto_retry_interval=0", "--auto_retry_times=3"}
	if err := initFlags(args); err != nil {
		t.Fatal(err)
	}
	s := executeImport(func(sources []precheck.Source, c precheck.Config) precheck.Result {
		mu.Lock()
		scans++
		mu.Unlock()
		return precheck.Scan(sources, c)
	})
	mu.Lock()
	defer mu.Unlock()
	if scans != 1 || requests != 2 || s.Category != result.Success || s.Tasks[0].Attempts != 2 {
		t.Fatal(scans, requests, s)
	}
}
func TestChangedAfterPrecheckNeverSends(t *testing.T) {
	path := filepath.Join(t.TempDir(), "data")
	os.WriteFile(path, []byte("a\n"), 0600)
	if err := initFlags([]string{"--url=http://127.0.0.1:1", "--source_file=" + path, "--db=db", "--table=table"}); err != nil {
		t.Fatal(err)
	}
	s := executeImport(func(sources []precheck.Source, c precheck.Config) precheck.Result {
		r := precheck.Scan(sources, c)
		os.WriteFile(path, []byte("changed\n"), 0600)
		return r
	})
	if s.ImportStarted || s.Category != result.InputError || s.Precheck.Issues[0].Code != "SOURCE_CHANGED" {
		t.Fatal(s)
	}
}
func TestChangedBeforeRetryPreservesResults(t *testing.T) {
	path := filepath.Join(t.TempDir(), "data")
	os.WriteFile(path, []byte("a\n"), 0600)
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		requests++
		os.WriteFile(path, []byte("changed input\n"), 0600)
		fmt.Fprint(w, `{"Status":"Fail","NumberFilteredRows":1}`)
	}))
	defer server.Close()
	if err := initFlags([]string{"--url=" + server.URL, "--source_file=" + path, "--db=db", "--table=table", "--workers=1", "--auto_retry_interval=0"}); err != nil {
		t.Fatal(err)
	}
	s := executeImport(precheck.Scan)
	if requests != 1 || !s.ImportStarted || len(s.Tasks) != 1 || s.Tasks[0].Response.FilteredRows == nil || s.Category != result.InputError || s.LocalIssues[0].Code != "SOURCE_CHANGED" {
		t.Fatal(s)
	}
}
func TestCLIMultipleFilesNoFinalNewline(t *testing.T) {
	var mu sync.Mutex
	contents := map[string]int{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, _ := io.ReadAll(r.Body)
		mu.Lock()
		for _, v := range strings.Split(strings.TrimSuffix(string(data), "\n"), "\n") {
			if v != "" {
				contents[v]++
			}
		}
		mu.Unlock()
		fmt.Fprintf(w, `{"Status":"Success","NumberLoadedRows":%d}`, bytes.Count(data, []byte{'\n'}))
	}))
	defer server.Close()
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "a"), []byte("1,a"), 0600)
	os.WriteFile(filepath.Join(dir, "b"), []byte("2,b\n3,c"), 0600)
	stdout, _, exit := runCLI(t, server.URL, "--source_file="+dir, "--header=column_separator:,?columns:id,name", "--batch=2", "--workers=2")
	var s result.Summary
	json.Unmarshal([]byte(stdout), &s)
	if exit != 0 || *s.Confirmed.LoadedRows != 3 || len(s.Precheck.Files) != 2 {
		t.Fatal(stdout)
	}
	mu.Lock()
	defer mu.Unlock()
	for _, v := range []string{"1,a", "2,b", "3,c"} {
		if contents[v] != 1 {
			t.Fatal(contents)
		}
	}
}
func TestCLIInputErrorRedaction(t *testing.T) {
	path := filepath.Join(t.TempDir(), "private-pass.csv")
	os.WriteFile(path, []byte("secret-business-data,x\nbad\n"), 0600)
	stdout, stderr, exit := runCLI(t, "http://127.0.0.1:1", "--source_file="+path, "--header=column_separator:,?columns:a,b?Authorization:Bearer private-header", "--p=private-pass", "--debug")
	if exit != 1 {
		t.Fatal(exit)
	}
	for _, secret := range []string{"private-pass", "private-header", "secret-business-data"} {
		if strings.Contains(stdout+stderr, secret) {
			t.Fatalf("leaked %s", secret)
		}
	}
}

func TestOutputRecoveryDoesNotInterpretValues(t *testing.T) {
	fs := flagpkg.NewFlagSet("test", flagpkg.ContinueOnError)
	fs.String("p", "", "")
	fs.String("output", "text", "")
	fs.Bool("debug", false, "")
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"--unknown=x", "--p", "--output=json"}, "text"},
		{[]string{"--unknown=x", "--debug", "--output=json"}, "json"},
		{[]string{"--unknown=x", "--p=x", "--output", "json"}, "json"},
		{[]string{"--unknown=x", "--", "--output=json"}, "text"},
	} {
		if got := requestedOutput(fs, tc.args); got != tc.want {
			t.Fatalf("%v: %s", tc.args, got)
		}
	}
}
func TestLocalFailureKeepsUnknownPrecedence(t *testing.T) {
	cliRedactor = utils.NewRedactor("", "", nil)
	collector := &result.Collector{}
	collector.Record(0, 1, result.Task{Category: result.Unconfirmed})
	checked := precheck.NewResult(precheck.Config{Mode: "full"})
	s := finishSummary(checked, true, collector, []precheck.Issue{*precheck.FileIssue("SOURCE_CHANGED", "input", "changed")})
	if s.Category != result.Unconfirmed || s.ExitCode() != 2 || len(s.LocalIssues) != 1 {
		t.Fatal(s)
	}
}
