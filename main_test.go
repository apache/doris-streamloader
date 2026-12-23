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
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"doris-streamloader/result"
)

// Exercise the actual CLI in a separate process, including exit status and logs.
func TestCLIHelperProcess(t *testing.T) {
	if os.Getenv("STREAMLOADER_CLI_TEST") != "1" {
		return
	}
	for i, arg := range os.Args {
		if arg == "--" {
			os.Args = append([]string{os.Args[0]}, os.Args[i+1:]...)
			break
		}
	}
	main()
}
func runCLI(t *testing.T, url string, extra ...string) (string, string, int) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "input.csv")
	if err := os.WriteFile(path, []byte("a\nb\nc\n"), 0600); err != nil {
		t.Fatal(err)
	}
	args := []string{"-test.run=^TestCLIHelperProcess$", "--", "--source_file=" + path, "--url=" + url, "--db=db", "--table=table", "--workers=1", "--batch=1", "--timeout=2", "--auto_retry_times=3", "--auto_retry_interval=0", "--output=json"}
	args = append(args, extra...)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], args...)
	cmd.Env = append(os.Environ(), "STREAMLOADER_CLI_TEST=1")
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	if ctx.Err() != nil {
		t.Fatalf("CLI stalled: %s", stderr.String())
	}
	status := 0
	if err != nil {
		exit, ok := err.(*exec.ExitError)
		if !ok {
			t.Fatal(err)
		}
		status = exit.ExitCode()
	}
	return stdout.String(), stderr.String(), status
}
func TestCLIUnknownStopsRetriesAndRedacts(t *testing.T) {
	var mu sync.Mutex
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requests++
		mu.Unlock()
		io.Copy(io.Discard, r.Body)
		// An unexpected state and echoed credentials must remain diagnosable and safe.
		fmt.Fprint(w, `{"Status":"Unexpected","Message":"password=private-pass; Authorization: Bearer private-header"}`)
	}))
	defer server.Close()
	stdout, stderr, exit := runCLI(t, server.URL, "--debug", "--p=private-pass", "--header=Authorization:Bearer private-header?label:recover")
	if exit != 2 {
		t.Fatalf("exit %d, stderr %s", exit, stderr)
	}
	var summary result.Summary
	if err := json.Unmarshal([]byte(stdout), &summary); err != nil {
		t.Fatalf("JSON polluted: %v, %q", err, stdout)
	}
	if summary.Tasks[0].RequestLabel != "recover_0_1" {
		t.Fatal("lost label needed to investigate an uncertain load")
	}
	if summary.Category != result.Unconfirmed {
		t.Fatalf("wrong category: %+v", summary)
	}
	mu.Lock()
	count := requests
	mu.Unlock()
	if count != 1 {
		t.Fatalf("uncertain load retried %d times", count)
	}
	for _, secret := range []string{"private-pass", "private-header"} {
		if strings.Contains(stdout+stderr, secret) {
			t.Fatalf("leaked %s", secret)
		}
	}
}
func TestCLIRetryPreservesBatchIdentity(t *testing.T) {
	var mu sync.Mutex
	requests := make(map[string]int)
	committed := make(map[string]int)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, _ := io.ReadAll(r.Body)
		label := r.Header.Get("label")
		mu.Lock()
		defer mu.Unlock()
		requests[label]++
		if label == "batch_0_2" && requests[label] == 1 {
			fmt.Fprint(w, `{"Status":"Fail","Message":"temporary rejection"}`)
			return
		}
		committed[string(data)]++
		rows := bytes.Count(data, []byte("\n"))
		fmt.Fprintf(w, `{"Status":"Success","Label":%q,"NumberLoadedRows":%d,"NumberFilteredRows":0,"NumberUnselectedRows":0}`, label, rows)
	}))
	defer server.Close()
	stdout, stderr, exit := runCLI(t, server.URL, "--header=label:batch", "--max_byte_per_task=2")
	if exit != 0 {
		t.Fatalf("exit %d: %s", exit, stderr)
	}
	var summary result.Summary
	if err := json.Unmarshal([]byte(stdout), &summary); err != nil {
		t.Fatal(err)
	}
	if summary.Confirmed.LoadedRows == nil || *summary.Confirmed.LoadedRows != 3 {
		t.Fatalf("wrong totals: %s", stdout)
	}
	mu.Lock()
	defer mu.Unlock()
	if requests["batch_0_1"] != 1 || requests["batch_0_2"] != 2 {
		t.Fatalf("retry identity: %+v", requests)
	}
	for _, data := range []string{"a\n", "b\n", "c\n"} {
		if committed[data] != 1 {
			t.Fatalf("repeated/lost source data: %+v", committed)
		}
	}
	if summary.Tasks[1].Attempts != 2 {
		t.Fatal("missing attempt count")
	}
}
func TestCLITextAndJSON(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		fmt.Fprint(w, `{"Status":"Success","NumberLoadedRows":3}`)
	}))
	defer server.Close()
	machine, _, code := runCLI(t, server.URL)
	if code != 0 {
		t.Fatalf("JSON exit %d", code)
	}
	text, _, code := runCLI(t, server.URL, "--output=text")
	if code != 0 {
		t.Fatalf("text exit %d", code)
	}
	if !strings.Contains(text, "Load result: success") {
		t.Fatal("missing text overview")
	}
	var a, b result.Summary
	if err := json.Unmarshal([]byte(machine), &a); err != nil {
		t.Fatal(err)
	}
	start := strings.Index(text, "{\n")
	if start < 0 {
		t.Fatal("missing detailed text result")
	}
	if err := json.Unmarshal([]byte(text[start:]), &b); err != nil {
		t.Fatal(err)
	}
	a.Precheck.Files[0].Path = "input.csv"
	b.Precheck.Files[0].Path = "input.csv"
	a.Precheck.ElapsedMs = 0
	b.Precheck.ElapsedMs = 0
	a.ElapsedMs = 0
	b.ElapsedMs = 0
	one, _ := json.Marshal(a)
	two, _ := json.Marshal(b)
	if !bytes.Equal(one, two) {
		t.Fatalf("text and JSON differ\n%s\n%s", one, two)
	}
}
