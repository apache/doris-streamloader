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
	"doris-streamloader/loader"
	"doris-streamloader/precheck"
	"doris-streamloader/report"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestFinalBatchUsesRetrySelection(t *testing.T) {
	path := filepath.Join(t.TempDir(), "input")
	os.WriteFile(path, []byte("a\nb\nc"), 0600)
	sources, i := precheck.ResolveSourceFiles(path)
	if i != nil {
		t.Fatal(i)
	}
	for _, resume := range []int{1, 2, 3} {
		queues := []chan []byte{make(chan []byte, 10)}
		pool := &sync.Pool{New: func() interface{} { return make([]byte, 0, 16) }}
		reader := NewFileReader(sources, 2, 100, 32, &queues, pool)
		reporter := report.NewReporter(1, 5, 1)
		retry := map[int]int{0: resume}
		resp := &loader.Resp{}
		if i := reader.Read(reporter, 1, 4, &retry, resp, 1, '\n'); i != nil {
			t.Fatal(i)
		}
		reader.Close()
		var got string
		for b := range queues[0] {
			got += string(b)
		}
		want := map[int]string{1: "a\nb\nc\n", 2: "c\n", 3: ""}[resume]
		if got != want {
			t.Fatalf("resume %d: got %q want %q", resume, got, want)
		}
	}
}
