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
	"doris-streamloader/precheck"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"sync"
)

type Collector struct {
	mu    sync.Mutex
	tasks map[[2]int]Task
}

func (c *Collector) Record(worker, task int, t Task) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.tasks == nil {
		c.tasks = make(map[[2]int]Task)
	}
	key := [2]int{worker, task}
	previous := c.tasks[key]
	t.Worker = worker
	t.Task = task
	t.Attempts = previous.Attempts + 1
	c.tasks[key] = t
}
func (c *Collector) CanRetry() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, t := range c.tasks {
		if t.Category != Success && !t.Retryable {
			return false
		}
	}
	return true
}

type Totals struct {
	LoadedRows     *int64 `json:"loaded_rows"`
	FilteredRows   *int64 `json:"filtered_rows"`
	UnselectedRows *int64 `json:"unselected_rows"`
	LoadBytes      *int64 `json:"load_bytes"`
}

// Context contains only selected non-authentication import settings.
type Context struct {
	Endpoint string            `json:"endpoint"`
	Database string            `json:"database"`
	Table    string            `json:"table"`
	Options  map[string]string `json:"options"`
}
type Summary struct {
	Precheck         *precheck.Result `json:"precheck,omitempty"`
	ImportStarted    bool             `json:"import_started"`
	LocalIssues      []precheck.Issue `json:"local_issues,omitempty"`
	Context          *Context         `json:"context,omitempty"`
	SchemaVersion    int              `json:"schema_version"`
	Category         Category         `json:"category"`
	SuccessfulTasks  int              `json:"successful_tasks"`
	FailedTasks      int              `json:"failed_tasks"`
	UnconfirmedTasks int              `json:"unconfirmed_tasks"`
	// Totals include only confirmed successful batches, never failed attempts.
	Confirmed Totals `json:"confirmed_success_totals"`
	ElapsedMs int64  `json:"elapsed_ms"`
	Scope     string `json:"scope"`
	Tasks     []Task `json:"tasks"`
}

func add(total **int64, value *int64) {
	if *total == nil {
		return
	}
	if value == nil || **total > int64(^uint64(0)>>1)-*value {
		*total = nil
		return
	}
	**total += *value
}
func (c *Collector) Summary(elapsedMs int64) Summary {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := Summary{SchemaVersion: 2, Category: Success, ElapsedMs: elapsedMs, Tasks: []Task{},
		Scope: "Counters cover confirmed successful batches only. Failed or unconfirmed runs may leave input unsent; null means a counter is unavailable."}
	s.Confirmed = Totals{new(int64), new(int64), new(int64), new(int64)}
	for _, t := range c.tasks {
		s.Tasks = append(s.Tasks, t)
		switch t.Category {
		case Success:
			s.SuccessfulTasks++
			add(&s.Confirmed.LoadedRows, t.Response.LoadedRows)
			add(&s.Confirmed.FilteredRows, t.Response.FilteredRows)
			add(&s.Confirmed.UnselectedRows, t.Response.UnselectedRows)
			add(&s.Confirmed.LoadBytes, t.Response.LoadBytes)
		case Unconfirmed:
			s.UnconfirmedTasks++
		default:
			s.FailedTasks++
			if s.Category == Success {
				s.Category = t.Category
			}
		}
	}
	if s.UnconfirmedTasks > 0 || len(s.Tasks) == 0 {
		s.Category = Unconfirmed
	}
	// Stable precedence, independent of map iteration.
	for _, t := range s.Tasks {
		if t.Category == BusinessFailure && s.Category != Unconfirmed {
			s.Category = BusinessFailure
		}
	}
	sort.Slice(s.Tasks, func(i, j int) bool {
		a, b := s.Tasks[i], s.Tasks[j]
		if a.Worker != b.Worker {
			return a.Worker < b.Worker
		}
		return a.Task < b.Task
	})
	return s
}
func (s Summary) ExitCode() int {
	if s.Category == Success {
		return 0
	}
	if s.Category == Unconfirmed {
		return 2
	}
	return 1
}

// Both modes serialize the same complete result, including null counters.
// Text adds a human-readable overview; JSON emits exactly one JSON document.
func (s Summary) Write(w io.Writer, format string) error {
	if format != "text" && format != "json" {
		return fmt.Errorf("unsupported output format %q", format)
	}
	if format == "text" {
		if s.Precheck != nil {
			if _, err := fmt.Fprintf(w, "Precheck: %s (%s)\n%s\n", s.Precheck.Status, s.Precheck.Mode, s.Precheck.Scope); err != nil {
				return err
			}
			for _, f := range s.Precheck.Files {
				if _, err := fmt.Fprintf(w, "%s: checked %d records, %d bytes; complete=%t\n", f.Path, f.CheckedRecords, f.CheckedBytes, f.Complete); err != nil {
					return err
				}
			}
			for _, i := range s.Precheck.Issues {
				location := i.File
				if i.Record != nil {
					location += fmt.Sprintf(" record %d", *i.Record)
				}
				if i.Line != nil {
					location += fmt.Sprintf(" line %d", *i.Line)
				}
				if i.Parameter != "" {
					location += " option " + i.Parameter
				}
				if _, err := fmt.Fprintf(w, "%s [%s]: %s — %s\n", i.Code, location, i.Reason, i.Suggestion); err != nil {
					return err
				}
			}
		}
		if _, err := fmt.Fprintf(w, "Load result: %s (successful batches: %d, failed: %d, unconfirmed: %d)\n%s\n", s.Category, s.SuccessfulTasks, s.FailedTasks, s.UnconfirmedTasks, s.Scope); err != nil {
			return err
		}
		for _, t := range s.Tasks {
			if _, err := fmt.Fprintf(w, "Worker %d task %d: %s — %s\n", t.Worker, t.Task, t.Code, t.Explanation); err != nil {
				return err
			}
		}
	}
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(s)
}
