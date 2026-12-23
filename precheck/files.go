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
	"errors"
	"os"
	"path/filepath"
	"strings"
)

type Source struct {
	Path string
	Info os.FileInfo
}

func (s Source) Verify() *Issue {
	now, err := os.Stat(s.Path)
	if err != nil || !now.Mode().IsRegular() || !os.SameFile(s.Info, now) || s.Info.Size() != now.Size() || !s.Info.ModTime().Equal(now.ModTime()) {
		return FileIssue("SOURCE_CHANGED", s.Path, "Input changed since the file list was prepared; previous validation cannot be reused.")
	}
	return nil
}
func IOError(path string, err error) *Issue {
	code, reason := "FILE_READ_ERROR", "Cannot read the selected file."
	if errors.Is(err, os.ErrNotExist) {
		code = "FILE_NOT_FOUND"
		reason = "The selected file does not exist."
	}
	if errors.Is(err, os.ErrPermission) {
		code = "FILE_NOT_READABLE"
		reason = "Permission denied when opening or reading the selected file."
	}
	return FileIssue(code, path, reason)
}

// ResolveSourceFiles preserves the existing glob/walk order, including duplicates.
func ResolveSourceFiles(raw string) ([]Source, *Issue) {
	var sources []Source
	add := func(path string) *Issue {
		info, err := os.Stat(path)
		if err != nil {
			return IOError(path, err)
		}
		if !info.Mode().IsRegular() {
			return FileIssue("UNSUPPORTED_INPUT", path, "Input must be a regular local file.")
		}
		if info.Size() == 0 {
			return FileIssue("EMPTY_FILE", path, "The selected file is empty.")
		}
		f, err := os.Open(path)
		if err != nil {
			return IOError(path, err)
		}
		f.Close()
		sources = append(sources, Source{path, info})
		return nil
	}
	for _, pattern := range strings.Split(raw, ",") {
		matches, err := filepath.Glob(pattern)
		if err != nil {
			return nil, Option("source_file", "Invalid file pattern.")
		}
		if len(matches) == 0 {
			return nil, FileIssue("FILE_NOT_FOUND", pattern, "No input file matches this path or pattern.")
		}
		for _, match := range matches {
			info, err := os.Stat(match)
			if err != nil {
				return nil, IOError(match, err)
			}
			if info.IsDir() {
				err = filepath.Walk(match, func(path string, info os.FileInfo, err error) error {
					if err != nil {
						return IOError(path, err)
					}
					if !info.IsDir() {
						if issue := add(path); issue != nil {
							return issue
						}
					}
					return nil
				})
				if err != nil {
					var issue *Issue
					if errors.As(err, &issue) {
						return nil, issue
					}
					return nil, IOError(match, err)
				}
			} else if issue := add(match); issue != nil {
				return nil, issue
			}
		}
	}
	if len(sources) == 0 {
		return nil, FileIssue("FILE_NOT_FOUND", raw, "No regular input files were selected.")
	}
	return sources, nil
}
func VerifySources(sources []Source) *Issue {
	for _, s := range sources {
		if i := s.Verify(); i != nil {
			return i
		}
	}
	return nil
}
