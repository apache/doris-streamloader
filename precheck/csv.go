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
	"strings"
	"unicode"
)

// CSVFields counts fields using Doris's configured enclosure/escape dialect.
// Physical record delimiters inside enclosures are deliberately unsupported.
func CSVFields(record []byte, c Config) (int, *Issue) {
	// Doris treats CRLF as one line ending when using the default LF delimiter.
	if c.Delimiter == '\n' {
		record = bytes.TrimSuffix(record, []byte{'\r'})
	}
	count := 0
	for pos := 0; ; {
		count++
		if pos < len(record) && c.Enclose != 0 && record[pos] == c.Enclose {
			pos++
			closed := false
			for pos < len(record) {
				if c.Escape != 0 && record[pos] == c.Escape && pos+1 < len(record) {
					pos += 2
					continue
				}
				if record[pos] == c.Enclose {
					pos++
					closed = true
					break
				}
				pos++
			}
			if !closed {
				return 0, &Issue{Code: "CSV_UNCLOSED_ENCLOSURE", Reason: "Unclosed enclosure or a multiline CSV field; multiline fields are not supported by this client.", Suggestion: "Close the enclosure on the same physical record or remove embedded record delimiters."}
			}
			if pos < len(record) && !bytes.HasPrefix(record[pos:], []byte(c.Separator)) {
				return 0, &Issue{Code: "INVALID_CSV", Reason: "Unexpected bytes after a closed enclosure.", Suggestion: "Check enclosure, escape and separator settings."}
			}
		} else {
			for pos < len(record) && !bytes.HasPrefix(record[pos:], []byte(c.Separator)) {
				pos++
			}
		}
		if pos == len(record) {
			return count, nil
		}
		pos += len(c.Separator)
	}
}

// InputColumns splits only at top level; computed mappings consume no input field.
func InputColumns(s string) (int, *Issue) {
	var parts []string
	start, depth := 0, 0
	var quote byte
	for i := 0; i < len(s); i++ {
		b := s[i]
		if quote != 0 {
			if b == '\\' {
				i++
				continue
			}
			if b == quote {
				if i+1 < len(s) && s[i+1] == quote {
					i++
					continue
				}
				quote = 0
			}
			continue
		}
		switch b {
		case '\'', '"', '`':
			quote = b
		case '(':
			depth++
		case ')':
			depth--
			if depth < 0 {
				return 0, Option("columns", "Unbalanced parentheses.")
			}
		case ',':
			if depth == 0 {
				parts = append(parts, s[start:i])
				start = i + 1
			}
		}
	}
	if quote != 0 || depth != 0 {
		return 0, Option("columns", "Unbalanced quote or parentheses.")
	}
	parts = append(parts, s[start:])
	count := 0
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			return 0, Option("columns", "Empty mapping item.")
		}
		// An input name or assignment starts with an identifier, optionally backtick quoted.
		end := 0
		if part[0] == '`' {
			end = 1
			for end < len(part) {
				if part[end] == '`' {
					end++
					if end < len(part) && part[end] == '`' {
						end++
						continue
					}
					break
				}
				end++
			}
		} else {
			for i, r := range part {
				if !(unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_') {
					break
				}
				end = i + len(string(r))
			}
		}
		if end == 0 {
			return 0, Unsupported("columns", "Cannot determine an input column name in this mapping.")
		}
		tail := strings.TrimSpace(part[end:])
		if tail == "" {
			count++
			continue
		}
		if !strings.HasPrefix(tail, "=") || strings.TrimSpace(tail[1:]) == "" {
			return 0, Option("columns", "Expected a column name or a nonempty computed assignment.")
		}
	}
	if count == 0 {
		return 0, Unsupported("columns", "No explicit input columns; cannot determine record width.")
	}
	return count, nil
}
