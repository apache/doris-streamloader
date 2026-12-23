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
	"encoding/json"
	"strconv"
	"strings"
)

type Config struct {
	Mode            string
	Limit           int64
	LimitSet        bool
	MaxRecordBytes  int
	Format          string
	Separator       string
	Delimiter       byte
	Enclose         byte
	Escape          byte
	ExpectedColumns int
	CheckUTF8       bool
}

func ParseHeaders(raw string) (map[string]string, *Issue) {
	h := map[string]string{}
	for _, item := range strings.Split(raw, "?") {
		if item == "" {
			continue
		}
		kv := strings.SplitN(item, ":", 2)
		if len(kv) != 2 || strings.TrimSpace(kv[0]) == "" {
			return h, Option("header", "Each header must have key:value form.")
		}
		key := strings.ToLower(strings.TrimSpace(kv[0]))
		for _, b := range []byte(key) {
			if !(b >= 'a' && b <= 'z' || b >= '0' && b <= '9' || strings.ContainsRune("!#$%&'*+-.^_`|~", rune(b))) {
				return h, Option("header", "Invalid HTTP header name.")
			}
		}
		for _, b := range []byte(kv[1]) {
			if (b < 32 && b != '\t') || b == 127 {
				return h, Option(key, "Invalid control byte in HTTP header; encode delimiters as hex escapes.")
			}
		}
		switch key {
		case "column_separator", "line_delimiter", "enclose", "escape":
			if strings.Trim(kv[1], " \t") != kv[1] {
				return h, Option(key, "HTTP strips surrounding whitespace; use hex escapes for delimiters.")
			}
		}
		kv[1] = strings.Trim(kv[1], " \t")
		if old, ok := h[key]; ok && old != kv[1] {
			return h, Option(key, "Conflicting values for the same header.")
		}
		h[key] = kv[1]
	}
	return h, nil
}

// DecodeDelimiter interprets documented CLI escapes without changing HTTP values.
func DecodeDelimiter(s string) (string, error) {
	var out strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] != '\\' {
			out.WriteByte(s[i])
			continue
		}
		i++
		if i >= len(s) {
			return "", Option("delimiter", "Incomplete escape sequence.")
		}
		switch s[i] {
		case 'n':
			out.WriteByte('\n')
		case 'r':
			out.WriteByte('\r')
		case 't':
			out.WriteByte('\t')
		case '\\':
			out.WriteByte('\\')
		case 'x':
			if i+2 >= len(s) {
				return "", Option("delimiter", "Hex escapes require two digits.")
			}
			b, e := strconv.ParseUint(s[i+1:i+3], 16, 8)
			if e != nil {
				return "", Option("delimiter", "Invalid hex escape.")
			}
			out.WriteByte(byte(b))
			i += 2
		default:
			return "", Option("delimiter", "Unsupported delimiter escape.")
		}
	}
	return out.String(), nil
}

// Normalize validates local parsing options and returns the exact request headers.
func Normalize(c Config, h map[string]string, compress bool) (Config, *Issue) {
	if c.Mode != "full" && c.Mode != "sample" {
		return c, Option("precheck", "Use full or sample.")
	}
	if c.Mode == "sample" && (!c.LimitSet || c.Limit <= 0) {
		return c, Option("precheck_records", "Sample mode requires an explicit positive record limit.")
	}
	if c.Mode == "full" && c.LimitSet {
		return c, Option("precheck_records", "A record limit is only valid in sample mode.")
	}
	if c.MaxRecordBytes <= 0 {
		return c, Option("precheck_max_record_bytes", "The record byte limit must be positive.")
	}
	c.Format = strings.ToLower(h["format"])
	if c.Format == "" {
		c.Format = "csv"
	}
	h["format"] = c.Format
	if c.Format != "csv" && c.Format != "json" {
		return c, Unsupported("format", "Precheck supports plain CSV and JSON Lines.")
	}
	c.Delimiter = '\n'
	c.Separator = "\t"
	// No escape header means no client-assumed escape processing.
	c.Escape = 0
	if v, ok := h["line_delimiter"]; ok {
		d, e := DecodeDelimiter(v)
		if e != nil || len(d) != 1 {
			return c, Unsupported("line_delimiter", "This client requires a single-byte record delimiter.")
		}
		c.Delimiter = d[0]
	}
	if v, ok := h["skip_lines"]; ok {
		n, e := strconv.Atoi(v)
		if e != nil || n < 0 {
			return c, Option("skip_lines", "Expected a nonnegative integer.")
		}
		if n != 0 {
			return c, Unsupported("skip_lines", "Header skipping across batched requests is not supported by precheck.")
		}
	}
	if v, ok := h["compress_type"]; ok {
		if compress && !strings.EqualFold(v, "lz4") {
			return c, Option("compress_type", "Send-time compression requires LZ4.")
		}
		if !compress && !strings.EqualFold(v, "plain") {
			return c, Unsupported("compress_type", "Input must be an uncompressed local file; use --compress for send-time LZ4.")
		}
	}
	if _, ok := h["content-encoding"]; ok {
		return c, Option("content-encoding", "Use --compress to control send-time compression.")
	}
	for _, k := range []string{"read_json_by_line", "strip_outer_array", "trim_double_quotes", "strict_mode", "fuzzy_parse", "num_as_string"} {
		if v, ok := h[k]; ok {
			if !strings.EqualFold(v, "true") && !strings.EqualFold(v, "false") {
				return c, Option(k, "Expected true or false.")
			}
			h[k] = strings.ToLower(v)
		}
	}
	if v, ok := h["max_filter_ratio"]; ok {
		n, e := strconv.ParseFloat(v, 64)
		if e != nil || !(n >= 0 && n <= 1) {
			return c, Option("max_filter_ratio", "Expected a number between 0 and 1.")
		}
	}
	if c.Format == "json" {
		for _, k := range []string{"column_separator", "enclose", "escape", "trim_double_quotes"} {
			if _, ok := h[k]; ok {
				return c, Option(k, "CSV parsing options conflict with JSON Lines.")
			}
		}
		if h["read_json_by_line"] == "false" || h["strip_outer_array"] == "true" {
			return c, Option("read_json_by_line/strip_outer_array", "JSON Lines requires one object per record.")
		}
		h["read_json_by_line"] = "true"
		c.Separator = ""
		if v, ok := h["jsonpaths"]; ok {
			var paths []string
			if json.Unmarshal([]byte(v), &paths) != nil || len(paths) == 0 {
				return c, Option("jsonpaths", "Expected a nonempty JSON array of path strings.")
			}
		}
		if v, ok := h["json_root"]; ok && !strings.HasPrefix(v, "$") {
			return c, Option("json_root", "Expected a JSON path starting with $.")
		}
	} else {
		for _, k := range []string{"read_json_by_line", "strip_outer_array", "jsonpaths", "json_root", "fuzzy_parse", "num_as_string"} {
			if _, ok := h[k]; ok {
				return c, Option(k, "JSON options conflict with CSV.")
			}
		}
		if v, ok := h["column_separator"]; ok {
			s, e := DecodeDelimiter(v)
			if e != nil || s == "" {
				return c, Option("column_separator", "Expected a nonempty valid separator.")
			}
			c.Separator = s
		}
		if strings.IndexByte(c.Separator, c.Delimiter) >= 0 {
			return c, Option("column_separator", "The column separator must not contain the record delimiter.")
		}
		for _, k := range []string{"enclose", "escape"} {
			if v, ok := h[k]; ok {
				if len(v) != 1 {
					return c, Option(k, "Expected one byte.")
				}
				if k == "enclose" {
					c.Enclose = v[0]
				} else {
					c.Escape = v[0]
				}
			}
		}
		if c.Enclose != 0 && ((c.Escape != 0 && c.Enclose == c.Escape) || c.Enclose == c.Delimiter || strings.IndexByte(c.Separator, c.Enclose) >= 0) {
			return c, Option("enclose", "Enclose must differ from escape and delimiters.")
		}
	}
	if v, ok := h["columns"]; ok {
		n, issue := InputColumns(v)
		if issue != nil {
			return c, issue
		}
		if c.Format == "csv" {
			c.ExpectedColumns = n
		}
	}
	return c, nil
}
