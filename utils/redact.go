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

package utils

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/url"
	"regexp"
	"sort"
	"strings"

	log "github.com/sirupsen/logrus"
)

var credentialURL = regexp.MustCompile(`https?://[^\s<>"']+`)
var sensitiveAssignment = regexp.MustCompile(`(?i)(["']?(?:authorization|proxy-authorization|password|passwd|token|access_token|api[_-]?key|secret|cookie|set-cookie)["']?\s*[:=]\s*)(?:"(?:\\.|[^"\\\r\n])*"|'[^'\r\n]*'|[^\r\n,;&}]+)`)

// Redactor is immutable and safe to share between workers.
type Redactor struct{ secrets []string }

func SensitiveKey(key string) bool {
	key = strings.ToLower(key)
	return strings.Contains(key, "authorization") || strings.Contains(key, "password") || strings.Contains(key, "token") || strings.Contains(key, "secret") || strings.Contains(key, "cookie") || strings.Contains(key, "api-key") || strings.Contains(key, "api_key")
}

func NewRedactor(user, password string, headers map[string]string) *Redactor {
	values := []string{password, base64.StdEncoding.EncodeToString([]byte(user + ":" + password))}
	for key, value := range headers {
		if SensitiveKey(key) {
			values = append(values, value)
		}
	}
	secrets := make([]string, 0, len(values)*3)
	for _, value := range values {
		if value != "" {
			encoded, _ := json.Marshal(value)
			secrets = append(secrets, value, string(encoded[1:len(encoded)-1]), url.QueryEscape(value), url.PathEscape(value))
		}
	}
	sort.Slice(secrets, func(i, j int) bool { return len(secrets[i]) > len(secrets[j]) })
	return &Redactor{secrets: secrets}
}

func (r *Redactor) Redact(value string) string {
	value = credentialURL.ReplaceAllStringFunc(value, func(raw string) string {
		u, err := url.Parse(raw)
		if err != nil {
			return "[invalid URL]"
		}
		changed := false
		if u.User != nil {
			changed = true
			u.User = url.User("REDACTED")
		}
		query := u.Query()
		for key := range query {
			if SensitiveKey(key) {
				changed = true
				query.Set(key, "REDACTED")
			}
		}
		if !changed {
			return raw
		}
		u.RawQuery = query.Encode()
		return u.String()
	})
	value = sensitiveAssignment.ReplaceAllString(value, "${1}[REDACTED]")
	if r != nil {
		for _, secret := range r.secrets {
			value = strings.ReplaceAll(value, secret, "[REDACTED]")
		}
	}
	return value
}

type redactingFormatter struct {
	formatter log.Formatter
	redactor  *Redactor
}

func (f *redactingFormatter) Format(entry *log.Entry) ([]byte, error) {
	safe := *entry
	safe.Message = f.redactor.Redact(entry.Message)
	safe.Data = make(log.Fields, len(entry.Data))
	for key, value := range entry.Data {
		if SensitiveKey(key) {
			safe.Data[key] = "[REDACTED]"
		} else {
			safe.Data[key] = f.redactor.Redact(fmt.Sprint(value))
		}
	}
	return f.formatter.Format(&safe)
}
