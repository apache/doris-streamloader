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
	"bytes"
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"

	log "github.com/sirupsen/logrus"
)

func TestRedaction(t *testing.T) {
	r := NewRedactor("root", "p@ssword", map[string]string{"Authorization": "Bearer private-value", "X-API-Key": "key-secret"})
	for _, input := range []string{
		"p@ssword", "Bearer private-value", "key-secret",
		"Basic " + base64.StdEncoding.EncodeToString([]byte("root:p@ssword")),
		"http://root:p%40ssword@host/path?token=url-secret&label=keep",
		`{"password":"other-secret","Authorization":"Bearer other-token"}`,
		"Authorization: Bearer third-secret\nContent-Type: application/json",
	} {
		out := r.Redact(input)
		for _, secret := range []string{"p@ssword", "p%40ssword", "private-value", "key-secret", "url-secret", "other-secret", "other-token", "third-secret", base64.StdEncoding.EncodeToString([]byte("root:p@ssword"))} {
			if strings.Contains(out, secret) {
				t.Fatalf("leaked %q in %q", secret, out)
			}
		}
	}
	if got := r.Redact("Label batch-1; unknown failure; 12 rows"); got != "Label batch-1; unknown failure; 12 rows" {
		t.Fatal("damaged diagnostics")
	}
}
func TestLogFormatterRedactsFields(t *testing.T) {
	var output bytes.Buffer
	logger := log.New()
	logger.SetOutput(&output)
	logger.SetFormatter(&redactingFormatter{formatter: &log.TextFormatter{}, redactor: NewRedactor("root", "secret-pass", nil)})
	logger.WithFields(log.Fields{"Authorization": "Bearer hidden", "error": "secret-pass"}).Error("url=http://u:pw@host/a?token=hidden-token")
	for _, secret := range []string{"secret-pass", "Bearer hidden", "hidden-token", "u:pw"} {
		if strings.Contains(output.String(), secret) {
			t.Fatalf("leaked %q", secret)
		}
	}
}

func TestEscapedCredentials(t *testing.T) {
	secret := "quote\"and\nnewline"
	r := NewRedactor("root", secret, nil)
	raw, _ := json.Marshal(map[string]string{"Message": "echo: " + secret})
	encoded, _ := json.Marshal(secret)
	if strings.Contains(r.Redact(string(raw)), string(encoded[1:len(encoded)-1])) {
		t.Fatal("escaped secret leaked")
	}
}
