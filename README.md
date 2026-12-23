<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Apache Doris Streamloader

A robust, high-performance and user-friendly alternative to the traditional curl-based Stream Load.



## Key Features

- **Parallel Loading**: Split data files automatically and perform parallel loading
- **Support for Multiple Files and Directories**: Support multiple files and directories load with one shot
- **Path Traversal Support**: Support path traversal when the source files are in directories
- **Resilience and Continuity**: Resume loading from previous failures and cancellations
- **Automatic Retry Mechanism**: Retry automatically when failure
- **Comprehensive and Concise Input Parameters**



## Usage

```shell
doris-streamloader --source_file={FILE_LIST} --url={FE_OR_BE_SERVER_URL}:{PORT} --header={STREAMLOAD_HEADER} --db={TARGET_DATABASE} --table={TARGET_TABLE}
```

- `FILE_LIST`: directory or file list, support \* wildcard
- `FE_OR_BE_SERVER_URL` & `PORT`: Doris FE or BE hostname or IP and HTTP port
- `STREAMLOAD_HEADER`: Stream Load headers in `key:value` form, separated by `?`; local precheck validates the supported input options described below.
- `TARGET_DATABASE` & `TARGET_TABLE`: indicate the target database and table where the data will be loaded

e.g.:

```shell
doris-streamloader --source_file="data.csv" --url="http://localhost:8330" --header="column_separator:|?columns:col1,col2" --db="testdb" --table="testtbl"
```

For additional details and options, refer to our comprehensive docs below.



## Input precheck

The import command now performs **full local precheck by default**, before starting
any upload workers. It validates required options, selected files, CSV structure
and input column counts, or one complete JSON object per JSON Lines record. A
failed precheck prevents all upload requests for this invocation. Successful
precheck automatically continues the normal import; it does not check Doris table
types, permissions or server-side expressions.

Full precheck reads the selected input once before normal upload reads it again.
For an explicit sample, add `--precheck=sample --precheck_records=1000` to the same
command. This checks the first 1000 records **per file** and then imports the whole
input. The report says **Sample only (仅检查样本)** and lists the actual checked
records/bytes and whether EOF was observed. Sample success makes no claim about
unchecked records. There is no `off` or `check-only` mode.

Supported input is uncompressed plain CSV or JSON Lines (`format:json`). CSV uses
the supplied `column_separator`, `enclose` and `escape`; without `columns`, the
first record establishes each file's expected width. Computed column assignments
do not consume input fields. JSON Lines requests explicitly use
`read_json_by_line:true`; conflicting options are rejected. Send-time `--compress`
remains supported. The client supports single-byte record delimiters, and rejects
multiline enclosed CSV fields, CSV header-skipping modes, and precompressed input.
Final records without a terminating delimiter are supported. Specify `escape`
explicitly when using escaped enclosures; server defaults can differ by version.

Precheck streams records with a default 16 MiB per-record limit (including the
terminator); change it explicitly with `--precheck_max_record_bytes`. Reports
retain at most 100 issues and flag incomplete/truncated checks. Do not modify the
input during a run. File identity/size/mtime are checked before import and retries;
this is not a concurrent-write snapshot guarantee. Automatic retries reuse the
same file list and successful precheck, rather than scanning the content again.

## Load results

Use `--output=text` (default) for an overview and detailed result, or
`--output=json` for one JSON document on stdout. Logs and progress go to stderr.
For example, append `--output=json > result.json` to the import command above.

The report includes HTTP and Doris statuses, request/response labels, transactions, row counters,
error details and suggested checks. Missing counters are `null`, not zero.
`confirmed_success_totals` counts only successful batches, including retries once;
failed or unconfirmed runs may leave part of the input unsent. Per-batch counters
from failed responses do not imply committed rows. Response excerpts are bounded
and credentials are redacted.

Exit codes are `0` for success, `1` for local input errors or confirmed business/request failures, and
`2` for an unconfirmed load outcome. A successful load may still filter rows.
`Publish Timeout` means publication may be delayed and does not trigger a retry.
Unconfirmed outcomes (including lost/malformed responses and duplicate labels)
stop automatic retries: check the label/transaction and target data first.
Non-200 HTTP responses are reported as request failures and are not automatically
retried, since the HTTP status alone does not prove that no data was committed.
Reports use `schema_version: 2`, adding `precheck`, `import_started`, and optional
`local_issues`. A precheck failure has category `input_error`, no task responses,
and `import_started: false`; no HTTP/Doris status is invented. Local argument/file
errors also produce the selected final report. An invalid `--output` itself uses
stderr and exit code 1. A local error after import starts preserves observed task
results; any unconfirmed task continues to take precedence. Text and JSON contain
the same facts, including issue codes, locations, reasons and suggestions.

## Docs

[User Guide](https://doris.apache.org/docs/ecosystem/doris-streamloader)

[中文使用文档](https://doris.apache.org/zh-CN/docs/ecosystem/doris-streamloader)



## Build

To build Streamloader, ensure you have golang installed (version >= 1.19.9). For example, on CentOS:

```
yum install golang
```

Then, navigate to the doris-streamloader directory and execute:

**Linux/macOS:**
```
cd doris-streamloader && sh build.sh
```

**Windows:**
```
cd doris-streamloader && build.bat
```



## License

[Apache License, Version 2.0](https://www.apache.org/licenses/LICENSE-2.0)
