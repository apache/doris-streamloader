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
- `STREAMLOAD_HEADER`: supports all headers as `curl` Stream Load does，multiple headers are separated by '?'
- `TARGET_DATABASE` & `TARGET_TABLE`: indicate the target database and table where the data will be loaded

e.g.:

```shell
doris-streamloader --source_file="data.csv" --url="http://localhost:8330" --header="column_separator:|?columns:col1,col2" --db="testdb" --table="testtbl"
```

For additional details and options, refer to our comprehensive docs below.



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

Exit codes are `0` for success, `1` for confirmed business/request failures, and
`2` for an unconfirmed load outcome. A successful load may still filter rows.
`Publish Timeout` means publication may be delayed and does not trigger a retry.
Unconfirmed outcomes (including lost/malformed responses and duplicate labels)
stop automatic retries: check the label/transaction and target data first.
Non-200 HTTP responses are reported as request failures and are not automatically
retried, since the HTTP status alone does not prove that no data was committed.
Reports use `schema_version: 1`. Argument and file initialization errors use stderr
and a nonzero exit status; the structured report covers requests in the load phase.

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
