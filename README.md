# DagFoundry Container

Run one versioned ETL or reporting operation per process or Docker container. The runner validates a JSON request, loads only the selected Python handler and drivers on demand via `importlib`, and emits a compact result reference (`DF_RESULT ...`). Airflow can schedule, cache, and retry every step independently.

## Run the local pilot

With Python 3.11+ and `uv`, run these commands from the project root:

```sh
uv sync --locked
uv run --locked python examples/pipeline.py
uv run --locked python examples/pipeline.py --project --run-id projected
```

To test a quality gate failure:

```sh
uv run --locked python examples/pipeline.py --invalid --run-id invalid
```

## Run in Docker

Build the slim base image or bundle optional extras via `ARG EXTRAS`:

```sh
docker build -t dagfoundry-container:dev .
docker build --build-arg EXTRAS="--extra cloud --extra duckdb --extra reporting --extra sftp" -t dagfoundry-container:full .
docker run --rm dagfoundry-container:dev catalog
```

The `pdf` and `reporting` extras also install the system libraries and font that WeasyPrint needs. Outside Docker, [install Pango](https://doc.courtbouillon.org/weasyprint/stable/first_steps.html#installation) yourself.

The container runs as non-root UID `10001` with `/data` as `DAGFOUNDRY_DATA_DIR`.

## Optional dependency extras

| Extra | Packages | Enables |
| --- | --- | --- |
| `gcp` | `google-cloud-storage` | `gcs.extract@1`, GCS `ObjectDatasetStore`, GCS report delivery |
| `azure` | `azure-storage-blob`, `azure-identity` | `azure_blob.extract@1`, Azure `ObjectDatasetStore`, Azure report delivery |
| `cloud` | `gcp` + `azure` | All cloud object storage backends (S3 is included in base via `boto3`) |
| `postgres` | `psycopg` | PostgreSQL sources, load targets and run tracking (`postgresql+psycopg://` URLs) |
| `duckdb` | `duckdb` | `quality.validate@1` DuckDB SQL engine |
| `polars` | `polars` | `quality.validate@1` Polars engine |
| `validation` | `duckdb` + `polars` | All optional validation engines (`python` streaming engine is built-in) |
| `sftp` | `paramiko` | `sftp.extract@1` and SFTP report delivery |
| `excel` | `openpyxl` | `report.generate@1` `.xlsx` output |
| `pdf` | `weasyprint` | `report.generate@1` `.pdf` output |
| `reporting` | `excel` + `pdf` | All optional report renderers (`delimited`, `json`, `jsonl`, `fixed_width`, `html` are built-in) |

## Operation catalog

Run `uv run --locked dagfoundry-container catalog` to print the full JSON schemas without importing any connector drivers.

### Extractors
| Operation | Description | Output |
| --- | --- | --- |
| `database.extract@1` | Parameterized read-only SQL (`query` + `params`) or allowlisted `table`, multi-DB server support, `url` / `basic` / `token` auth | `records` |
| `rest.extract@1` | Paginated HTTPS JSON API with `none` / `bearer` / `api_key` / `basic` / `oauth2_client_credentials` auth and bounded retry/backoff | `records` |
| `graphql.extract@1` | Query-only GraphQL with Relay `endCursor` pagination, HTTP auth strategies, and retry/backoff | `records` |
| `s3.extract@1` | Amazon S3 / S3-compatible object extraction with file normalization (`gzip`/`bz2`, encodings, BOM, CSV/TSV/pipe, JSON, JSONL, fixed-width) | `records` |
| `gcs.extract@1` | Google Cloud Storage object extraction with file normalization | `records` |
| `azure_blob.extract@1` | Azure Blob Storage object extraction with file normalization | `records` |
| `sftp.extract@1` | SFTP extraction (password / private-key auth, strict `known_hosts`) with file normalization | `records` |

### Transforms & Validation
| Operation | Description | Output |
| --- | --- | --- |
| `transform.project@1` | Select a subset of columns | `records` |
| `transform.normalize@1` | Declarative data normalization (`normalize_columns`, `rename`, `flatten`, `trim`, `empty_to_null`, `case`, `regex_replace`, `cast`, `fill_null`) and column appenders (`add_constant`, `concat`, `coalesce`, `compute`) | `records` |
| `transform.filter@1` | Declarative row filtering (`compare`, `in`, `is_null`, `text`, `all`/`any`, `negate`) | `records` |
| `transform.append@1` | Union multiple datasets (`strict` or `union` schema mode + optional `source_column`) | `records` |
| `transform.join@1` | Memory-bounded hash join (`inner`, `left`, `right`, `full`) across two datasets | `records` |
| `transform.aggregate@1` | Memory-bounded `GROUP BY` aggregation (`sum`, `count`, `count_distinct`, `avg`, `min`, `max`) | `records` |
| `quality.validate@1` | Declarative quality checks (`not_null`, `unique`, `accepted_values`, `range`, `regex`, `length`, `column_type`, `row_count`) with switchable `python` / `duckdb` / `polars` engines | `records` |

### Reporting, Load & Notifications
| Operation | Description | Output |
| --- | --- | --- |
| `report.generate@1` | Client-specific column mapping, formatting, sorting, summary totals, and rendering (`delimited`, `json`, `jsonl`, `fixed_width`, `html`, `excel`, `pdf`) | `report` |
| `report.deliver@1` | Deliver a verified report artifact to Cloud Storage (`s3`/`gcs`/`azure_blob`), SFTP, or Email | `receipt` |
| `warehouse.load@1` | Transactional database load (`append` or `replace`, multi-DB support, atomic replay receipts) | `receipt` |
| `notify.email@1` | SMTP notification (`starttls`/`ssl`/`plain`, `login`/`oauth2`, recipient allowlists) with optional CSV/JSON/JSONL dataset attachment | `receipt` |

## Deployment configuration (environment variables)

Credentials, hosts, and allowlists are always provided by the deployment — never in `DAGFOUNDRY_REQUEST`:

| Env Var | Purpose |
| --- | --- |
| `DAGFOUNDRY_REQUEST` | JSON task request payload (max 32 KiB) |
| `DAGFOUNDRY_DATA_DIR` | Local staging root directory (defaults to `.data`) |
| `DAGFOUNDRY_SECRETS_DIR` | Optional mounted secret-files directory (falls back to environment variables) |
| `DAGFOUNDRY_SOURCES_FILE` | JSON map of source aliases → extractor configs |
| `DAGFOUNDRY_STORE_FILE` | JSON map of store aliases → cloud `ObjectStore` staging configs (defaults to local `staging`) |
| `DAGFOUNDRY_TARGETS_FILE` | JSON map of target aliases → `SqlTargetConfig` (defaults to pilot SQLite `warehouse_write`) |
| `DAGFOUNDRY_EMAIL_FILE` | JSON map of email target aliases → `EmailTransportConfig` |
| `DAGFOUNDRY_DELIVERY_FILE` | JSON map of delivery target aliases → `ReportDeliveryConfig` (`cloud_storage`, `sftp`, `email`) |

- A cloud store needs permission to read and create objects. An S3 store also needs `s3:ListBucket`: without it, S3 answers 403 instead of 404 for a missing object, and the first publish fails with `source_request_failed`.
- Success prints one `DF_RESULT {...}` line to stdout (max 4 KiB).
- Failures print one sanitized `DF_ERROR {"code": "..."}` line to stderr and exit nonzero (`143` on `SIGTERM`).

### Track runs in PostgreSQL

`tracking.record@1` writes to a SQLite file in `DAGFOUNDRY_DATA_DIR` unless its target is in `DAGFOUNDRY_TARGETS_FILE`. To use PostgreSQL, build the image with `--extra postgres` and point the target at an environment variable that holds the database URL.

```json
{"tracking_write": {"url_env": "TRACKING_DB_URL", "tables": ["df_pipeline_runs", "df_task_attempts"]}}
```

## Development checks

```sh
uv run --locked pytest
uv run --locked ruff check .
uv run --locked ruff format --check .
uv run --locked mypy
```

See [docs/dagfoundry-container.md](docs/dagfoundry-container.md) for the broader architecture and Airflow operator integration plan.

## License

[Apache License 2.0](LICENSE).
