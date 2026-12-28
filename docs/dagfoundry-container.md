# dagfoundry-container

[Project index](../../dagfoundry/README.md) · [Compiler architecture](../../dagfoundry/docs/architecture.md) · [Shared Airflow extensions](../../dagfoundry-plugins/docs/dagfoundry-plugins.md) · [Implementation plan](#implementation-plan)

**Design proposal, partly built.** Build one reusable image named `dagfoundry-container` and one Airflow operator named `DagFoundryDockerOperator`. Each task attempt starts a fresh container, runs one registered operation and exits. Airflow can then retry a failed load without repeating an expensive extract.

The GitHub repository `dagfoundry/dagfoundry-container` owns the image and the ETL protocol. Its sibling `dagfoundry/dagfoundry-plugins` owns the Airflow operator. See [repository boundaries](../../dagfoundry/docs/architecture.md#repository-boundaries) for the release process.

The first milestone is a hand-written Airflow DAG that moves a small fixture through three isolated containers. Run the same DAG against local and remote Docker by changing only the deployment configuration. The [README](../README.md) documents what works today: the runner, the operations and their catalog, and the Docker image. The Airflow operator is in [dagfoundry-plugins](https://github.com/dagfoundry/dagfoundry-plugins). The code sketches below illustrate the original design. Use the [sample request](../examples/extract.json) and the CLI catalog for the current protocol.

## How a task runs

```mermaid
flowchart LR
    A["Pipeline YAML"] --> B["DagFoundry compiler"]
    C["Hand-written DAG"] --> D["DagFoundryDockerOperator"]
    B --> D
    D -->|"One request per attempt"| E["dagfoundry-container"]
    E --> R["Look up operation ID in the image registry"]
    R -->|"importlib.import_module"| F["Call the selected handler"]
    F <--> G["Source or target connector"]
    F <--> H["Shared datasets and manifests"]
    E -->|"Result metadata"| D
    D -->|"Named references"| I["Airflow XCom"]
```

| Component | Owns |
| --- | --- |
| DagFoundry compiler | Validate operation versions, parameters and data dependencies offline. Record the image digest and contract versions in the deployment manifest. |
| Airflow | Schedule dependencies, enforce pools and task timeouts, supervise attempts, retry according to policy and record task state. |
| `DagFoundryDockerOperator(DockerOperator)` | Bind one task to an approved deployment configuration, prepare the request, delegate the container lifecycle to the provider and return validated metadata. |
| `dagfoundry-container` | Validate the request again, load the selected handler and connectors dynamically with `importlib`, process bounded batches and report the outcome. |
| Connectors and artifact store | Resolve authorized data access, read snapshots, publish immutable datasets and commit writes using the guarantees each backend supports. |

Within the compiler, keep Airflow imports in [`dagfoundry.airflow`](../../dagfoundry/src/dagfoundry/airflow/__init__.py). The reusable operator lives in [`dagfoundry-plugins`](../../dagfoundry-plugins/docs/dagfoundry-plugins.md) so hand-written DAGs can use it independently. The image has its own Python package and dependency lock. It needs neither Airflow nor the DAG files. The offline compiler needs no Docker client, connector drivers or running services.

## First pipeline

Use the operation names and `records` output from the [ingestion template](../../dagfoundry/examples/templates/database_ingestion.yaml). For the pilot, bind the source to a fixed set of synthetic customers and the target to a persistent test store. These fixtures exercise real transfers between containers without choosing a database, file format or cloud.

This sketch shows how a DAG author would call the operator. The deployment bundle supplies `runtime`.

```python
from dagfoundry_plugins.operators.docker import DagFoundryDockerOperator

extract = DagFoundryDockerOperator(
    task_id="extract",
    runtime=runtime,
    operation="database.extract@1",
    arguments={"table": "customers"},
)
validate = DagFoundryDockerOperator(
    task_id="validate",
    runtime=runtime,
    operation="quality.validate@1",
    inputs={"records": extract.output["records"]},
    arguments={"checks": [{"kind": "not_null", "column": "customer_id"}]},
)
load = DagFoundryDockerOperator(
    task_id="load",
    runtime=runtime,
    operation="warehouse.load@1",
    inputs={"records": validate.output["records"]},
    arguments={"table": "dim_customers"},
)
```

`runtime` is a serializable reference to trusted deployment settings. It binds the source, target and artifact store to logical names. The deployment controls which tables and actions each task may access. The existing template omits `checks`, so the proposed default verifies manifest integrity and schema consistency. The Python pilot adds a customer-specific rule.

| Operation | Reads | Publishes on success |
| --- | --- | --- |
| `database.extract@1` | A table at a stable snapshot or partition | `records`, a reference to an immutable dataset manifest |
| `quality.validate@1` | `records` and declared checks | The same `records` reference after all checks pass. A failed check blocks the load. |
| `warehouse.load@1` | Validated `records` and a destination table | `receipt`, a reference to the committed write |
| `transform.project@1` | `records` and a list of selected columns | A new `records` reference. Add this between extract and validate to prove transformations can create new datasets. |

The operator exposes `inputs` as a templated field while preserving the parent's template fields. Returning a dictionary with `multiple_outputs=True` and `do_xcom_push=True` gives each port a named XCom. Verify the two inferred edges and both resolved references in Airflow. [Custom operators](https://airflow.apache.org/docs/apache-airflow/stable/howto/custom-operator.html) · [XComs](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/xcoms.html)

Later, the compiler maps `uses` to `operation`, separates typed references in `with` into `inputs`, and passes the remaining values as `arguments`. For example, `records: {from: validate, output: records}` becomes `validate.output["records"]`. A `needs` edge only sets order. The [v0.1 schema](../../dagfoundry/docs/schema.md#not-in-this-version) defers typed references to v0.5. Keep the pilot independent of that work.

## Operator and container contract

Keep three versions separate. `@1` selects the operation's public behavior. `protocol: 1` selects the request and result format. An immutable image digest selects the exact implementation. A release manifest ties these to the catalog fingerprint and tested provider version.

1. **At DAG construction**, store plain configuration and symbolic inputs. Supply the approved image and fixed command `["run"]` to the parent constructor. Do no network, secret or data lookups.
2. **In `execute(context)`**, validate the resolved input references, add run identity and set the container environment variable `DAGFOUNDRY_REQUEST` to the JSON request. Pass only non-sensitive metadata. Call `super().execute(context)` once.
3. **Inside the image**, the entry point `dagfoundry-container` receives the `run` command. Check the protocol, operation version, argument schema, input references and allowed bindings before importing ETL modules. [Load the selected handler dynamically](#dynamic-module-loading), invoke it once and close all writers.
4. **On success**, emit one final line beginning with `DF_RESULT ` followed by compact JSON. Exit zero only after publication. The operator verifies the prefix, size, protocol, operation, attempt ID, declared ports and authorized storage locations. Return only the validated `outputs` dictionary. A missing or invalid result fails the task even on exit zero.

For the pilot, cap the UTF-8 request at 32 KiB and the final result line at 4 KiB. Reject oversized messages. Put large specifications in approved storage and pass a versioned reference. The following extract request and result illustrate the JSON payloads. The operator supplies a stable environment ID, a locked release reference and a fresh `attempt_id` for every launch. A scheduled invocation can also carry an explicit data interval.

```json
{
  "protocol": 1,
  "operation": "database.extract@1",
  "context": {
    "environment": "pilot",
    "release": "fixture-release-001",
    "dag_id": "customer_ingestion",
    "run_id": "fixture-001",
    "task_id": "extract",
    "map_index": -1,
    "try_number": 1,
    "attempt_id": "attempt-a"
  },
  "bindings": {"source": "customers_read", "store": "staging"},
  "arguments": {"table": "customers"},
  "inputs": {}
}
```

```json
{
  "protocol": 1,
  "operation": "database.extract@1",
  "attempt_id": "attempt-a",
  "outputs": {
    "records": {"store": "staging", "manifest": "datasets/881fcc8ce181ddf6fe9e7e9c06d11e766872544a88d9775fc9f1ea83387ccc4c/manifest.json"}
  },
  "metrics": {"dataset_rows": 100, "rows_written": 100}
}
```

The manifest lists immutable data parts, format, schema version, counts and checksums. Resolve its key within the approved store and verify it before reading. Keep rows, credentials, signed URLs and worker paths out of the protocol, logs and XCom.

**Provider dependency.** With `xcom_all=False`, `retrieve_output=False` and XCom enabled, Docker provider 4.6.1 returns the last line of combined stdout and stderr. It buffers the lines while the task runs. Limit progress events, log counts and durations, and flush all log producers before the result. Test this behavior on every provider upgrade. [DockerOperator source](https://airflow.apache.org/docs/apache-airflow-providers-docker/stable/_modules/airflow/providers/docker/operators/docker.html)

## Dynamic module loading

The DAG sends a versioned ID such as `database.extract@1`. The image contains a registry that maps each exact ID to a Python `module:callable` target. The runner uses [`importlib.import_module()`](https://docs.python.org/3/library/importlib.html#importlib.import_module) to import the module at execution time, then looks up and calls the function. A validation task can run without importing the extract and load implementations.

The following sketch belongs in `src/dagfoundry_container/dispatch.py` in the container repository. The two mappings represent trusted metadata packaged with the image.

```python
import importlib

OPERATIONS = {
    "database.extract@1": "dagfoundry_container.operations.database.extract_v1:run",
    "quality.validate@1": "dagfoundry_container.operations.quality.validate_v1:run",
    "warehouse.load@1": "dagfoundry_container.operations.warehouse.load_v1:run",
}
CONNECTORS = {
    "fixture.source@1": "dagfoundry_container.connectors.fixture_source_v1:create",
    "fixture.target@1": "dagfoundry_container.connectors.fixture_target_v1:create",
}


def resolve(registry, reference):
    if reference not in registry:
        raise LookupError("Unknown component or version")
    module_name, function_name = registry[reference].split(":")
    module = importlib.import_module(module_name)
    function = getattr(module, function_name, None)
    if not callable(function):
        raise TypeError("Registered target is missing or not callable")
    return function


def dispatch(request, services):
    run = resolve(OPERATIONS, request["operation"])
    return run(request, services)
```

The runner passes a validated request and runtime services to `run`. When a handler needs a connector, the services layer looks up the approved binding, maps its alias (for example, `customers_read`) to a connector ID and calls `resolve(CONNECTORS, connector_id)` to obtain the `create(binding)` factory. Validate the connector's capabilities before writing and the handler's result before reporting success.

Keep module paths inside the pinned image. Reject module overrides in requests and unknown versions before import. Keep package initializers free of eager handler imports, connection setup and writes. The compiler and Airflow operator use the published contracts without importing ETL implementations.

To add `transform.project@1`, implement `dagfoundry_container.operations.transform.project_v1:run`, register the target, add its operation schema and build a new image. The dispatcher and Docker operator stay unchanged.

**When teams ship their own packages.** Keep the explicit registry while the container project owns the handlers. If teams later distribute handlers as separate wheels, use [Python package entry points](https://packaging.python.org/en/latest/guides/creating-and-discovering-plugins/) to discover them during the image build. For example, a finance package could advertise `finance.reconcile.v1` in the `dagfoundry_container.operations` group. Match it to the catalog's `finance.reconcile@1` and verify the supplying package against the dependency lock.

Use [`importlib.metadata.entry_points()`](https://docs.python.org/3/library/importlib.metadata.html#entry-points) to inspect the declarations. Reject duplicate IDs, conflicts with built-ins and missing schemas before producing one registry for the image. At runtime the same dispatcher loads just the selected implementation. These ETL declarations are independent of [Airflow plugin registration](../../dagfoundry-plugins/docs/dagfoundry-plugins.md#packaging-and-airflow-discovery).

**Image tests.** Verify that the operation registry matches the published catalog, resolve every target and check its call signature. In a fresh process, dispatch a single operation and confirm unrelated handlers and drivers remain unloaded. Test that an unknown ID causes no import and a missing module, missing dependency or invalid callable fails before any write.

## Failures and retries

| Event | Required behavior |
| --- | --- |
| Invalid input or failed quality check | Emit a sanitized error code and summary, exit nonzero and publish no success result. Default to zero retries for deterministic checks. |
| Registered module or callable unavailable | Report the component ID and a sanitized loading error, exit nonzero and leave the destination untouched. Never fall back to another version. |
| Interrupted extract or transform | Write under a unique attempt prefix. Publish a manifest only after all parts pass verification. Readers ignore unpublished parts. |
| Duplicate or overlapping attempt | Use a stable key scoped by environment, DAG, run, task and map index. Atomically create the commit record only if absent. Reuse an existing matching commit and return its reference with the new attempt ID. Fail on a different request fingerprint. |
| Destination committed but Airflow missed the result | The destination must support an idempotency key or store its receipt in the same transaction as the write. On retry, recover the receipt. Disable automatic retries for unsafe writes and require reconciliation before replay. |
| Cancellation or worker loss | Preserve the provider's `on_kill` behavior. Handle termination in the runner, label containers by attempt and reconcile orphaned containers and abandoned staging data after a grace period. Never delete referenced data during cleanup. |

Fingerprint the operation, locked implementation, normalized arguments, logical bindings and immutable inputs or snapshot. Exclude attempt-specific fields. Pin the source snapshot before reading when replay requires stable input. A separate DAG run gets a new key. Cross-run deduplication requires an explicit business key or partition policy. Keep retries in Airflow and durable commit records in the data system. [Airflow task best practices](https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html)

## Deployment options

| Setting | Local Docker or Compose | Remote Docker or multiple hosts |
| --- | --- | --- |
| Docker access | A trusted Airflow worker accesses the local engine. | Workers reach a restricted engine endpoint using verified mutual TLS. |
| Shared store | An explicitly mounted named volume on the same daemon, or a network store. | A durable network store reachable from every runtime container. |
| Task credentials | Read-only, task-scoped secret files provisioned on the daemon host. | Workload identity where available, or task-scoped credentials provisioned on the execution host. |
| Portability test | Remove each container before starting its consumer. | Run the consumer on another host with no shared worker filesystem. |

Set `mount_tmp_dir=False` in both configurations and use container-local scratch only for disposable work. Docker resolves bind mounts on the daemon host. A worker-local file cannot serve as the remote handoff. [Docker bind mounts](https://docs.docker.com/engine/storage/bind-mounts/) · [DockerOperator configuration](https://airflow.apache.org/docs/apache-airflow-providers-docker/stable/_api/airflow/providers/docker/operators/docker/index.html)

The deployment owns the image digest, engine URL, registry authentication, network, mounts, resource limits and cleanup policy. Reserve `docker_conn_id` for registry access. The runtime resolves data aliases through its own authorized credential source. Never forward an Airflow connection object or mount the Docker socket into an ETL container.

Run as a non-root user with privileged mode disabled. Restrict daemon access to trusted workers. Keep arbitrary images, commands, Python imports and Docker options out of pipeline parameters. A custom operator cannot enforce these restrictions against someone who can deploy unrestricted DAG code. [Docker Engine security](https://docs.docker.com/engine/security/) · [Protect daemon access](https://docs.docker.com/engine/security/protect-access/)

## Adding operations and connectors

Start with one image and explicitly registered handlers. Separate an operation's behavior from the systems it can access. Adding a destination should require a connector and its tests, with no change to the operator.

| Repository | Path from its root | Responsibility |
| --- | --- | --- |
| `dagfoundry-container` | `contracts/etl/` | Publish versioned request, result, dataset and operation schemas with the catalog and test fixtures for both consumers. |
| `dagfoundry-container` | `Dockerfile`, `pyproject.toml`, `src/` | Package the runner, dispatcher, handlers, connectors and storage implementations. |
| `dagfoundry-plugins` | `src/dagfoundry_plugins/operators/docker.py` | Translate between Airflow task context and the ETL protocol in the `DockerOperator` subclass. |
| `dagfoundry-plugins` | `tests/integration/container/` | Exercise the hand-written pilot DAG against a pinned image on local and remote Docker. Test failure recovery. |
| `dagfoundry` | `src/dagfoundry/registry/etl.py` | Load the released operation catalog offline and validate typed ports and nested fields while preserving the [four existing built-ins](../../dagfoundry/docs/operations.md). |
| `dagfoundry` | `src/dagfoundry/airflow/docker.py` | Map a resolved task to the shared operator's arguments. |
| `dagfoundry` | `tests/integration/` | Check generated DAGs against the pilot using pinned releases of the wheel and image. |

Each handler declares its parameters, ports, required connector capabilities, side effects and retry guarantees. A source opens a snapshot and yields batches. A destination stages batches, commits and looks up receipts. A store publishes and opens manifests. Fail before writing when the selected connector lacks a required capability.

Add operations in groups as real pipelines need them. Start with projection, renaming, casting, filtering and schema checks. Follow with deduplication, joins and aggregation after defining memory limits and spill behavior. Add file, API, database and warehouse connectors independently. Introduce incremental reads only once a committed load can safely advance the source watermark. Split the image by dependency set if drivers conflict or measured startup costs justify it.

## Implementation plan

| Step | Deliverable | Done when |
| --- | --- | --- |
| 1. Agree on contracts | Protocol v1, operation schemas, valid and invalid fixtures, and a release manifest format | Offline checks reject bad versions, ports and parameters without importing Airflow or connector code. |
| 2. Build the image | Runner, `importlib` dispatcher, fixture connectors, shared store and three ingestion handlers | The [dynamic loading tests](#dynamic-module-loading) pass. Three independent container invocations load 100 valid customers. A null customer ID blocks publication to the destination. |
| 3. Add the operator | Install `dagfoundry-plugins[docker]` in the plugins project's test environment and exercise a hand-written DAG against the pinned image. Match the [compiler's Airflow target](../../dagfoundry/pyproject.toml). | On Linux with Airflow 3.4.1 and Python 3.13, DAG import performs no external I/O. The two edges, named outputs, malformed results, nonzero exits and cancellation are tested. |
| 4. Test both deployments | Local and remote integration jobs using the same DAG and locked image | Both pass the recovery test below. Logs and XCom contain no test credentials or data rows. |
| 5. Prove extensibility | Add `transform.project@1` and a second fixture connector | A four-task DAG loads only selected columns. Swapping connectors changes deployment bindings alone. |
| 6. Integrate the compiler | Catalog validation, lock manifest, adapter, change reports and export | The [customer and order instances](../../dagfoundry/examples/ingestion.yaml) build equivalent hand-written and generated graphs. A digest change identifies affected tasks. Export declares the required operator package. |

**Recovery test.** Stop a worker after the destination commits 100 customers but before Airflow receives the receipt. Retry on another worker against the same store. Expect one committed batch, exactly 100 customers and the original receipt. Repeat with two overlapping attempts and verify that only one commit wins.

**Release gate.** The plugins project pins the Docker provider against its Airflow constraints during step 3. Check that the image's reported capabilities match the packaged catalog and lock before deployment. Retain the previous verified bundle and image digest for rollback. Reverting a release leaves committed data in place.

**Decisions for the first production pilot.** Select a source and target, the required write semantics, storage and credential backends, and representative volume, memory and duration targets. The fixture pilot can proceed independently.
