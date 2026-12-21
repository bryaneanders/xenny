# Ways to run xenny

Xenny is a framework (`framework/`, `charts/pipeline/`) plus one folder per pipeline under
`pipelines/`. This page covers the ways to run it and how to add a pipeline. For what the stages
do, see "Framework and pipelines" in the [README](../README.md).

| Way to run | Status |
|---|---|
| [Every stage, streaming, on a cluster](#every-stage-on-a-cluster) | Works; this is how trips runs |
| [Only some stages](#only-some-stages) | Works |
| [Several pipelines in one cluster](#adding-a-pipeline) | Built; green is added beside trips but not deployed yet |
| [A batch with its own Kafka](#a-batch-with-its-own-kafka) | Works |
| [A stage from your own image, in any language](#bringing-your-own-image) | Chart setting and contract written; not run yet |
| [One stage as a one-off](#one-stage-as-a-one-off) | In the image; the batch is built from it |
| ECS task, external ClickHouse | [Planned](#planned) |

## Every stage on a cluster

Create a cluster and run `bootstrap/install.sh` as in "Dev cluster (MacBook)" in the README.
ArgoCD installs the platform (Kafka, the registry, Connect, the lake, ClickHouse, monitoring) and
then one app per folder in `pipelines/`, named `pipeline-<folder>`. Every stage runs continuously:

```
landing/<name>/ -> ingest -> raw.<name> -> bronze.<name>
                                |
                             cleaner -> clean.<name> -> silver.<name>
                                |            |
                                |            +----> ClickHouse -> Grafana
                                +-----> dlq.<name>
```

Upload files as in "Ingesting a file" in the README, then run `tools/reconcile.sh`.

## Only some stages

Each pipeline chooses its stages in `pipelines/<name>/values.yaml`. Anything left out keeps the
default from `charts/pipeline/values.yaml`, which is every stage on.

```yaml
pipeline:
  stages:
    ingest: true
    bronze: true
    clean: false
    silver: false
    gold: false
```

| You want | Switch on | What must fill the input |
|---|---|---|
| A raw archive only | `ingest`, `bronze` | Files in `landing/<name>/` |
| Cleaned data in the lake, no warehouse | `ingest`, `clean`, `silver` | Files in `landing/<name>/` |
| Silver and gold from data cleaned elsewhere | `silver`, `gold` | Something else writing to `clean.<name>` |
| Bronze from a topic you already produce to | `bronze` | Something else writing to `raw.<name>` |

- A stage only creates what it needs: with `clean`, `silver` and `gold` all off, the `clean.<name>`
  and `dlq.<name>` topics aren't created at all.
- Anything writing to a topic from outside must use the registered schema for that topic
  (`pipelines/<name>/schemas/`) and string keys. The cleaner drops records whose key it has seen
  in the last day, so keys must be unique per record.
- Switching a stage off and pushing removes its deployment or connector. The data it already wrote
  (Iceberg tables, ClickHouse tables) stays. Topics that are no longer needed are deleted with
  their contents, so switch `clean` off only when you no longer need `clean.<name>`.

Check what a change will deploy before pushing it:

```sh
helm dependency build pipelines/trips
helm template pipeline-trips pipelines/trips | kubectl apply --dry-run=server -f -
```

## Adding a pipeline

Pipelines run side by side: each has its own topics, deployments, connectors, tables and ArgoCD
app, and shares the platform. A pipeline is a folder; copy `pipelines/trips` as a starting point.
`pipelines/green` was made this way.

**1. The folder.** The folder name and the chart name must match; that name is used everywhere.

| File | What to put in it |
|---|---|
| `Chart.yaml` | `name: <name>`; keep the `pipeline` dependency as it is |
| `templates/pipeline.yaml` | Copy unchanged: it pulls in everything from `charts/pipeline` |
| `.helmignore` | Copy unchanged |
| `values.yaml` | The stages, the image, and any setting that differs from the defaults |
| `schemas/raw.<name>-value.avsc`, `schemas/clean.<name>-value.avsc` | The raw and clean records, plus one file per extra topic. The file name is the registry subject |
| `clickhouse.sql`, `dashboard.json` | Only if `gold` is on. The SQL must be safe to rerun (`IF NOT EXISTS`) |
| `app/` | The plug-in, below |

**2. The plug-in** (`app/`). Implement `xenny.Pipeline`, as
[TripsPipeline.java](../pipelines/trips/app/src/main/java/xenny/trips/TripsPipeline.java) does:

- `name()` returns the folder name.
- `open()` returns a reader that turns one landing file into raw records, in file order.
- `check()` turns each raw record into a clean one, or rejects it with a rule name.
- `prepare()` is optional, for loading reference data before cleaning starts.

Name the class in `app/src/main/resources/META-INF/services/xenny.Pipeline`, and copy trips'
`pom.xml` and `Dockerfile` with the names changed.

Pipelines share no topics, so reference data gets a topic of its own (green's zone lookup is
`ref.zones.green`, listed under `topics.extra`), and the ClickHouse consumer groups in
`clickhouse.sql` need names of their own too.

**3. The build.** Add the module to the root `pom.xml`, and a row for the image to the `rows` list
in `.github/workflows/images.yml`, following the `xenny-trips` row.

**4. Deploy in two pushes**, because the image doesn't exist until CI has built it:

1. Push with `ingest` and `clean` off and a placeholder tag,
   `image: ghcr.io/<owner>/xenny-<name>:sha-0000000`. CI builds the image and commits the real tag;
   ArgoCD creates the topics, registers the schemas and starts the sinks.
2. Pull, switch `ingest` and `clean` on, and push.

If you push with them on straight away, the pods can't pull their image and the app's first sync
waits for them indefinitely; end it with "Terminate" in the ArgoCD UI once CI has committed the tag.

**5. Use it.** Upload files to `landing/<name>/`. Defaults worth knowing:

- Ingest reads `landing/<name>/` and records finished files in the topic `ingest.ledger.<name>`.
- The alert `<Name>RejectRateHigh` fires when the cleaner rejects more than 5% of records.
- `tools/reconcile.sh <name>` checks a pipeline whose ClickHouse database is named after it and
  has the tables `trips`, `rejects` and `zone_hourly`, as trips and green do. `sql/` and the
  walkthrough are written for trips.

Deleting a pipeline's folder removes its ArgoCD app but leaves its topics, deployments and
connectors running, so that data is never deleted by accident. Remove those by hand.

## Bringing your own image

A stage doesn't have to be the Java framework. The chart starts a container with one argument and
some environment variables, and any image that keeps to this section can take a stage's place,
whatever it is written in. Nothing has been run this way yet: trips and green both use the framework.

Name the image for one stage, or set `image` to use it for both:

```yaml
pipeline:
  image: ghcr.io/<owner>/xenny-<name>:sha-…   # the framework still ingests
  clean:
    image: ghcr.io/<owner>/<name>-clean:1.0   # this image cleans
```

The image replaces the framework for that stage, so it has to do what the framework did: the
ledger, the dedupe and the exactly-once writes below are not provided for it.

**Records.** Every topic carries string keys and Avro values. A value is the byte `0`, the schema's
ID as four big-endian bytes, then the Avro binary; the sinks and ClickHouse both read that. The
schemas are the files in `schemas/`, registered under the file's name (`raw.<name>-value`), and
the ID is the one the registry's Confluent-style API returns
(`/apis/ccompat/v7/subjects/raw.<name>-value/versions/latest`; `REGISTRY_URL` is the same
registry's `/apis/registry/v3`). Look IDs up rather than registering: the registry rejects a
schema that isn't BACKWARD-compatible with the file.

**`ingest`** runs for ever, turning files in the landing prefix into records.

| Given | Meaning |
|---|---|
| `KAFKA_BOOTSTRAP_SERVERS`, `REGISTRY_URL` | Kafka and the registry's v3 API |
| `S3_ENDPOINT`, `S3_BUCKET`, `S3_PREFIX`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | Where the files are: `s3://$S3_BUCKET/$S3_PREFIX` |
| `TOPIC`, `LEDGER_TOPIC` | `raw.<name>` and the topic that records finished files |
| `WORK_DIR` | An empty folder to download into (`ingest.workSize`, 1 Gi by default) |

- Produce one record per row to `$TOPIC`, keyed `<object key>:<row number>`, rows counted from 1.
  The cleaner dedupes on that key, so it must be the same every time the file is read.
- When every row is acknowledged, write the file to `$LEDGER_TOPIC`: key = the object key, value =
  a `LedgerEntry` ([schemas/ingest.ledger-value.avsc](../schemas/ingest.ledger-value.avsc), subject
  `ingest.ledger-value`). Then move the file to `processed/<object key>` in the same bucket.
- Read the ledger at startup. A file already in it with the same SHA-256 moves to `processed/`
  without being produced again; one that can't be read, or that reuses a name with different
  content, goes to `failed/<object key>`.
- The chart never runs two copies at once, so ingest needs no locking.

**`clean`** runs for ever, reading `raw.<name>`. It is given `KAFKA_BOOTSTRAP_SERVERS`,
`REGISTRY_URL`, `STATE_DIR` (an empty folder, `clean.stateSize`) and whatever is under `clean.env`.
The pipeline's name isn't passed: build it in, or add it to `clean.env`.

- Write each record once, to `clean.<name>` (the clean schema) or to `dlq.<name>` (the raw record
  unchanged, with a `rule` header naming the rule it failed). Keep the key.
- Drop a record whose key it has seen in the last day; ingest repeats rows after a crash.
- Write in Kafka transactions if a restart must not duplicate records. The sinks read committed
  records only.
- Serve Prometheus metrics at `:8080/metrics` with the counters `<name>_cleaned_total` and
  `<name>_rejected_total`. The reject-rate alert is built on them.

**Batches** (`tools/batch.sh`) run the same images as steps, one after the other, against a Kafka
and registry that start empty. Leave these out and the pipeline still runs, just not as a batch.

| Step | Image | What it must do |
|---|---|---|
| `ingest --once [PATH]` | ingest's | Ingest what is waiting (or just `PATH`, a file or folder in the bucket) and exit 0 |
| `clean --once` | clean's | Clean everything in `raw.<name>`, commit, and exit 0 |
| `finish` | ingest's | Create the connectors in `$CONNECTORS` (name to settings, as JSON) at `$CONNECT_URL`, wait for them to commit every record to their tables, then move the ledger's files to `processed/` |

In a batch `REGISTRY_AUTO_REGISTER=true` means the image registers its own schemas, and
`KEEP_FILES=true` means ingest leaves files where they are for `finish` to move. Any step that
exits non-zero fails the run. [SinkRunner.java](../framework/src/main/java/xenny/sink/SinkRunner.java)
is the reference for `finish`, which is the hardest of the three to redo.

**Building it.** CI here only builds Maven modules, so build and push the image yourself, or add a
job for it to `.github/workflows/images.yml`. Every container also gets `JAVA_TOOL_OPTIONS`, which
anything but a JVM can ignore.

## A batch with its own Kafka

A batch pushes a set of files through the pipeline and exits. It needs the lake (the object store
and the catalog) but not the cluster's Kafka, registry or Connect: it starts its own for the run,
and they go when it ends.

```sh
tools/batch.sh trips                                        # everything in landing/trips/
tools/batch.sh trips batch/yellow_tripdata_2026-07.parquet  # one file
tools/batch.sh trips backfill/2025/                         # the files directly in a folder
```

The script creates a Job named `<name>-batch-<date>-<time>` in `pipelines`, waits for it, and
prints how each step ended. The Job is one pod, and Kubernetes starts its containers in this order,
each once the one before is ready or done:

| Container | Does |
|---|---|
| `kafka`, `registry` | An empty one-node Kafka and an in-memory schema registry, which run until the pod ends |
| `topics` | Creates the pipeline's topics |
| `ingest` | `ingest --once [path]`: the files -> `raw.<name>`. The files stay where they are |
| `clean` | `clean --once`: `raw.<name>` -> `clean.<name>`, and logs how many rows it cleaned and rejected |
| `connect` | Kafka Connect, which runs until the pod ends |
| `finish` | Starts the bronze and silver sinks, waits until their tables have every row, then moves the files to `processed/` |

How a batch differs from the stages running all the time:

- **Stages.** It runs `ingest`, plus `bronze`, `clean` and `silver` if they are on in the pipeline's
  values.yaml. `bronze` or `silver` must be on. `gold` is not run: ClickHouse reads from the
  cluster's Kafka.
- **Rejected rows are counted, not kept.** `dlq.<name>` goes with the batch's Kafka; the count is
  in the `clean` log, and the rows themselves are in bronze if it is on.
- **Nothing is remembered between runs.** There is no ledger, so a batch ingests whatever it is
  pointed at; moving files to `processed/` is what keeps them out of the next run. Duplicate keys
  are only dropped within one run.
- **Schemas** need no registering: the stages register their own in the batch's registry.
- **Room.** The pod asks for about 5.5 Gi of memory. A month of trips (3.5 million rows) takes
  about two minutes. A run is stopped after 2 hours (`pipeline.batch.deadlineSeconds`), and
  finished Jobs are deleted after a day.
- **Checking.** `tools/reconcile.sh` only knows files ingested the usual way, and fails on a
  batch's rows. Check a batch by hand: the file's row count should equal its `source_file` rows in
  bronze, and its rows in silver plus the rejected count in the `clean` log.
- **Images.** The Connect image, which is also the batch's Kafka, is the one named in
  `platform/connect/connect.yaml`.

A failed batch is never retried by itself, because what to do depends on the step that failed:

| Failed in | State | Do |
|---|---|---|
| `topics`, `ingest`, `clean` | Nothing in the lake, files untouched | Fix the cause and run it again |
| `finish` | The tables may hold some of the batch's rows; the files are probably not moved | Look for the batch's files in `source_file` in bronze and silver before running it again, since a rerun adds every row again |

To make a pipeline batch-only, set `pipeline.mode: batch` in its values.yaml: ArgoCD then deploys
nothing for it, and it runs only when `tools/batch.sh` is called. Doing that to a pipeline that is
already running removes its topics, deployments and connectors.

A pipeline whose stages run all the time can be given a batch too (a backfill, say). Put the files
outside `landing/<name>/`, as in the second and third examples above: the running ingest takes
anything it finds there first. The batch's rows go to the same tables, and it does not see the
ingest ledger, so don't point it at files the running ingest has already taken.

Options after the path go to Helm, for example a batch without silver:

```sh
tools/batch.sh trips backfill/2025/ --set pipeline.stages.clean=false --set pipeline.stages.silver=false
```

## One stage as a one-off

The image's argument picks the stage, and `--once` makes it work through what is waiting and exit
instead of running forever:

| Arguments | Does | Exits |
|---|---|---|
| `ingest` | Polls the landing prefix | Never |
| `ingest --once` | Ingests the files in the landing prefix now | 0 when done, non-zero on an error |
| `ingest --once <path>` | Ingests one file, or the files directly inside one folder | The same, and non-zero if nothing is at the path |
| `clean` | Cleans `raw.<name>` as records arrive | Only on an unrecoverable error |
| `clean --once` | Cleans everything now in `raw.<name>` | 0 once it has caught up |
| `finish` | Ends a batch: runs the sinks in the batch's Connect, then moves the ingested files | 0 once the tables have every row |

The path is relative to the bucket and can be anywhere in it, not only under the landing prefix:
`trips/yellow_tripdata_2026-07.parquet` for a file, `backfill/2025/` for a folder (subfolders are
not followed). Files are handled exactly as in a normal run: each is recorded in the ledger and
moved to `processed/<path>`, so a file already ingested under the same path is skipped. With
`KEEP_FILES=true` they are left in place, for `finish` to move.

It takes the same environment variables as the deployments (see `charts/pipeline/templates/`).
The batch above is the only thing in the chart that runs stages this way.
Don't run `clean --once` beside a pipeline's running cleaner: both would join the same consumer
group and share the work.

## Planned

Not built yet:

- **ECS task.** The batch's containers as one task, started in the same order.
- **External ClickHouse.** Gold writing to a ClickHouse outside the cluster. The gold tables
  currently pull from the cluster's Kafka, which an outside server can't reach.
