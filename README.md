# xenny

[![CI](https://github.com/bryaneanders/xenny/actions/workflows/images.yml/badge.svg?branch=main)](https://github.com/bryaneanders/xenny/actions/workflows/images.yml)

Xenny is a modularized and extensible streaming data ingestion framework running on Kubernetes.

## Layout

```
bootstrap/        # cluster config, install script, root app-of-apps
bootstrap/apps/   # one ArgoCD Application per component, and an ApplicationSet for the pipelines
terraform/        # AWS network and EKS cluster for short cloud sessions
platform/         # shared infra config (Kafka, schema registry, Iceberg catalog, Kafka Connect, ClickHouse)
tools/            # port-forwards (ports.sh), the reconciliation check (reconcile.sh), batch runs (batch.sh)
schemas/          # the framework's own Avro schema (the ingest ledger) and the script that registers schemas
framework/        # the stages every pipeline shares, and the interface a pipeline plugs into
charts/pipeline/  # the Kubernetes resources every pipeline is built from
pipelines/trips/  # the trips pipeline: stage switches and settings, ClickHouse tables, dashboard
pipelines/trips/app/  # the trips plug-in (file reader, rules, zone join) and its image
pipelines/green/  # a second pipeline, for green taxi trips, laid out the same way
apps/connect/     # Kafka Connect image with the Iceberg sink and Apicurio converter
sql/              # DuckDB scripts for querying and exploring the lake
```

Data flow so far:

```
landing/trips/*.parquet -> ingest -> raw.trips (7 days) -> Iceberg sink -> bronze.trips
                                         |
                                      cleaner -> clean.trips -> Iceberg sink -> silver.trips
                                         |            |
                                         |            +----> ClickHouse trips -> gold tables -> Grafana
                                         |
                                         +-----> dlq.trips (rejects, with a "rule" header)
```

The cleaner drops duplicate rows, joins zone names from `ref.zones`, and rejects reversals
(negative amounts), impossible durations or distances, and unknown zones.
`sql/explore.sql` shows how those rules were chosen. The Grafana dashboard "Xenny pipelines" shows
consumer lag and rejects by rule; "NYC taxi trips" shows the gold tables.

ArgoCD syncs `main` from GitHub, so changes take effect once pushed.

## Framework and pipelines

`framework/` runs the two stages that need code and are the same for every dataset:

- **ingest** polls a landing prefix, sends each file's rows to `raw.<name>` once, and records the
  file in the ledger.
- **clean** drops duplicate keys, then sends each record to `clean.<name>`, or to `dlq.<name>` with
  a `rule` header.

A pipeline plugs in by implementing `xenny.Pipeline` (see
[TripsPipeline.java](pipelines/trips/app/src/main/java/xenny/trips/TripsPipeline.java)): its name, how
to read one of its files, and how to check and enrich a record. It is built into its own image
(`xenny-trips`), which runs either stage depending on its argument (`ingest` or `clean`), so
pipelines deploy independently of each other. A stage can also run from an image of your own, in
any language: see "Bringing your own image" in [docs/running.md](docs/running.md). Adding `--once`
makes a stage work through what is waiting and exit (ingest: the files in the landing prefix, or
one file or folder given after `--once`; clean: everything in `raw.<name>`).
`tools/batch.sh <pipeline> [path]` uses that to run a pipeline once as a Job with a Kafka of its
own, with no need for the cluster's.

Each folder in `pipelines/` is a small Helm chart built on `charts/pipeline`, and ArgoCD runs one
app per folder (`pipeline-<folder>`), side by side. The folder holds:

| File | Purpose |
|---|---|
| `Chart.yaml` | Its `name` is the pipeline's name, used for topics, tables and deployments |
| `values.yaml` | Which stages run, the image, and anything that differs from the defaults in `charts/pipeline/values.yaml` |
| `schemas/` | Its Avro schemas, one file per registry subject; a Job registers them on every sync |
| `clickhouse.sql`, `dashboard.json` | Gold: the ClickHouse tables and Grafana dashboard. Optional |
| `app/` | The plug-in's source and Dockerfile |

The stages are switched on and off under `pipeline.stages`:

| Stage | Does | Creates |
|---|---|---|
| `ingest` | landing files → `raw.<name>` | ingest deployment, ledger topic |
| `bronze` | `raw.<name>` → Iceberg `bronze.<name>` | sink connector |
| `clean` | `raw.<name>` → `clean.<name>`, `dlq.<name>` | cleaner deployment, its monitor and reject-rate alert |
| `silver` | `clean.<name>` → Iceberg `silver.<name>` | sink connector |
| `gold` | `clean.<name>` → ClickHouse and Grafana | DDL Job, dashboard |

A stage that is on still needs its input topic filled: with `ingest` off, something else must
write to `raw.<name>`. Switching a stage off removes its deployment or connector, and any topic
nothing else uses, but keeps the tables it already wrote.
[docs/running.md](docs/running.md) covers the ways to run xenny (every stage, some stages, several
pipelines, batches) and how to add a pipeline. To see what a pipeline deploys:

```sh
helm dependency build pipelines/trips && helm template pipeline-trips pipelines/trips
```

## Dev cluster (MacBook)

Requires Docker, k3d, kubectl, helm, Java 25 and Maven; [docs/dependencies.md](docs/dependencies.md)
lists everything xenny needs, with versions.

```sh
k3d cluster create --config bootstrap/k3d-dev.yaml
./bootstrap/install.sh
```

`install.sh` works against any cluster in the current kube context (e.g. k3s on the Ubuntu box).
It creates the secrets kept out of git, installs ArgoCD, and applies the root app. ArgoCD then
installs everything else; the cluster is ready when every app shows `Synced` and `Healthy`:

```sh
kubectl -n argocd get applications
```

To populate it, upload trip files as in [Ingesting a file](#ingesting-a-file) (a whole folder at once:
`aws --endpoint-url http://localhost:8333 s3 cp trip-data/ s3://landing/trips/ --recursive --exclude '*' --include '*.parquet'`),
then run `tools/reconcile.sh` once they're through.

To delete the cluster and all its data:

```sh
k3d cluster delete xenny
```

A new cluster gets a new ntfy topic for [alerts](#alerts). To keep the old one, save it before deleting and
recreate the secret before `install.sh`, which leaves existing secrets alone:

```sh
url=$(kubectl -n monitoring get secret alertmanager-ntfy -o jsonpath='{.data.url}' | base64 -d)
k3d cluster delete xenny
k3d cluster create --config bootstrap/k3d-dev.yaml
kubectl create namespace monitoring
kubectl -n monitoring create secret generic alertmanager-ntfy --from-literal=url="$url"
./bootstrap/install.sh
```

## Cloud cluster (EKS)

`terraform/` builds an EKS cluster for short sessions: create it, run the same stack on it, destroy
it. Terraform stops at the cluster boundary, and ArgoCD installs everything inside it from `main`,
exactly as on the dev cluster. Requires Terraform and AWS credentials. It costs roughly $0.45 an
hour while up.

| File | Creates |
|---|---|
| `versions.tf` | Nothing: Terraform and AWS provider version pins, region and default tags |
| `variables.tf` | Nothing: region (`us-west-2`), cluster name, Kubernetes version, node type and count (2 x `m7g.xlarge`) |
| `vpc.tf` | VPC, two public subnets, internet gateway and route table. No NAT gateway: nodes get public IPs for outbound pulls |
| `iam.tf` | Roles for the control plane, the nodes and the EBS CSI driver |
| `eks.tf` | The cluster, one node group in a single zone, and the add-ons: pod networking, kube-proxy, CoreDNS, Pod Identity, and the EBS CSI driver with a default gp3 storage class |
| `outputs.tf` | Nothing: prints the command that points `kubectl` at the cluster |

```sh
cd terraform
terraform init
terraform apply      # about 15 minutes
aws eks update-kubeconfig --region us-west-2 --name xenny --alias xenny-eks
cd .. && ./bootstrap/install.sh
```

`install.sh` and everything in `tools/` act on the current kube context, which is now `xenny-eks`.

To delete it, destroy the cluster and then the volumes its pods claimed. The CSI driver created
those, so Terraform doesn't know about them, but it tagged each one `cluster=xenny`:

```sh
terraform destroy
aws ec2 describe-volumes --region us-west-2 --filters Name=tag:cluster,Values=xenny \
  --query 'Volumes[].VolumeId' --output text | xargs -n1 aws ec2 delete-volume --region us-west-2 --volume-id
kubectl config delete-context xenny-eks
kubectl config use-context k3d-xenny
```

## Images

Images (one per pipeline, plus `apps/connect`) are built by CI (`.github/workflows/images.yml`) and pushed to GHCR
(`ghcr.io/bryaneanders/xenny-*`) on push to `main`. One job runs the Maven build and tests and is the
only one that downloads dependencies; each image changed since its last deploy is then packaged from
that job's cache, scanned, and pushed. CI then commits the new `sha-<commit>` tag to the manifests that
use it, and ArgoCD deploys it.
To build an image locally, run Maven first (the Dockerfiles copy in its output), e.g.
`mvn -B package -pl pipelines/trips/app -am -DskipTests`, then the `docker build` line at the top of the Dockerfile.
Pull before your next commit to pick up that change.

## Ingesting a file

Upload a TLC trip file to `landing/trips/` (e.g. `yellow_tripdata_2026-07.parquet` from the
[TLC trip record page](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)).
With the AWS CLI and the `s3` port-forward (see [Port-forwards](#port-forwards)):

```sh
export AWS_ACCESS_KEY_ID=$(kubectl -n pipelines get secret s3-credentials -o jsonpath='{.data.AWS_ACCESS_KEY_ID}' | base64 -d)
export AWS_SECRET_ACCESS_KEY=$(kubectl -n pipelines get secret s3-credentials -o jsonpath='{.data.AWS_SECRET_ACCESS_KEY}' | base64 -d)
aws --endpoint-url http://localhost:8333 s3 cp yellow_tripdata_2026-07.parquet s3://landing/trips/
```

The ingest service moves finished files to `processed/trips/` and unreadable ones to `failed/trips/`.

[docs/pipeline-walkthrough.md](docs/pipeline-walkthrough.md) follows one file through every stage,
with the commands to check the row counts at each one.

### Replaying files

`raw.trips` keeps 7 days; the files in `processed/trips/` and `bronze.trips` are the permanent copies.
To push an older file through the pipeline again (e.g. after a cleaner rule change), remove it
from the ingest ledger, restart ingest (it reads the ledger at startup), and move the file back:

```sh
FILE=trips/yellow_tripdata_2026-07.parquet
# A null value (a tombstone) deletes the file's ledger entry.
printf '%s\tNULL\n' "$FILE" | kubectl -n kafka exec -i xenny-dual-0 -c kafka -- bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic ingest.ledger \
  --reader-property parse.key=true --reader-property null.marker=NULL
kubectl -n pipelines rollout restart deploy/trips-ingest
aws --endpoint-url http://localhost:8333 s3 mv "s3://landing/processed/$FILE" "s3://landing/$FILE"
```

The Iceberg sinks append, so a replayed file is added to `bronze.trips` and `silver.trips` a second
time. Replay as part of a rebuild: clear the downstream tables first.

## Querying the lake

Tables are registered in the Lakekeeper catalog (warehouse `xenny`). Query them with DuckDB,
using the S3 keys from above and the `s3` and `lakekeeper` port-forwards.
New rows show up within about a minute, when the sink commits.

```sh
duckdb -c "
CREATE SECRET (TYPE s3, KEY_ID '$AWS_ACCESS_KEY_ID', SECRET '$AWS_SECRET_ACCESS_KEY',
               ENDPOINT 'localhost:8333', URL_STYLE 'path', USE_SSL false);
ATTACH 'xenny' AS lake (TYPE iceberg, URI 'http://localhost:8181/catalog',
                        AUTHORIZATION_TYPE 'none', ACCESS_DELEGATION_MODE 'none');
SELECT count(*) FROM lake.bronze.trips;"
```

`ACCESS_DELEGATION_MODE 'none'` makes DuckDB use its own S3 keys; the catalog doesn't hand out credentials.

## ClickHouse (gold)

`pipelines/trips/clickhouse.sql` holds the trips DDL; a Job applies it after every sync.
`trips.trips_queue` reads `clean.trips` (consumer group `clickhouse-trips`), a materialized view moves
each batch into `trips.trips`, and `trips.zone_hourly` (trips and money per pickup zone per hour)
is recomputed from `trips.trips FINAL` every minute, so redelivered records never count twice.

Query it at http://localhost:8123/play with the `clickhouse` port-forward, as user `grafana` (read-only):

```sql
SELECT pickup_zone, sum(trips) AS trips FROM trips.zone_hourly GROUP BY pickup_zone ORDER BY trips DESC LIMIT 10
```

### Rebuilding ClickHouse

Kafka, not ClickHouse, remembers how far `trips_queue` has read. The data volume is kept if the
ClickHouse resources are deleted, so the two stay in step. If the data is lost anyway (or you drop
the `trips` database to rebuild it), reset the read position before the tables come back.
A group can only be reset while it has no consumers, so detach the queue first:

```sh
# In ClickHouse, as ingest: DETACH TABLE trips.trips_queue   (skip if the database is gone)
kubectl -n kafka exec xenny-dual-0 -c kafka -- bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --reset-offsets --to-earliest --group clickhouse-trips --topic clean.trips --execute
# Then ATTACH TABLE trips.trips_queue, or resync pipeline-trips to rerun the DDL Job.
```

The reset prints each partition's new offset; if it prints only the header, the group still had a consumer.

## Checking the pipeline

`tools/reconcile.sh` checks that every ingested file's rows are accounted for at each layer:
rows in the file = unique rows in bronze = silver + DLQ = ClickHouse trips, and the gold total
matches silver. It prints a table per file and exits non-zero on a mismatch. Run it after any
change or failure drill. (Bronze stands in for `raw.trips`, which only keeps 7 days.) It checks
trips unless another pipeline is named: `tools/reconcile.sh green`.

## Alerts

Alerts labeled `notify=phone` (`platform/kafka/alerts.yaml`, the reject-rate rule in `charts/pipeline`) are
sent to a private [ntfy](https://ntfy.sh) topic. Install the ntfy app and subscribe to the topic
this prints:

```sh
kubectl -n monitoring get secret alertmanager-ntfy -o jsonpath='{.data.url}' | base64 -d | sed 's|.*/||; s|?.*||'
```

| Alert | Fires when |
|---|---|
| KafkaUnderReplicatedPartitions | a partition is missing an in-sync replica for 1 minute (a broker is down) |
| KafkaConsumerLagHigh | a consumer group is more than 10,000 records behind for 10 minutes |
| KafkaConnectTaskFailed | a connector task is FAILED for 1 minute |
| TripsRejectRateHigh | the cleaner rejects more than 5% of trips for 2 minutes (normally ~0.4%) |

## Port-forwards

`tools/ports.sh` forwards the cluster's UIs and APIs to localhost and prints each URL and login.
Run it with no arguments to see the list and choose, or pass `all` or service names:

```sh
tools/ports.sh               # list, then choose
tools/ports.sh grafana s3    # just these
```

| Name | Local URL | What |
|---|---|---|
| argocd | https://localhost:8443 | ArgoCD UI |
| grafana | http://localhost:3000 | Grafana dashboards |
| prometheus | http://localhost:9090 | Prometheus |
| registry | http://localhost:8081 | Schema registry API, e.g. `/apis/ccompat/v7/subjects` |
| connect | http://localhost:8083 | Kafka Connect API, e.g. `/connectors?expand=status` |
| lakekeeper | http://localhost:8181/ui | Iceberg catalog UI; REST catalog at `/catalog` |
| s3 | http://localhost:8333 | SeaweedFS S3 API |
| filer | http://localhost:8888/buckets/ | SeaweedFS file browser |
| clickhouse | http://localhost:8123/play | ClickHouse SQL page |

Ctrl-C closes them all. A forward reconnects by itself if its pod restarts.
