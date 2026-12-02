# cp_sandbox_airflow

A working example of Apache Airflow and Confluent Platform together: an Airflow DAG that
picks up files as they arrive and streams their contents into Apache Kafka topics.

This repository is part of the Confluent organization on GitHub.
It is public and open to contributions from the community.

Please see the LICENSE file for contribution terms.
Please see the CHANGELOG.md for details of recent updates.

## Who this is for

Teams that already run Airflow, are adopting Confluent Platform, and want to see a concrete
pattern for feeding Kafka from the batch and file-based jobs they already orchestrate.
You do not need Kafka experience. Short explanations of the Kafka ideas used here are included.

## The pattern

```
 files land in a folder
         |
         v
 Airflow DAG (every minute)
   1. list_new_files   find files not yet processed, oldest first
   2. produce_source   one task per folder: read each file in order, convert each line
                       to JSON, produce to Kafka
   3. ledger           record each file as processed (Airflow Variable)
         |
         v
 Confluent Platform: Kafka topics  ->  consumers, ksqlDB, Kafka Connect sinks, Control Center
```

Airflow stays in charge of scheduling, retries, dependencies and visibility. Confluent
Platform becomes the durable, replayable stream that downstream systems read from.
Once the data is in a topic, any number of consumers can use it independently.

## Kafka concepts used here

- **Topic**: a named, append-only log of records. This example writes to two topics.
- **Record**: a key and a value. Here the value is a JSON object for one input line.
- **Key**: records with the same key always go to the same partition, so they stay in order.
  The key here is built from columns `c1` and `c2`.
- **Partition**: a topic is split into partitions for parallelism. Replication copies each
  partition to several brokers for durability.
- **Acknowledgement**: the broker confirms a write. The DAG waits for all acknowledgements
  before it marks a file as processed.

## What is in the repository

| File | Purpose |
|---|---|
| `dags/file_to_kafka.py` | The DAG |
| `dags/incrementals.py` | Parsing helpers, no Airflow imports, easy to unit test |
| `Dockerfile` | Airflow 3.0.0 image plus `apache-airflow-providers-apache-kafka` |
| `docker-compose.yaml` | Single-container Airflow for a quick demo, UI on port 8080, mounts `./dags` and `./input` |
| `docker-compose.override.example.yml` | Optional template for mapping broker host names (copy to `docker-compose.override.yml`) |
| `.env.example` | Template for the gitignored `.env` |
| `connect/Dockerfile` | Kafka Connect worker image with the JDBC connector (optional SQL Server sink) |
| `connect/jdbc-sink-*.json` | One JDBC sink connector config per topic |
| `connect/sink.properties.example` | Template for the gitignored `connect/sink.properties` (bootstrap server, SQL Server password) |
| `sql/create_tables.sql` | Target database and tables for the sink |

## Prerequisites

- A Confluent Platform cluster reachable from where Airflow runs. You need its bootstrap
  server address, and credentials if the listeners are secured.
- Docker, for the demo setup below. If you already run Airflow, see
  [Using your existing Airflow](#using-your-existing-airflow).
- Permission to create two topics, or topics your admin has created for you.

## Quick start (demo Airflow in Docker)

1. **Create the topics** (the DAG does not create them). Example, run from any host with
   the Kafka CLI tools, or from a container:

   ```bash
   kafka-topics --bootstrap-server <broker:9092> --create \
     --topic cankey-incrementals --partitions 3 --replication-factor 3
   kafka-topics --bootstrap-server <broker:9092> --create \
     --topic key-incrementals --partitions 3 --replication-factor 3
   ```

   Use a replication factor your cluster supports.

2. **Configure the connection.** Copy `.env.example` to `.env` (it is gitignored) and set
   the bootstrap server. The connection is one line, so keep it on one line:

   ```
   AIRFLOW_CONN_KAFKA_DEFAULT='{"conn_type":"kafka","extra":{"bootstrap.servers":"<broker:9092>"}}'
   CANKEY_TOPIC=cankey-incrementals
   KEY_TOPIC=key-incrementals
   ```

3. **Add input files.** Put gzipped, tab-delimited `.dat.gz` files in `input/CANKEY Incrementals`
   and `input/KEY Incrmentals`. The input folder is not committed.

4. **Start Airflow and enable the DAG:**

   ```bash
   docker compose up -d --build
   docker compose exec airflow airflow dags unpause file_to_kafka
   ```

   The UI is at http://localhost:8080. The standalone admin password is printed by
   `docker compose logs airflow`.

## Using your existing Airflow

You do not need the demo container. Add the pattern to the Airflow you already run:

1. Install the provider in your Airflow image or environment:
   `pip install apache-airflow-providers-apache-kafka` (it brings `confluent-kafka`).
2. Create an Airflow connection of type `kafka`, with your cluster settings in `extra`.
   You can use the `AIRFLOW_CONN_KAFKA_DEFAULT` environment variable as above, or the UI,
   or a secrets backend.
3. Copy `dags/file_to_kafka.py` and `dags/incrementals.py` into your DAGs folder and make
   the input folders visible to the workers (a volume mount or shared storage).
4. Set the topic and column settings below.

The DAG targets Airflow 3.x (it imports `get_current_context` from `airflow.sdk`).

### Connecting to a secured cluster

The `extra` field takes any librdkafka client setting. Examples:

```json
{"bootstrap.servers": "broker1:9093",
 "security.protocol": "SASL_SSL",
 "sasl.mechanism": "PLAIN",
 "sasl.username": "<user>",
 "sasl.password": "<password>",
 "ssl.ca.location": "/path/to/ca.pem"}
```

Other mechanisms such as SCRAM, Kerberos (GSSAPI), OAUTHBEARER and mutual TLS use the
same approach with the matching librdkafka settings. Keep secrets in a secrets backend
or a gitignored `.env`, never in the repository.

If your brokers use host names that only resolve on your own machine, containers will not
see them. Copy `docker-compose.override.example.yml` to `docker-compose.override.yml`
(gitignored) and map each advertised broker name to its IP under `extra_hosts`.

## Configuration

| Variable | Default | Meaning |
|---|---|---|
| `AIRFLOW_CONN_KAFKA_DEFAULT` | none | Kafka connection (JSON, one line) |
| `CANKEY_TOPIC` | `cankey-incrementals` | Topic for the first folder |
| `KEY_TOPIC` | `key-incrementals` | Topic for the second folder |
| `INCREMENTAL_COLUMNS` | `c1,c2,c3,c4,c5,c6` | Names for the six tab-separated columns |
| `INCREMENTAL_KEY_COLUMNS` | `c1,c2` | Columns joined with `\|` to form the record key |
| `INPUT_ROOT` | `/opt/airflow/input` | Parent folder of the two input folders |
| `KAFKA_CONN_ID` | `kafka_default` | Airflow connection id to use |

The folder-to-topic mapping lives in `SOURCES` in `dags/file_to_kafka.py`. Add an entry to
watch another folder.

## How the DAG behaves

- Runs every minute with one active run at a time.
- `list_new_files` returns, per folder, the files that are not in the ledger, sorted
  oldest first by the timestamp in the file name. Input folders can be read-only; files
  are never moved or modified.
- `produce_source` runs once per folder using dynamic task mapping. The two folders run in
  parallel; the files inside a folder are produced strictly one after another. It retries
  twice, 30 seconds apart.
- Each file is recorded as the Airflow Variable `f2k_processed:<filename>` as soon as all
  of its records are acknowledged.
- Lines with the wrong number of fields are logged and skipped.
- For a manual run, trigger with the run config `{"max_files": 1}` to cap how many
  files it picks up per folder.

## File ordering

Incremental files must be applied oldest to newest, even when several arrive within the
same minute. Each file can carry a newer value for a key that an earlier file already
sent, so if a newer file reached Kafka first, consumers would end up with stale data.

The DAG solves this in two steps. First it sorts the waiting files by the timestamp in
their names. Then it sends them through a single task per folder, one file at a time:
a file is read, produced, acknowledged by the brokers and written to the ledger before
the next file is opened.

```
 input/CANKEY Incrementals              (three files arrive in the same minute)
   CAinvinc102826095018.dat.gz
   Cainvinc102826095008.dat.gz
   CAinvinc102826095028.dat.gz
         |
         v
 list_new_files      sort by the MMDDYYHHMMSS in the name, oldest first
         |
         v
   [ ...095008 ] -> [ ...095018 ] -> [ ...095028 ]
         |
         v
 produce_source      one task for the folder, one file at a time

   ...095008   produce -> wait for acks -> ledger
                                              |
   ...095018   produce -> wait for acks -> ledger      starts only when the
                                              |        file before it is done
   ...095028   produce -> wait for acks -> ledger
         |
         v
 topic cankey-incrementals (3 partitions)

   partition 0   | A from 095008 | A from 095018 | D from 095028 |
   partition 1   | B from 095008 | B from 095028 |
   partition 2   | C from 095018 | C from 095028 |
                   oldest ------------------------> newest
```

`A`, `B`, `C` and `D` stand for record keys. A key always lands in the same partition,
and files are written one after another, so every key's updates sit in file order. A
consumer reading any partition from left to right applies them oldest to newest.

If a file fails, the files behind it wait:

```
   ...095008   done
   ...095018   FAILED   <- the retry, or the next run, resumes here
   ...095028   waiting     never sent ahead of 095018
```

The rules behind this:

- **Order comes from the file name.** Names end in `MMDDYYHHMMSS`, for example
  `CAinvinc102826095008.dat.gz` is 28 October 2026 at 09:50:08. The DAG parses that
  timestamp rather than sorting names as text, because `MMDDYY` does not sort correctly
  across a year end and the prefix case can vary (`Cainvinc`, `CAinvinc`). A file without
  a timestamp in its name is logged and skipped.
- **One file at a time per folder.** The next file starts only after every record of the
  previous one is acknowledged by the brokers and the file is in the ledger.
- **A failure stops the line.** If a file fails, the newer files behind it wait. The retry,
  or the next run, starts again at the failed file. With `max_active_runs=1`, two runs
  never produce at the same time.
- **Partitions do not break the order.** Records with the same key always go to the same
  partition, so with 3 partitions every key still sees its updates in file order. Kafka
  does not order records across different keys or partitions; consumers should rely on
  per-key order only. Do not change the partition count of a topic that already holds
  data, because keys would then map to different partitions.
- **Turn on idempotence.** Add `"enable.idempotence": true` to the connection `extra`.
  Without it, a network retry inside the producer can reorder records within a file.

A file that arrives late with an older timestamp than files already processed is still
produced, after them. If the source system can do that, consumers should compare a
timestamp or version in the data before applying an update.

Record shape (values stay strings, so leading zeros are preserved). The row is in
`payload`; `schema` describes its fields in Kafka Connect's JSON format, so sink connectors
know the column types without a Schema Registry:

```json
{"schema":{"type":"struct","name":"incrementals.Record","optional":false,
           "fields":[{"field":"c1","type":"string","optional":false}, "...",
                     {"field":"line_no","type":"int32","optional":false}]},
 "payload":{"c1":"002","c2":"HO1304110","c3":"0264","c4":"22","c5":"13","c6":"27.30",
            "source":"cankey","source_file":"CAinvinc102826095008.dat.gz","line_no":3}}
```

The record key is a plain string, the key columns joined with `|` (`002|HO1304110`).

## Viewing the records

- **Control Center**: open Topics, pick a topic, then the Messages tab.
- **Console consumer**:

  ```bash
  kafka-console-consumer --bootstrap-server <broker:9092> \
    --topic cankey-incrementals --from-beginning --max-messages 5 \
    --formatter-property print.key=true
  ```

- **Record counts**: `kafka-get-offsets --bootstrap-server <broker:9092> --topic <topic>`
  prints `topic:partition:offset`; the offsets add up to the record count.

With the included sample set, the topics hold 26 and 919 records, matching the line
counts of the input files.

## Things to know before production

- **Delivery is at-least-once.** If a run fails after some records were sent, the retry
  sends the file again, so consumers should tolerate duplicates. Clearing a ledger
  Variable also re-sends that file. For stronger guarantees, consider the producer's
  idempotent mode or a transactional producer, and idempotent consumers.
- **The ledger is an Airflow Variable.** That is simple for a demo. At scale, use a table
  or object-store marker.
- **Schemas.** This example sends JSON with the schema embedded in every record, which is
  simple but repeats the schema each time. With Schema Registry you can store the schema
  once and enforce compatibility rules (Avro, Protobuf or JSON Schema).
- **Topic settings.** Choose partitions, replication factor, `min.insync.replicas` and
  retention for your workload rather than copying the demo values.
- **Testing.** On Airflow 3.0.0, `airflow dags test` fails on the mapped task with
  `unexpected expand_input`. Use real runs instead.

## SQL Server sink

An optional second half of the pipeline: a Kafka Connect JDBC sink connector per topic
writes the records into SQL Server tables. It runs as two extra containers, a Connect
worker and a SQL Server Developer edition instance, started only with the `sink` profile.

```
 input/*.dat.gz
       |
       v
 Airflow DAG file_to_kafka            each line -> key "c1|c2", value {"schema":..,"payload":..}
       |
       v
 Confluent Platform (Kafka)
   topic key-incrementals             topic cankey-incrementals
       |                                    |
       v                                    v
 Kafka Connect worker  (container "connect", REST API on localhost:8083)
   connector                          connector
   jdbc-sink-key-incrementals         jdbc-sink-cankey-incrementals
       |                                    |
       |  1. read the record: key as a string, value as JSON with its schema
       |  2. upsert one row, primary key record_key = the Kafka key
       |                                    |
       |-- record cannot be read, or        |-- same
       |   SQL Server rejects it            |
       |        |                           |        |
       |        v                           |        v
       |   topic dlq-key-incrementals       |   topic dlq-cankey-incrementals
       |   (error reason in the headers; the connector keeps running)
       v                                    v
 SQL Server  (container "sqlserver", database incrementals)
   table dbo.key_incrementals         table dbo.cankey_incrementals
```

What upsert does with repeated keys. Three records arrive for two keys, and the table ends
up with one row per key holding the latest values:

```
 topic (oldest -> newest)                        table after the sink has caught up

   key 002|HO1304110   c6 = 27.30                  record_key      c6
   key 002|HY1100277C  c6 = 169.33      ----->     002|HO1304110   31.75
   key 002|HO1304110   c6 = 31.75                  002|HY1100277C  169.33
```

Replaying the topic, restarting the connector or re-sending a file runs the same upserts
again and leaves the same rows, never extra ones.

How the connectors are set up (`connect/jdbc-sink-*.json`):

- **Upsert on the record key.** `insert.mode=upsert` with `pk.mode=record_key` writes the
  Kafka key into the primary-key column `record_key`. A replayed or repeated record updates
  its row instead of adding one, which is what makes at-least-once delivery safe here.
- **Explicit tables.** `auto.create` and `auto.evolve` are off; the tables come from
  `sql/create_tables.sql`. If you rename columns with `INCREMENTAL_COLUMNS`, rename them
  there too.
- **Deletes are off.** The DAG never produces tombstones (records with a null value), so
  `delete.enabled=false`. If your topics carry tombstones, set it to `true`; it already
  has the `pk.mode=record_key` it requires.
- **Bad records go to a dead letter queue.** With `errors.tolerance=all`, a record that
  cannot be read (for example JSON without the `schema` part) is written to
  `dlq-key-incrementals` or `dlq-cankey-incrementals` with the error in its headers, and
  the connector keeps running. The same happens to a record SQL Server rejects, such as a
  value longer than its column; the other records in that batch are still written.
- **No password in the config.** `connection.password` is `${env:MSSQL_SA_PASSWORD}`,
  resolved inside the worker from `connect/sink.properties` (gitignored). The demo logs in
  as `sa`; use a dedicated least-privilege login anywhere else.

### Deploy

1. Copy `connect/sink.properties.example` to `connect/sink.properties` and set the
   bootstrap server and a SQL Server password. If you use `docker-compose.override.yml`
   for broker host names, add the same `extra_hosts` under a `connect` service.

2. Start the two containers. Starting SQL Server this way accepts the
   [SQL Server licence terms](https://go.microsoft.com/fwlink/?LinkId=746388)
   (`ACCEPT_EULA=Y` in `docker-compose.yaml`).

   ```bash
   docker compose --profile sink up -d --build
   ```

3. Create the database and tables:

   ```bash
   docker compose exec sqlserver bash -c \
     '/opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -P "$MSSQL_SA_PASSWORD" -i /sql/create_tables.sql'
   ```

4. Create the connectors (repeat the command to apply a changed config):

   ```bash
   for c in key-incrementals cankey-incrementals; do
     curl -s -X PUT -H "Content-Type: application/json" \
       --data @connect/jdbc-sink-$c.json \
       http://localhost:8083/connectors/jdbc-sink-$c/config
   done
   ```

   The worker creates its own topics (`airflow-demo-connect-configs`, `-offsets`,
   `-status`) and the two dead letter topics on first use.

### Check status

```bash
curl -s http://localhost:8083/connector-plugins            # JdbcSinkConnector is listed
curl -s http://localhost:8083/connectors/jdbc-sink-key-incrementals/status
curl -s http://localhost:8083/connectors/jdbc-sink-cankey-incrementals/status
curl -s -X POST "http://localhost:8083/connectors/jdbc-sink-key-incrementals/restart?includeTasks=true"
```

Rows in SQL Server:

```bash
docker compose exec sqlserver bash -c \
  '/opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -P "$MSSQL_SA_PASSWORD" -d incrementals -Q "SELECT * FROM dbo.key_incrementals"'
```

Dead letter queue, with the error reason in the headers:

```bash
kafka-console-consumer --bootstrap-server <broker:9092> --topic dlq-key-incrementals \
  --from-beginning --property print.headers=true
```

### Tear down

```bash
curl -s -X DELETE http://localhost:8083/connectors/jdbc-sink-key-incrementals
curl -s -X DELETE http://localhost:8083/connectors/jdbc-sink-cankey-incrementals
docker compose --profile sink down        # add -v to also delete the SQL Server data
```

The worker's three topics and the two dead letter topics stay on the cluster; delete them
with `kafka-topics --delete` if you no longer need them.

## When to use something other than Airflow

Airflow is poll and batch oriented, which fits scheduled file drops, dependencies between
jobs and retries you can see. For continuous, low-latency file ingestion, or when you want
no custom code, Kafka Connect connectors (such as SpoolDir or FilePulse) are a better fit.
Many teams use both: Airflow to orchestrate and Connect to stream.

## Stopping

```bash
docker compose down        # keep the Airflow metadata
docker compose down -v     # also delete it, which clears the ledger
```
