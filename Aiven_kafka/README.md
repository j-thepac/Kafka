# Kafka and PySpark Aiven Example

This project demonstrates producing JSON messages to an **Aiven for Apache Kafka**
topic with Python and consuming them with a PySpark Structured Streaming job.

## Project contents

- `Aiven_kafka/python_producer.py` — sends a sample message to `veg_prices`.
- `Aiven_kafka/pyspark_consumer_final.py` — reads `veg_prices` with PySpark and
	prints parsed records.
- `Aiven_kafka/sh_producer.sh` — optional Kafka command-line producer.
- `Aiven_kafka/ca.pem` — Aiven CA certificate used for TLS verification.
- `requirements.txt` — Python dependencies.

## Prerequisites

Install the following before starting:

- Linux, Bash, and Git
- Python 3.10 or 3.11 (use the version supported by the installed PySpark
	release)
- Java JDK 17 (recommended for Spark 4.x); verify `java -version`
- Apache Spark 4.2.x with Scala 2.13 support, or use the `pyspark` package
- Internet access on the first Spark run so Spark can download the Kafka
	connector
- An Aiven Kafka service, a topic named `veg_prices`, and its connection details
- Apache Kafka command-line tools 4.3.1 only if `sh_producer.sh` is used

Set `JAVA_HOME` if Java is not detected:

```bash
export JAVA_HOME="$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")"
```

## Create the Aiven Kafka service and topic

1. Create an account at [Aiven](https://console.aiven.io/) or sign in to an existing account.
2. In the Aiven Console, create a new **Apache Kafka** service. Select the
	cloud provider, region, and service plan for your development environment.
3. Open the Kafka service and create a service user. Record the username,
	password, and service URI or bootstrap server for the environment variables.
4. Download the service CA certificate and save it as `Aiven_kafka/ca.pem`.
5. Open the service's **Topics** view and create `veg_prices` with
	**2 partitions**. Keep Aiven's default replication settings unless your
	service plan requires a different value.

Confirm the topic name and partition count before running the example. Both the
Python producer and PySpark consumer use `veg_prices`.

## Environment values

Set these in the shell running the producer or consumer. Do not commit passwords or `.env` files.

| Variable | Value |
|---|---|
| `AIVEN_KAFKA_BOOTSTRAP` | Aiven Kafka service bootstrap server, including its port |
| `AIVEN_KAFKA_USN` | Aiven Kafka username/service user |
| `AIVEN_KAFKA_PASS` | Aiven Kafka password |

Example (replace every value with the credentials from Aiven):

```bash
export AIVEN_KAFKA_BOOTSTRAP="your-service.aivencloud.com:your-port"
export AIVEN_KAFKA_USN="your-kafka-username"
export AIVEN_KAFKA_PASS="your-kafka-password"
```

The connection uses `SASL_SSL` with the `PLAIN` mechanism. Keep `ca.pem` at
`Aiven_kafka/ca.pem`. The Python producer and PySpark consumer resolve this
file from the project.

## Project setup

From the repository root:

```bash
cd /home/deepak/Programming/Kafka
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

Check the installation:

```bash
python --version
java -version
python -c "import pyspark, kafka; print('Dependencies are installed')"
```

## Run the example

Start the streaming consumer in one terminal:

```bash
cd /home/deepak/Programming/Kafka
source .venv/bin/activate
python Aiven_kafka/pyspark_consumer_final.py
```

Send a sample record from a second terminal:

```bash
cd /home/deepak/Programming/Kafka
source .venv/bin/activate
export AIVEN_KAFKA_BOOTSTRAP="your-service.aivencloud.com:your-port"
export AIVEN_KAFKA_USN="your-kafka-username"
export AIVEN_KAFKA_PASS="your-kafka-password"
python Aiven_kafka/python_producer.py
```

The producer sends this JSON value:

```json
{"name": "tomato", "price": 10}
```

The consumer reads from `veg_prices`, starts at the earliest available offset,
parses the JSON, and prints the result to the console. Stop it with `Ctrl+C`.

## Optional command-line producer

`sh_producer.sh` expects Kafka CLI binaries in a sibling directory named
`kafka_2.13-4.3.1`:

```bash
cd /home/deepak/Programming/Kafka/Aiven_kafka
chmod +x sh_producer.sh
./sh_producer.sh
```

Enter records in the format expected by the script, for example:

```text
partition2:{"name":"Beans","price":10}
```

## Kafka and Spark version compatibility

The PySpark consumer currently requests:

```text
org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0
```

The optional shell script references Kafka CLI `4.3.1`. Kafka client and broker
versions generally support compatibility across nearby releases, but the Spark
connector must match the Spark major/minor and Scala binary versions. A mismatch
can cause:

- `ClassNotFoundException` or `NoSuchMethodError` when Spark starts
- Ivy/Maven dependency resolution failures while downloading the connector
- `Failed to find data source: kafka`
- authentication, TLS, or protocol errors from incompatible client libraries
- serialization or offset errors
- the CLI script failing because its referenced Kafka distribution path does not exist

When changing Spark, update the connector too. For Spark 4.2 with Scala 2.13,
use `spark-sql-kafka-0-10_2.13:4.2.0`. Do not use a `_2.12` connector with a
Scala 2.13 Spark installation. If the Kafka CLI version changes, update the
path in `sh_producer.sh` and test against the Aiven service.

## Common issues

- **Missing environment variable:** `KeyError` means an Aiven variable is not
	exported in the current terminal.
- **TLS/certificate failure:** confirm `Aiven_kafka/ca.pem` exists and is the
	CA certificate downloaded for the Aiven service.
- **Authentication failure:** re-copy the Aiven username and password. Do not
	add quotes as part of the value.
- **Topic error:** create `veg_prices` in Aiven or change the topic in both
	producer and consumer.
- **Java/Spark startup failure:** verify `JAVA_HOME`, Java compatibility, and
	aligned Spark/PySpark versions.
- **No records displayed:** start the consumer first, confirm the producer
	completed, and check Aiven service logs and topic offsets.

## Security

Never commit `AIVEN_KAFKA_PASS`, `.env` files, or private credentials. The CA
certificate is not a password, but keep it with its service configuration.
