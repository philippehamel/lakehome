# lakehome

A self-contained local **lakehouse sandbox**. Everything
runs in Docker, everything is open source.

## Stack

| Component | Role | Version |
| --- | --- | --- |
| [SeaweedFS](https://github.com/seaweedfs/seaweedfs) | S3-compatible object storage | 4.29 |
| [Apache Spark](https://spark.apache.org/) | Batch compute (standalone cluster) | 3.5.8 |
| [Apache Iceberg](https://iceberg.apache.org/) | Table format + REST catalog | 1.10.1 |
| [JupyterLab](https://jupyterlab.readthedocs.io/) | Interactive notebooks on the cluster | 4.x |

Spark and the Iceberg client jars are baked into a custom image at build time (no
runtime `--packages` resolution), with the version matrix pinned in a single `.env`
file. The REST catalog is persistent (JdbcCatalog on SQLite on a named volume), so
table registrations survive a restart.

## Architecture

```
                  +-------------------+
   notebooks ---> |   spark-master    | ---> spark-worker
   (JupyterLab)   +-------------------+
        |                  |
        |                  v
        |          +-------------------+
        +--------> |   rest-catalog    |  (Iceberg REST, persistent SQLite)
                   +-------------------+
                            |
                            v
                   +-------------------+
                   |    seaweed-s3     |  (S3 gateway)
                   +-------------------+
                   master / volume / filer
```

Iceberg reaches storage through `S3FileIO` (AWS SDK v2) with path-style addressing.
Source files are read locally with `file://`. The raw `s3a://` path is intentionally
not used.

## Quick start

```bash
# build the custom Spark + Jupyter images
docker compose build

# start the full stack (storage, Spark cluster, catalog, notebook)
docker compose up -d

# verify the Spark cluster is genuinely distributed
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 /opt/spark/scripts/smoke_test.py
```

Run the Iceberg roundtrip (creates `lakehome.demo.events` and writes data plus
metadata into SeaweedFS through the REST catalog):

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 /opt/spark/scripts/spark-config.py
```

JupyterLab is then at http://localhost:8889/lab (token `sandbox`). A notebook session
attaches to the standalone cluster and the Iceberg catalog automatically.

| Service | Host URL |
| --- | --- |
| Spark master UI | http://localhost:8090 |
| Iceberg REST catalog | http://localhost:8181 |
| JupyterLab | http://localhost:8889 (token `sandbox`) |
| SeaweedFS filer | http://localhost:8888 |

S3 access (no host AWS CLI needed) runs through a profile-gated one-shot service:

```bash
docker compose run --rm awscli s3 ls s3://lakehome/ --recursive
```

## Conventions

- Credentials (local only): access key `admin`, secret `admin12345`, region `us-east-1`.
- Iceberg catalog `lakehome`, demo namespace `demo`, tables read as `lakehome.demo.events`.
- Inside the Docker network, address services by name; from the host, use `localhost`
  plus the mapped port.
