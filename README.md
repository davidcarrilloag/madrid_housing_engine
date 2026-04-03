# Madrid Housing Decision Engine

A data engineering pipeline and exploratory data analysis project to help residents, investors, and real estate professionals make **data-driven decisions** about buying or renting property across Madrid's neighborhoods.

## Architecture Overview

```
Raw Files (CSV/JSON)
       │
       ▼
  Apache NiFi
  (Ingestion & Routing)
       │
       ▼
  MinIO (S3-compatible)
  Bucket: raw-madrid
  ├── sell/   ← property sale prices (CSV)
  └── rent/   ← rental prices (JSON)
       │
       ▼
  Apache Spark
  (EDA & Decision Engine)
```

## Components

### 1. NiFi Ingestion Pipeline (`Madrid_Ingestion_NiFi_Artifact.json`)

An Apache NiFi 2.0 process group (`Madrid_Ingestion_MinIO`) that automates the ingestion of raw housing data files into MinIO object storage.

**Pipeline flow:**

| Processor | Description |
|-----------|-------------|
| `GetFile` | Polls `/home/osbdet/hadoop_ingest` for incoming CSV/JSON files |
| `UpdateAttribute` | Routes files by setting the S3 key — `.csv` files go to `sell/`, all others to `rent/` |
| `PutS3Object` | Uploads files to the `raw-madrid` bucket in MinIO |

**Key configuration:**
- MinIO endpoint: `http://localhost:9000`
- Target bucket: `raw-madrid`
- AWS credentials managed via `AWSCredentialsProviderControllerService`

**To import the pipeline**, upload `Madrid_Ingestion_NiFi_Artifact.json` to NiFi via *Process Group → Upload Template* (NiFi 1.x) or *Import Process Group* (NiFi 2.x). Configure the `AWSCredentialsProviderControllerService` with your MinIO access key and secret before enabling the flow.

---

### 2. Spark Decision Engine (`Madrid_Decision_Engine(Group2).ipynb`)

A PySpark Jupyter notebook performing a full **Exploratory Data Analysis** of Madrid's housing market. It connects directly to MinIO using the S3A connector and processes both datasets in a distributed manner.

**Analysis steps:**

1. **Data Loading** — reads sell (CSV) and rent (JSON) datasets from `s3a://raw-madrid/`
2. **Data Normalization** — standardizes neighborhood names (handles accents, special characters, word-order differences) to enable a reliable join between the two datasets
3. **EDA & Visualizations** — price comparisons, neighborhood-level insights, buy-vs-rent signal generation

**MinIO / S3A Spark configuration:**

```python
spark_session.sparkContext._jsc.hadoopConfiguration().set("fs.s3a.access.key", "<ACCESS_KEY>")
spark_session.sparkContext._jsc.hadoopConfiguration().set("fs.s3a.secret.key", "<SECRET_KEY>")
spark_session.sparkContext._jsc.hadoopConfiguration().set("fs.s3a.endpoint", "http://localhost:9000")
spark_session.sparkContext._jsc.hadoopConfiguration().set("fs.s3a.path.style.access", "true")
spark_session.sparkContext._jsc.hadoopConfiguration().set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
```

> **Note:** Replace credentials in the notebook with environment variables or a secrets manager before running in any shared environment.

---

## Prerequisites

| Tool | Version |
|------|---------|
| Apache NiFi | 2.0.0+ |
| Apache Spark | 3.x |
| MinIO | Latest |
| Python | 3.8+ |
| PySpark | Matching Spark version |

**Python dependencies:**

```
pyspark
pandas
matplotlib
seaborn
```

---

## Getting Started

### 1. Start MinIO

```bash
minio server /data --console-address ":9001"
```

Create the target bucket:

```bash
mc alias set local http://localhost:9000 <ACCESS_KEY> <SECRET_KEY>
mc mb local/raw-madrid
```

### 2. Deploy the NiFi Flow

1. Open the NiFi UI
2. Import `Madrid_Ingestion_NiFi_Artifact.json` as a new Process Group
3. Enable and configure the `AWSCredentialsProviderControllerService` with your MinIO credentials
4. Start the process group

### 3. Ingest Data

Drop your raw housing files into the NiFi input directory:

```
/home/osbdet/hadoop_ingest/
├── sell_prices.csv   → routed to raw-madrid/sell/
└── rent_prices.json  → routed to raw-madrid/rent/
```

### 4. Run the Analysis

Launch Jupyter and open the notebook:

```bash
jupyter notebook "Madrid_Decision_Engine(Group2).ipynb"
```

Update the MinIO credentials in the configuration cell, then run all cells.

---

## Project Structure

```
housing/
├── Madrid_Ingestion_NiFi_Artifact.json   # NiFi process group export
├── Madrid_Decision_Engine(Group2).ipynb  # Spark EDA notebook
└── README.md
```

---

## License

Academic project — MBDS (Master in Big Data Solutions).
