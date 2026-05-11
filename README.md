# User Entity Resolution - AutoEncoder

Spark-based customer entity resolution pipeline for deduplicating brand-level client records, writing post-entity-resolution Delta tables, and regenerating processed client master data.

The application is designed for Azure Data Lake Storage, Azure Storage Queues, Delta Lake, PySpark, and Databricks-style execution. The current entity-resolution path combines preprocessing, text autoencoder embeddings, MinHash candidate blocking, semantic matching, union-find style grouping, and final record merging.

## What This Repository Contains

```text
.
|-- Dockerfile
|-- requirements.txt
|-- src/main/app
|   |-- main.py                         # queue-driven application entrypoint
|   |-- configuration/                  # YAML profile loading and Spark setup
|   |-- dao/                            # Azure Data Lake, Azure Queue, MySQL access
|   |-- model/                          # column names and merge/schema models
|   |-- service/                        # ER, merge, client master, and model generation services
|   `-- utils/                          # logging, UDFs, schema validation, queue helpers
`-- src/main/resources
    |-- application.yml                 # active profile selector
    |-- application-*.yml               # environment profiles
    `-- assets/                         # Spark/GraphFrames/Kafka/Azure jars and Splink model JSON
```

## Main Runtime Flow

1. `src/main/app/main.py` loads configuration from `src/main/resources/application.yml` and the active `application-<profile>.yml`.
2. Environment variables or Databricks widgets provide runtime values:
   - `APP_ENV`: profile name, for example `dev`, `qa`, `prod`
   - `AGENCY_NAME`: tenant or agency folder under the configured data lake root
   - `APP_NAME`: currently expected as `entity resolution`
   - `BRAND_QUEUE`: Azure queue suffix used for brand jobs
   - `CPU_NUMBER`: queue partition suffix
3. The app opens the Azure Storage Queue named:

   ```text
   <AGENCY_NAME>-<BRAND_QUEUE>-<CPU_NUMBER>
   ```

4. Each queue message is treated as a brand name.
5. For each brand, the app reads pre-ER Delta data from:

   ```text
   <mainPath>/<agency>/<brand>/<pre_er_path>/<data_path>
   ```

6. `EntityResolutionProcess` deduplicates and merges records into the configured post-ER output path.
7. `ClientMasterGeneration` reads post-ER records, identifies primary emails, normalizes final fields, validates schema, and writes the processed client master output.
8. The queue message is deleted after successful processing.

## Entity Resolution Pipeline

The current path is implemented under `src/main/app/service/entity_resolution_process.py` and `src/main/app/service/new_er/`.

High-level stages:

- Drop duplicate input rows and normalize blank/default values to null.
- Split rows with null `EMAIL`, `FIRST_NAME`, and `LAST_NAME` away from rows that can be matched.
- Preprocess usable rows:
  - clean names
  - lowercase and normalize emails
  - normalize phone values
  - build a combined text field from name, email, address, city, and phone data
- Train a TensorFlow/Keras text autoencoder over hashed text features.
- Generate embeddings from the autoencoder encoder layer.
- Use MinHash LSH over normalized names to produce candidate duplicate pairs.
- Compare candidate-pair embeddings with cosine similarity.
- Group matched rows with union-find logic.
- Choose a representative row, aggregate emails, user IDs, and data sources.
- Union unmatched/null rows back into the result.
- Merge and write the final Delta table.

There is also an older Splink + GraphFrames deduplication service in `src/main/app/service/dedup_new_brand_service.py` and model-generation code in `src/main/app/service/ModelGenaration/`. Those modules are still present, but the main runtime path currently imports and uses the `new_er` pipeline.

## Output Data

The application writes these primary outputs, based on each environment profile:

- Post-entity-resolution client data:

  ```text
  storage.src.deltaPath.output_path + storage.src.deltaPath.data_path
  ```

- Entity-resolution metadata:

  ```text
  storage.src.deltaPath.entity_resolution_path + storage.src.deltaPath.metadata_path
  ```

- ID pool data:

  ```text
  storage.src.deltaPath.id_pool + storage.src.deltaPath.data_path
  ```

- Final processed client master data:

  ```text
  storage.output.save_path + storage.src.deltaPath.data_path
  ```

## Configuration

Configuration is loaded in this order:

1. `src/main/resources/application.yml` selects a default profile with `profiles.active`.
2. `APP_ENV`, when set, overrides the default profile.
3. `src/main/resources/application-<profile>.yml` provides Azure, Delta, queue, MySQL, and Logstash configuration.
4. Environment variables or Databricks widgets add job-specific runtime values.

Required runtime values:

```bash
export APP_ENV=dev
export AGENCY_NAME=<agency-name>
export APP_NAME="entity resolution"
export BRAND_QUEUE=<queue-name>
export CPU_NUMBER=<queue-partition>
```

Security note: the current environment YAML files contain real-looking storage keys, database credentials, and service endpoints. Before pushing this repository to a public GitHub repository, rotate those credentials and remove secrets from Git history. Prefer environment variables, Databricks secrets, Azure Key Vault, or untracked local config files for secret values.

## Dependencies

Python dependencies are listed in `requirements.txt`. Major runtime dependencies include:

- Python 3.8+
- PySpark
- Delta Lake
- TensorFlow/Keras
- scikit-learn
- datasketch
- Azure Storage Queue, Blob, and Data Lake SDKs
- MySQL connector
- Logstash logging client
- Splink and GraphFrames for legacy/model-generation paths

Spark-side jar assets are stored under `src/main/resources/assets/` and copied into the Docker image.

## Local Setup

Create and activate a virtual environment:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
pip install -r requirements.txt
```

Run from the repository root:

```bash
export APP_ENV=dev
export AGENCY_NAME=<agency-name>
export APP_NAME="entity resolution"
export BRAND_QUEUE=<queue-name>
export CPU_NUMBER=<queue-partition>

python -m src.main.app.main
```

Local execution requires access to the configured Azure Data Lake paths, Azure Storage Queue, MySQL instance, and Logstash endpoint. Without those services and valid credentials, startup or processing will fail.

## Databricks Usage

`src/main/app/main.py` is formatted as a Databricks notebook-style script and starts with:

```python
# MAGIC %pip install -r ../../../requirements.txt
```

When running in Databricks, provide these widgets or environment variables:

- `AGENCY_NAME`
- `APP_ENV`
- `APP_NAME`
- `BRAND_QUEUE`
- `CPU_NUMBER`

The configuration loader checks environment variables first, then attempts to read Databricks widgets.

## Docker Usage

Build:

```bash
docker build -t user-entity-resolution-autoencoder .
```

Run:

```bash
docker run --rm \
  -e APP_ENV=dev \
  -e AGENCY_NAME=<agency-name> \
  -e APP_NAME="entity resolution" \
  -e BRAND_QUEUE=<queue-name> \
  -e CPU_NUMBER=<queue-partition> \
  user-entity-resolution-autoencoder
```

The Dockerfile uses a Spark base image, copies the application source and bundled jars, installs Python dependencies, and runs `python3 main.py`.

## Important Modules

- `configuration/configuration.py`: loads profile YAML and runtime job values.
- `configuration/spark_configuration.py`: creates the Spark session, enables Delta extensions, configures Azure access, and registers Java similarity UDFs.
- `dao/datalake_dao.py`: builds ADLS paths, reads/writes Delta tables, and creates Azure Queue clients.
- `dao/mysql_init_dao.py`: reads active brand configuration from MySQL.
- `dao/client_schema_dao.py`: loads brand schema metadata from each brand database.
- `service/entity_resolution_process.py`: orchestrates the active ER pipeline.
- `service/new_er/deepencoder.py`: vectorizes combined text and trains the autoencoder.
- `service/new_er/minmash_blocking.py`: generates candidate pairs with MinHash LSH.
- `service/new_er/deepsementicmatch.py`: applies cosine-similarity and strict matching checks.
- `service/new_er/deduplication.py`: groups matched rows and creates the deduplicated Spark DataFrame.
- `service/merge_records_service.py`: writes post-ER records and maintains the ID pool.
- `service/client_master_genaretion_service.py`: produces final processed client master output.
- `utils/utilities.py`: shared Spark UDFs, queue helpers, checkpoint cleanup, and JSON helpers.

## Data Expectations

The active ER path expects input columns including:

- `EMAIL`
- `FIRST_NAME`
- `LAST_NAME`
- `PHONE`
- `USER_ID`
- `CITY`
- `ORIGINAL_STREET_ADDRESS`
- `UPDATED_TIMESTAMP`

Merge and client-master generation use additional fields such as:

- `DATA_SOURCE`
- `USER_IDS`
- `EMAILS`
- `BRAND`
- `POSTCODE`
- `EMAIL_VALIDITY`
- `PRIMARY_EMAIL`
- `PRIMARY_EMAIL_VALIDITY`

Brand-specific output schema is loaded from each brand's `_customer_schema` MySQL table.

## Repository Hygiene

The root `.gitignore` excludes Python caches, virtual environments, IDE metadata, local environment files, logs, Spark/Delta runtime artifacts, generated data, model checkpoints, and OS files.

For public GitHub publishing, also verify:

- No credentials remain in committed YAML files.
- No local virtualenv or `.idea` files are staged.
- No generated Delta tables, checkpoints, or model artifacts are staged.
- Large jar assets are intentional and required by the runtime image.

## Current Limitations

- There is no automated test suite in this repository.
- The pipeline depends on external Azure, MySQL, and Logstash infrastructure.
- Some legacy modules remain in the repository and are not part of the active `new_er` runtime path.
- Several class and file names preserve existing spelling, for example `genaretion`, `minmash`, and `deepsementicmatch`, to avoid breaking imports.
