# Airflow + Databricks + dbt + S3 Data Engineering Pipeline

An end-to-end **Data Engineering Orchestration Demonstration** integrating Apache Airflow, Databricks, dbt, PostgreSQL, and Amazon S3.

This project demonstrates how different tools in a modern data engineering stack work together to ingest, process, transform, test, and orchestrate data workflows.

The primary objective is to understand the role of each component and how they can be integrated into a unified data engineering workflow.

> **Project type:** Learning and technical implementation project. This project focuses on demonstrating tool integration and pipeline orchestration rather than solving a specific business problem.

---

## 🎯 Project Objectives

- Understand workflow orchestration using Apache Airflow.
- Explore data processing using Databricks.
- Implement Bronze, Silver, and Gold layers using the Medallion Architecture.
- Perform SQL transformations using dbt.
- Explore incremental models and snapshots.
- Understand data quality testing.
- Integrate PostgreSQL as a source database.
- Explore Amazon S3 for cloud object storage.
- Run the local development environment using Python virtual environments and Docker.

---

## 🏗️ Architecture

```mermaid
flowchart TD
    A[PostgreSQL Source Database] --> B[Data Ingestion]
    B --> C[Databricks]
    C --> D[Bronze Layer]
    D --> E[Silver Layer]
    E --> F[Gold Layer]
    F --> G[dbt Models and Tests]
    H[Apache Airflow] --> I[Workflow Orchestration]
    I --> B
    I --> C
    I --> G
    J[Amazon S3] -. Cloud Storage Integration .-> C
```

*The diagram illustrates the components explored in the project. Actual data movement depends on the configured execution path; S3 should not be interpreted as a mandatory intermediate step if the current implementation does not use it.*

---

## 🧰 Technology Stack

| Technology | Purpose |
|---|---|
| Python | Pipeline and orchestration logic |
| Apache Airflow | Workflow orchestration |
| Databricks | Data processing and lakehouse platform |
| dbt Core | SQL transformations and data testing |
| PostgreSQL | Source database |
| Amazon S3 | Cloud object storage integration |
| Delta Lake | Reliable table storage |
| Docker | Containerized Airflow environment |
| Git & GitHub | Version control |

---

## 🔄 Pipeline Workflow

### 1. Source Data – PostgreSQL

PostgreSQL acts as the source database. Data is ingested from the source for downstream processing.

### 2. Bronze Layer

The Bronze layer stores the initial ingested data in Delta tables.

### 3. Silver Layer

The Silver layer contains cleaned and transformed data. It prepares datasets for further processing.

### 4. Gold Layer

The Gold layer contains refined datasets designed for downstream analytical use.

### 5. dbt Transformations

dbt manages SQL-based transformations and demonstrates:

- Modular SQL models.
- Model dependencies.
- Incremental models.
- Data quality tests.
- Snapshots for historical tracking and SCD Type 2 concepts.

### 6. Airflow Orchestration

Apache Airflow demonstrates how pipeline tasks can be organized into DAGs.

It helps manage:

- Task dependencies.
- Workflow scheduling.
- Task execution.
- Retries and failure handling.
- Execution monitoring through the Airflow UI.

### 7. Amazon S3 Integration

The project also explores Amazon S3 as cloud object storage and its integration with Databricks.

---

## 🧩 Key Concepts Demonstrated

| Concept | Description |
|---|---|
| DAGs | Defining workflows and task dependencies |
| Medallion Architecture | Bronze, Silver, and Gold layers |
| Delta Lake | Reliable data storage |
| dbt Models | Modular SQL transformations |
| Incremental Models | Processing new or changed records |
| dbt Snapshots | Tracking historical changes |
| SCD Type 2 | Maintaining historical versions of records |
| Data Tests | Checking data quality |
| Docker | Containerized development |
| Virtual Environment | Isolated Python dependencies |
| Cloud Storage | Amazon S3 integration |

---

## 📂 Project Structure

```text
airflow-databricks-dbt-s3/
│
├── airflow/
│   ├── dags/
│   ├── logs/
│   ├── plugins/
│   └── config/
│
├── walmart_project/
│   ├── models/
│   │   ├── bronze/
│   │   ├── silver/
│   │   └── gold/
│   ├── snapshots/
│   ├── tests/
│   ├── macros/
│   ├── dbt_project.yml
│   └── profiles.yml
│
├── docker-compose.yaml
├── Dockerfile
├── requirements.txt
└── README.md
```

*Adjust the structure to match the actual repository contents.*

---

# 🚀 Local Setup and Installation

## 1. Prerequisites

Install the following:

- Python 3.10+
- pip
- Git
- Docker
- Docker Compose
- PostgreSQL (if running the source database locally)
- Databricks workspace and required credentials
- AWS account (if using the S3 integration)

Check installations:

```bash
python3 --version
pip --version
git --version
docker --version
docker compose version
```

## 2. Clone the Repository

```bash
git clone https://github.com/JasiJasil00/airflow-databricks-dbt-s3.git

cd airflow-databricks-dbt-s3
```

## 3. Create a Python Virtual Environment

A virtual environment isolates project dependencies from the system Python installation.

Create it:

```bash
python3 -m venv venv
```

Activate it on Linux / Ubuntu:

```bash
source venv/bin/activate
```

After activation, your terminal should display something similar to:

```text
(venv) user@ubuntu:~/airflow-databricks-dbt-s3$
```

Upgrade pip:

```bash
pip install --upgrade pip
```

Install dependencies:

```bash
pip install -r requirements.txt
```

Verify installed packages:

```bash
pip list
```

### Deactivate the virtual environment

When finished:

```bash
deactivate
```

### Activate it again later

Whenever you reopen the project:

```bash
cd airflow-databricks-dbt-s3

source venv/bin/activate
```

> **Note:** The Python virtual environment is for local Python development and dependency isolation. It is separate from the Python environment running inside the Airflow Docker containers.

---

## 4. Configure Environment Variables

Configure the credentials required for the integrations.

Create a `.env` file in the appropriate project directory or configure variables through your shell or Docker Compose.

Example:

```env
DATABRICKS_HOST=https://your-workspace.cloud.databricks.com
DATABRICKS_TOKEN=your_databricks_token

AWS_ACCESS_KEY_ID=your_aws_access_key
AWS_SECRET_ACCESS_KEY=your_aws_secret_key
```

Configure PostgreSQL connection details and Airflow settings according to your environment.

**Security recommendations:**

- Never commit API keys, tokens, passwords, or AWS credentials.
- Add `.env` and `venv/` to `.gitignore`.
- Use environment variables or a secrets manager for sensitive configuration.
- Prefer IAM roles or other temporary credentials over long-lived AWS access keys where possible.

---

# 🌀 Running Apache Airflow Locally

The project uses Docker Compose to run the Airflow environment.

### 1. Navigate to the project directory

```bash
cd airflow-databricks-dbt-s3
```

### 2. Build and start containers

```bash
docker compose up -d --build
```

### 3. Check running containers

```bash
docker compose ps
```

### 4. View logs

```bash
docker compose logs -f
```

To view logs for a particular service:

```bash
docker compose logs -f airflow-apiserver
```

*Replace the service name with the one defined in your Docker Compose file.*

### 5. Access the Airflow UI

Open the local Airflow web interface using the address and port configured in your Docker Compose file.

Use the configured Airflow login credentials.

From the interface, you can:

- View available DAGs.
- Enable or disable DAGs.
- Trigger DAG runs.
- Monitor task execution.
- Inspect task logs.

### 6. Stop Airflow

```bash
docker compose down
```

To stop containers and remove their volumes as well:

```bash
docker compose down -v
```

**Warning:** The `-v` option removes associated Docker volumes and can delete persisted Airflow metadata or other stored data.

---

# 🛠️ Running dbt Locally

The dbt project uses the Databricks adapter to connect to the Databricks SQL environment.

### 1. Activate the virtual environment

```bash
source venv/bin/activate
```

### 2. Navigate to the dbt project

```bash
cd walmart_project
```

### 3. Configure the Databricks token

Set the environment variable:

```bash
export DATABRICKS_TOKEN="your_databricks_token"
```

Make sure the Databricks connection details in `profiles.yml` match your workspace and SQL warehouse.

### 4. Check the connection

```bash
dbt debug
```

### 5. Install dbt dependencies

If the project defines dbt packages:

```bash
dbt deps
```

### 6. Run dbt models

```bash
dbt run
```

### 7. Run data quality tests

```bash
dbt test
```

### 8. Execute snapshots

```bash
dbt snapshot
```

### 9. Generate documentation

```bash
dbt docs generate
```

To serve the generated documentation:

```bash
dbt docs serve
```

---

## 🐳 Docker Commands Reference

| Command | Purpose |
|---|---|
| `docker compose up -d` | Start containers in background |
| `docker compose up -d --build` | Build and start containers |
| `docker compose ps` | List running services |
| `docker compose logs -f` | Follow container logs |
| `docker compose restart` | Restart services |
| `docker compose down` | Stop and remove containers |
| `docker compose down -v` | Stop containers and remove volumes |

---

## 📚 What I Learned

Through this implementation, I explored:

- How Apache Airflow orchestrates data workflows.
- How DAGs define dependencies between tasks.
- How Databricks supports lakehouse processing.
- How the Medallion Architecture organizes data.
- How Delta Lake stores processed datasets.
- How dbt manages SQL transformations and model dependencies.
- How incremental models work.
- How snapshots implement historical tracking and SCD Type 2 concepts.
- How to run Airflow using Docker Compose.
- How Python virtual environments isolate dependencies.
- How cloud object storage integrates with a data platform.

---

## 🔮 Future Improvements

- Implement CI/CD using GitHub Actions.
- Add more comprehensive data quality checks.
- Introduce monitoring and alerting.
- Improve failure handling and retry strategies.
- Provision infrastructure using Terraform.
- Implement production-style secrets management.
- Add automated pipeline execution and validation.

---

## 👨‍💻 Author

**Muhammed Jasil**

- GitHub: [@JasiJasil00](https://github.com/JasiJasil00)
- Project: [Airflow–Databricks–dbt–S3](https://github.com/JasiJasil00/airflow-databricks-dbt-s3)

---

*An educational project demonstrating the integration of modern data engineering tools, workflow orchestration, lakehouse architecture, and SQL-based transformations.*
