# Advanced PySpark Pipeline

[![CI](https://github.com/SujitaRijal/AdvancedPySparkPipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/SujitaRijal/AdvancedPySparkPipeline/actions/workflows/ci.yml)

An end-to-end data engineering pipeline built using **PySpark** and **Apache Airflow**.
This project demonstrates a modern data processing workflow following the **Medallion Architecture (Bronze, Silver, Gold)** with data transformations, data quality validation, orchestration, containerization, and also continuous integration.

The pipeline processed raw e-commerce data and transforms raw datasets into analytics-ready business metrics.

---

# Architecture

```

                Olist E-commerce Dataset
                          |
                          ↓
                      Bronze Layer
                  (Raw Data Ingestion)
                          |
                          ↓
                     Silver Layer
        (Cleaning + Transformation + Validation)
                          |
                          ↓
                      Gold Layer
                   (Business Metrics)

```

---

# Tech Stack

## Programming & Processing
- Python
- PySpark

## Data Engineering
- Apache Airflow
- ETL Pipeline Development
- Medallion Architecture
- Data Quality Validation

## Development & Testing
- Docker
- Pytest
- GitHub Actions
- Pandas

## Storage Format
- CSV
- Parquet

---

# Dataset

This project uses the **Olist Brazilian E-Commerce Dataset**

The dataset contains:
- Customers
- Orders
- Order Items
- Payments
- Products
- Sellers
- Product Category Translation
- Reviews

---

# Pipeline Workflow

## Bronze Layer

The Bronze Layer handles raw data ingestion. It is also known as digital archieve.

### Responsibilities

- Reads raw CSV datasets.
- Converts datasets into Parquet format.
- Maintains raw data structure for downstream processing.


## Silver Layer

The Silver Layer focuses on data cleaning, transformation and validation.

### Perfomed transformation:
- Schema enforcement
- Data type casting
- Null handling
- Duplicate detection
- Referential integrity checks
- Business rule validation

---

### Data Quality Validation

The pipeline includes automated data quality checks to ensure reliable datasets.

Implemented validations:

- Row count validation
- Null value checks
- Duplicate detection
- Referential integrity validation
- Range validation
- Business rule validation

Examples:

- Orders linked with valid customers
- Payments linked with valid orders
- Negative payment value detection
- Duplicate review validation\

---

# Gold Layer

The Gold Layer creates analytics-ready datasets for business analysis.

## Sales Metrics

Implemented:

- Previous day revenue
- Revenue growth
- Cumulative revenue
- 7-day moving average

---

## Customer Metrics

Implemented:

- Customer ranking
- Customer segmentation

Segments:

- VIP
- High Value
- Regular

---

## Products Metrics

Implemented:

- Product category performance
- Product ranking

---

## Seller Metrics

Implemented:

- Seller sales performance
- Seller ranking

---

# Apache Airflow Orchestration

The complete pipeline is orchestrated using Apache Airflow.

DAG:

```
ecommerce_pipeline
```

Pipeline execution:

```
Bronze Ingestion
        |
        ↓
Silver Transformations
        |
        ↓
Gold Metrics Generation
```

### Airflow DAG View

![Airflow DAG](images/FullDAGGraphView.png)


### Implemented Airflow features

- DAG based workflow orchestration
- Task dependency management
- PythonOperator execution
- Dockerized Airflow environment
- Failure email notifications

---

# Dockerized Environment

The project uses Docker to create a reproducible Airflow environment.

Docker is used for:

- Running Airflow services
- Managing dependencies
- Testing pipeline execution in a clean environment.

---

# Testing

Testing is implemented using **Pytest**.

Implemented:

- Spark-based testing
- Unit tests for transformation logic
- Test coverage reporting

---

# Continuous Integration (CI)

GitHub Actions is used to automatically validate changes.

## Code Quality Checks

The CI pipeline performs:

- Black formatting validation
- isort import validation
- flake8 linting

## Automated Testing

Includes:

- Pytest execution
- Coverage reporting


---

# Airflow Integration Testing

A seperate integration workflow that validates the Airflow environment.

The workflow verifies:

```
Checkout Repository
        |
        ↓
Build Docker Images
        |
        ↓
Start Airflow Services
        |
        ↓
Verify Containers
        |
        ↓
Verify DAG Loading
        |
        ↓
Cleanup Environment
```

### GitHub Actions Workflow
#### CI Pipeline
![GitHub Actions CI](images/github_actions_ci.png)

#### Airflow Integration Test
![GitHub Actions Integration Workflow](images/github-actions-integration.png)
---

# Project Structure

```
AdvancedPySparkPipeline/

│
├── src/
│   ├── ingestion/              # Bronze layer ingestion
│   ├── silver/                 # Data cleaning and transformation
│   ├── gold/                   # Business metrics generation
│   └── utils/                  # Utility functions
│
├── tests/                      # Pytest test cases
│
├── notebooks/                  # Exploration and data analysis notebooks
│
├── airflow/
│   └── dags/                   # Airflow DAG definitions
│
├── data/
│   ├── raw/                    # Raw CSV datasets
│   ├── bronze/                 # Bronze Parquet outputs
│   ├── silver/                 # Silver Parquet outputs
│   └── gold/                   # Gold Parquet outputs
│
├── .github/
│   └── workflows/              # GitHub Actions CI workflows
│
├── Dockerfile                  # Docker image configuration
├── docker-compose.yaml         # Airflow environment configuration
│
├── pyproject.toml              # Python project configuration
├── pytest.ini                  # Pytest configuration
├── .flake8                     # Flake8 configuration
├── isort.cfg                   # Import sorting configuration
│
├── requirements.txt            # Main dependencies
├── requirements-dev.txt        # Development and testing dependencies
│
└── README.md
```

---

# Getting Started

## Clone the Repository

```bash
git clone https://github.com/SujitaRijal/AdvancedPySparkPipeline.git
cd AdvancedPySparkPipeline
```

## Create a Virtual Environment

```bash
python -m venv .venv
```

### Activate the Virtual Environment

**Windows**

```bash
.venv\Scripts\activate
```

**Linux / macOS**

```bash
source .venv/bin/activate
```

## Install Dependencies

```bash
pip install -r requirements.txt
pip install -r requirements-dev.txt
```

## Run the Pipeline

### Execute the Bronze Layer

```bash
python src/ingestion/bronze_loader.py
```

### Run Airflow

```bash
docker compose up -d
```

Access the Airflow UI at:

```
http://localhost:8081
```
--- 

# Future Improvements

Planned improvements:

- Build dashboards using Gold layer outputs
- Add cloud storage integration
- Implement incremental processing
- Add advanced monitoring
- Extend deployment automation

---

# Author

**Sujeeta Rijal**

BSc CSIT Graduate | Data Engineering Enthusiast
