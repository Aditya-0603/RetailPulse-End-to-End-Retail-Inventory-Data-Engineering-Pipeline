# RetailPulse-End-to-End-Retail-Inventory-Data-Engineering-Pipeline
End-to-end retail inventory data engineering pipeline integrating AWS S3, Apache Kafka, Kafka Connect, Databricks, Delta Lake and IBM Cognos for data ingestion, transformation, quality validation, monitoring and analytics.
# RetailPulse

### End-to-End Retail Inventory Data Engineering Pipeline

RetailPulse is an end-to-end data engineering project designed to process retail inventory events through cloud storage, event streaming, distributed data processing, data quality validation, and business intelligence reporting.

The pipeline integrates AWS S3, Apache Kafka, Kafka Connect, Databricks, Delta Lake, and IBM Cognos to demonstrate a modern data engineering workflow.

## Architecture

**Data Flow:**

Inventory Event Data → AWS S3 / Apache Kafka → Kafka Connect → Databricks → Bronze → Silver → Gold → IBM Cognos

## Technology Stack

| Technology | Purpose |
|---|---|
| AWS S3 | Cloud data storage |
| Apache Kafka | Event streaming |
| Kafka Connect | Data integration |
| Databricks | Data processing |
| Apache Spark | Distributed processing |
| Delta Lake | Reliable data storage |
| SQL | Data validation and transformation |
| IBM Cognos | Business intelligence and dashboards |

## Key Features

- Inventory event ingestion and integration.
- Kafka-based event streaming.
- Kafka Connect integration with AWS S3.
- Bronze, Silver and Gold data processing architecture.
- Data quality validation and duplicate handling.
- NULL and invalid record identification.
- Databricks pipeline monitoring and troubleshooting.
- Inventory analytics and dashboard reporting.

## Data Processing Architecture

### Bronze Layer
- Ingest raw inventory events.
- Preserve source information.
- Perform initial data profiling.

### Silver Layer
- Clean and standardize inventory records.
- Handle duplicates and NULL values.
- Apply data type conversions and validation.

### Gold Layer
- Prepare aggregated inventory data.
- Generate business-level analytical datasets.
- Provide reporting-ready data for Cognos.

## DataOps & Monitoring

The project also documents operational monitoring and troubleshooting activities, including:

- Kafka consumer group monitoring.
- Kafka Connect connector and task monitoring.
- Databricks job execution monitoring.
- Data quality failure investigation.
- Pipeline error analysis and recovery procedures.

## Repository Structure

- `aws/` – Cloud storage and monitoring documentation.
- `kafka/` – Kafka configuration and monitoring.
- `kafka-connect/` – Connector configurations.
- `databricks/` – Processing notebooks and SQL.
- `data-quality/` – Validation rules and quality reports.
- `monitoring/` – Operational runbooks and incident procedures.
- `cognos/` – Dashboard documentation and screenshots.
- `architecture/` – System architecture diagrams.

## Project Outcomes

The project demonstrates an integrated data engineering pipeline covering ingestion, streaming, transformation, validation, monitoring, and reporting.

## Setup and Execution

Refer to the individual folder README files and `docs/execution_steps.md` for configuration requirements and execution instructions.

## Author

**[Aditya Warungase]**

Data Engineer | DataOps | AI & Data Science Graduate

## Disclaimer

This repository contains sanitized project code, documentation, and sample data. Credentials, account-specific secrets, and confidential information are excluded.
