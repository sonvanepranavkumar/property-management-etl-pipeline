# Property Management ETL Pipeline

An end to end data engineering project built using Python, PySpark, Azure Databricks, Delta Lake, Unity Catalog and Power BI to process and analyse property management data.

## Features

- ETL pipeline for property, tenant, rent payment and expense datasets
- Runs on Azure Databricks with data stored in Azure Data Lake Storage Gen2
- Secure storage access through an Access Connector (managed identity) registered as a Unity Catalog storage credential, with no keys or secrets in code
- Unity Catalog external locations and an external volume for the CSV landing zone
- Incremental, idempotent Bronze ingestion with Auto Loader and checkpointing, recording the source file and load time for each record
- Notebooks run on Databricks serverless compute
- Code linked to Databricks through a Git folder
- Data cleansing, standardisation and schema validation
- Data quality checks for missing values, duplicate IDs, invalid formats and out of range values
- Lease date validation and rejection reason tracking
- Separation of clean and rejected records
- Medallion Architecture using Bronze, Silver and Gold layers
- Delta Lake MERGE upserts into clean and analytics tables, so the pipeline can be re-run without creating duplicates
- Gold layer analytics for property occupancy, average lease duration, rent payments and expenses
- Reusable Python modules for transformation and validation logic
- pytest unit tests for data transformations
- GitHub Actions CI workflow running tests on every push and pull request
- Power BI dashboard for data quality reporting and analysis

## Technology Stack

- Python
- PySpark
- SQL
- Azure Databricks (Premium, serverless compute)
- Azure Data Lake Storage Gen2
- Access Connector for Azure Databricks (managed identity)
- Delta Lake
- Unity Catalog
- pytest
- GitHub Actions
- Power BI

## Architecture

- **Bronze Layer (raw tables):** Incrementally ingests new CSV files from the landing zone with Auto Loader, recording the source file and load time
- **Silver Layer (clean and rejected tables):** Cleans, standardises and validates data, separating clean and rejected records
- **Gold Layer (analytics tables):** Stores analytics ready datasets for property management reporting
- **Power BI:** Visualises data quality metrics

## Getting Started

### Prerequisites

- An Azure subscription
- Azure Databricks workspace (Premium tier) with Unity Catalog
- Power BI Desktop

### Azure Setup

1. Create a resource group in Azure
2. Create a Storage Account with **hierarchical namespace enabled** (ADLS Gen2) and two containers: `landing` and `lakehouse`
3. Create an Azure Databricks workspace (Premium tier)
4. Create an **Access Connector for Azure Databricks** with a system assigned managed identity
5. Give the access connector the **Storage Blob Data Contributor** role on the storage account
6. In Databricks, create a storage credential called `property_storage_cred` using the access connector's resource ID
7. Run the `notebooks/00_unity_catalog_setup` notebook to create the external locations, catalog, schema, landing zone volume and checkpoints volume (safe to re-run)
8. Upload each CSV file from `data/` to its own folder in `landing/landing_zone/`:
   - `properties/properties.csv`
   - `tenants/tenants.csv`
   - `rent_payments/rent_payments.csv`
   - `expenses/expenses.csv`

### Running the Pipeline

1. Link GitHub in Databricks and create a Git folder from this repository
2. Open the notebooks and connect them to serverless compute
3. Run the notebooks in order: `01_properties_etl`, `02_tenants_etl`, `03_rent_payments_etl`, `04_expenses_etl`, `05_property_management_analytics`

## Data Quality

The pipeline applies validation rules to identify:

- Missing or null values
- Duplicate identifiers
- Invalid data formats and data types
- Out of range values
- Invalid email addresses
- Inconsistent lease dates

Invalid records are separated from clean records with rejection reasons captured to support data quality monitoring and troubleshooting. Each run logs total, clean and rejected record counts with a success rate.

## Testing

Unit tests are written with pytest and check data type conversions, trimming, standardisation and null handling for each dataset.

Tests run automatically through GitHub Actions on every push and pull request to `main`.

## Analytics

The Gold layer supports analysis of:

- Property occupancy
- Average lease duration
- Rent payment activity
- Property expenses

## Reporting

A Power BI dashboard provides data quality reporting through cards, charts and summary tables, helping users analyse clean and rejected records.

<img width="1325" height="740" alt="Property Management ETL Pipeline Dashboard" src="https://github.com/user-attachments/assets/6547bbcb-bb7c-4b6a-8adb-bea930c7b529" />

## Future Improvements

- Reconciliation check that total records equal clean plus rejected records
- Unit tests for data validation and rejection logic
- Databricks Jobs and Asset Bundles for automated, scheduled deployment
- Connect Power BI to the Azure Databricks tables
- Automated data quality monitoring and alerts
