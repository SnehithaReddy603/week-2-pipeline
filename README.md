# Taxi DLT Pipeline

This project implements a Delta Live Tables (DLT) pipeline for processing New York City taxi trip data, following the medallion architecture pattern with Bronze, Silver, and Gold layers.

## Project Structure

```
taxi_dlt_pipeline/
├── taxi_pipeline.py      # Main DLT pipeline definition
├── Taxi_Pipeline_Demo.ipynb  # Example notebook for testing
└── README.md             # This file
```

## Pipeline Architecture

### 1. Bronze Layer
- Ingests raw taxi trip data from CSV files
- Applies basic validation (e.g., positive trip distances)
- Stores the raw data with minimal transformations

### 2. Silver Layer
- **silver_cleaned_trips**: 
  - Cleans and validates the data
  - Flags suspicious rides based on fare/distance ratio
  - Drops invalid records
- **silver_weekly_aggregates**:
  - Aggregates trip data by week
  - Calculates metrics like total trips, average distance, and average fare

### 3. Gold Layer
- **gold_top_rides**:
  - Shows top 3 highest fare rides
  - Includes relevant passenger and trip information

## Setup Instructions

1. **Prerequisites**:
   - Databricks Workspace with DLT enabled
   - Access to the NYC Taxi dataset or similar data source

2. **Deployment**:
   - Create a new DLT pipeline in your Databricks workspace
   - Point it to the `taxi_pipeline.py` file
   - Configure the pipeline to use the appropriate cluster or SQL warehouse

3. **Running the Pipeline**:
   - Start the pipeline from the Databricks UI
   - Monitor the pipeline execution and data quality metrics
   - Use the provided notebook for querying and validation

## Data Quality

The pipeline includes several data quality checks:
- Valid trip distances (must be positive)
- Valid fare amounts (must be positive)
- Identification of suspicious rides based on fare/distance ratio

## Next Steps

1. Add more sophisticated data quality checks
2. Implement incremental processing for streaming data
3. Add more business metrics to the gold layer
4. Set up monitoring and alerting for data quality issues
