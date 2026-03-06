# Fabric Wind Power Analytics

## Overview

This project implements a comprehensive wind power analytics solution using Microsoft Fabric. It collects, processes, and analyzes wind turbine power data to provide insights into operational performance, power generation trends, and turbine efficiency. The solution follows a medallion architecture (Bronze, Silver, Gold) for data processing and includes automated data pipelines, transformation notebooks, and interactive reports.

## Architecture

The project follows a layered data architecture:

- **Bronze Layer**: Raw data ingestion and storage
- **Silver Layer**: Cleaned and transformed data with business logic
- **Gold Layer**: Aggregated and optimized data for analytics and reporting

## Components

### Lakehouses
- **LH_Wind_Power_Bronze**: Stores raw wind power data ingested from external sources
- **LH_Wind_Power_Silver**: Contains cleaned and standardized data with additional computed fields
- **LH_Wind_Power_Gold**: Houses aggregated metrics and analytics-ready datasets

### Notebooks
- **NB_Get_Daily_Data**: Fetches new daily wind power data from GitHub repository and appends to Bronze lakehouse
- **NB_Bronze_to_Silver_Transformation**: Transforms raw data into structured format with data quality improvements
- **NB_Silver_To_Gold_Transformation_Python**: Aggregates data for analytical purposes and performance metrics
- **NB_Bronze_To_Silver_Transformations_SQL**: Alternative SQL-based transformation logic

### Data Pipeline
- **PL_Orchestration**: Orchestrates the entire data processing workflow:
  1. Data ingestion
  2. Bronze to Silver transformation
  3. Silver to Gold transformation
  4. Semantic model refresh
  5. Notification via Microsoft Teams

### Dataflow
- **DFL_Bronze_to_Silver_Transformation**: Low-code data transformation using Power Query

### Semantic Model
- **SM_Wind_Turbine_Power**: Star schema model with:
  - **Dimensions**: Date, Time, Turbine, Operational Status
  - **Facts**: Wind Power measurements and metrics

### Report
- **RPT_Wind_Turbine_Power_Analysis**: Interactive Power BI report for visualizing wind turbine performance, power generation trends, and operational insights

## Data Flow

1. **Ingestion**: Daily wind power data is fetched from external CSV sources and loaded into the Bronze lakehouse
2. **Transformation**: Data is cleaned, standardized, and enriched in the Silver layer
3. **Aggregation**: Analytics-ready datasets are created in the Gold layer
4. **Modeling**: Data is structured in a semantic model for efficient querying
5. **Visualization**: Reports provide interactive dashboards for business users

## Prerequisites

- Microsoft Fabric workspace with appropriate permissions
- Access to OneLake storage
- Power BI Pro or Premium license for reports
- Microsoft Teams integration for notifications (optional)

## Usage

1. **Setup**: Ensure all lakehouses, notebooks, and pipeline are deployed in your Fabric workspace
2. **Configuration**: Update connection strings and workspace IDs in notebook metadata
3. **Execution**: Run the orchestration pipeline manually or schedule it for automated execution
4. **Monitoring**: Check pipeline runs and semantic model refresh status
5. **Analysis**: Open the Power BI report to explore wind power analytics

## Key Functionalities

- **Automated Data Ingestion**: Daily incremental data loading from external sources
- **Data Quality Management**: Cleaning and validation during Bronze to Silver transformation
- **Performance Analytics**: Calculation of turbine efficiency, power generation metrics
- **Time Series Analysis**: Historical trends and forecasting capabilities
- **Operational Monitoring**: Turbine status tracking and maintenance insights
- **Interactive Reporting**: Drill-down capabilities and custom visualizations

## Contributing

Please follow Microsoft Fabric best practices for development and deployment. Ensure all changes are tested in a development workspace before production deployment.
