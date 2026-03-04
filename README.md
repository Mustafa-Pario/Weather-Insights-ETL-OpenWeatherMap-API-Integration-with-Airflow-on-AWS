# Weather-Insights-ETL-OpenWeatherMap-API-Integration-with-Airflow-on-AWS

### Project Overview

Weather Insights ETL is an automated pipeline that fetches real-time weather data from the OpenWeatherMap API, transforms the data, and stores it in AWS S3 using Apache Airflow. This project demonstrates scalable data engineering practices for building robust ETL workflows in the cloud.

###  Features

- Fetches live weather data from the OpenWeatherMap API.

- Transforms raw API data into a structured format for storage.

- Automatically schedules and orchestrates ETL workflows using Apache Airflow.

- Stores processed data securely in AWS S3 for downstream use.

### Architecture

**OpenWeatherMap API → Airflow ETL Pipeline → AWS S3**

- Extract: Fetch weather data from OpenWeatherMap API.

- Transform: Clean, normalize, and format data.

- Load: Save structured data into AWS S3.

- Orchestration: Airflow DAG manages scheduling and dependencies.

### Tech Stack

- Data Source: OpenWeatherMap API

- Workflow Orchestration: Apache Airflow

- Storage: AWS S3

- Languages: Python

- Libraries: python3, pandas, apache-airflow


