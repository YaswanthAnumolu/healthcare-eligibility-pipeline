# Healthcare Eligibility Pipeline

## Overview

This project implements a configuration-driven data ingestion pipeline using PySpark to process healthcare eligibility data from multiple partners. Each partner may provide data in different file formats and schemas. The pipeline standardizes all incoming data into a single unified dataset ready for downstream consumption.

The design ensures that onboarding new partners requires only configuration changes, not modifications to the core pipeline logic.

---

## Key Features

- Configuration-driven ingestion (no hardcoded partner logic)
- Supports multiple file formats and delimiters
- Standardized output schema
- Data validation and normalization
- Graceful handling of malformed data
- Windows-compatible local execution
- Easily portable to Databricks or other Spark environments

---

## Project Structure

healthcare-eligibility-pipeline/
├── src/
│ └── pipeline.py
├── config/
│ └── partners.json
├── data/
│ ├── acme.txt
│ └── bettercare.csv
├── output/
│ └── unified_eligibility/
│ └── unified_eligibility.csv
├── requirements.txt
└── README.md

---

## Input Data

### Acme Health

- File: `data/acme.txt`
- Delimiter: `|`
- Date format: `MM/dd/yyyy`

### Better Care

- File: `data/bettercare.csv`
- Delimiter: `,`
- Date format: `yyyy-MM-dd`

All partner-specific details such as file paths, delimiters, column mappings, date formats, and partner identifiers are defined in `config/partners.json`.

---

## Standardized Output Schema

| Column       | Description                            |
| ------------ | -------------------------------------- |
| external_id  | Unique identifier from partner system  |
| first_name   | Title-cased first name                 |
| last_name    | Title-cased last name                  |
| dob          | Date of birth in ISO-8601 format       |
| email        | Lowercased email address               |
| phone        | Normalized phone number (XXX-XXX-XXXX) |
| partner_code | Identifier for the source partner      |

---

## Validation and Error Handling

- Records missing `external_id` are dropped
- Phone numbers are normalized when possible
- Malformed or invalid date values are safely converted to `NULL`
- The pipeline continues processing valid records even if some rows contain errors

---

## How to Run the Pipeline

### Prerequisites

- Java 17
- Python 3.10 or higher
- PySpark
- Pandas

### Setup

1. Create and activate a virtual environment:
   ```bash
   python -m venv venv
   venv\Scripts\activate
   ```

### Install dependencies:

pip install -r requirements.txt

### Run the pipeline:

python src/pipeline.py

### Output

The unified eligibility dataset is written to:

output/unified_eligibility/unified_eligibility.csv

This file contains the combined and standardized eligibility data from all configured partners.
