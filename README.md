# AMA Projects

This repository contains project work from AMA Solutions, organized by project.

## Employee Attendance Management

A Django-based attendance data processing application. It accepts employee master data and punch records, processes the uploaded files, compares employee IDs with punch data in MySQL, and prepares downloadable Excel reports.

### Features visible in the source
- Upload employee data and punch data as Excel or CSV files.
- Read and process spreadsheet data using Pandas.
- Store and query attendance data in MySQL.
- Identify matching in-punch records and out-punch records.
- Identify employee records without matching punch data.
- Export the results into separate Excel files and return them as a ZIP archive.

### Technology
Python · Django · Pandas · NumPy · MySQL Connector · Excel

### Source
[Open Employee Attendance Management](./Employee%20Attendance%20Management)

### Local configuration and security
The project reads database connection values from environment variables. Create a local environment file based on the example in the project folder and supply your own database credentials. Never commit environment files, database passwords, or production secrets.

## Bevigrow
The Bevigrow folder currently contains a project website reference.
[Open Bevigrow folder](./Bevigrow)

## Repository notes
This repository is a project archive. The attendance project source is available, but a complete dependency lock file, database schema, sample input files, and automated test suite should be added before treating it as a ready-to-deploy application.