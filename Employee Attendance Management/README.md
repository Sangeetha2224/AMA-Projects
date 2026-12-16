# Employee Attendance Management

A Django application that processes employee master data and attendance punch records.

## Main workflow
1. Upload employee details and punch data in Excel or CSV format.
2. Read and normalize spreadsheet data using Pandas.
3. Load the records into MySQL staging tables.
4. Compare employee IDs with punch codes and identify in/out matches.
5. Identify employee records without a matching punch record.
6. Download the results as three Excel reports inside a ZIP file.

## Technology
Python, Django, Pandas, NumPy, MySQL Connector, openpyxl.

## Setup
1. Create and activate a Python virtual environment.
2. Install dependencies with: pip install -r requirements.txt
3. Copy .env.example to .env.
4. Set a new Django secret key and your local MySQL connection values in .env.
5. Create/configure the database and tables expected by the upload workflow.
6. Run the Django project using the appropriate manage.py location and settings module.

The current repository snapshot does not include a database schema or sample input files, so the database setup must be completed to match your local attendance data.

## Environment variables
- DJANGO_SECRET_KEY: a newly generated local Django secret.
- DJANGO_DEBUG: keep False outside local development.
- DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD: local MySQL connection settings.

## Security
- Never commit .env or real database credentials.
- The previous source contained hardcoded database credentials. Those values have been removed from the current source, but they may remain in Git history. Rotate the exposed database password immediately. Consider cleaning Git history before sharing the repository further.
- Use a dedicated least-privilege database account instead of a root account.
- Review upload size/type validation and database transaction handling before production use.

## Current limitations
The implementation is a project snapshot, not a production-ready attendance system. Add tests, a verified schema/migration strategy, upload validation, and structured error handling before deployment.
