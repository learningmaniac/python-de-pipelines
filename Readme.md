# Python Data Engineering Pipelines

### REST API · Pandas · Snowflake · Python

## Project Overview

This project builds a production-grade Python data engineering pipeline that extracts data from a live REST API, transforms and filters it using pandas, and loads it into Snowflake for downstream analysis.

The pipeline answers real business questions for companies expanding internationally:

- Which region has the highest total population — where should we expand first?
- Which countries are largest by area and population?
- How do countries rank from largest to smallest population within each region?

---

## Architecture

```
REST API (restcountries.com)
         ↓
   requests library
         ↓
   pandas transform
   (filter, clean, extract nested JSON)
         ↓
   Snowflake — PYTHON_TRANSFORMED schema
         ↓
   downstream analytics
```

---

## Tools & Technologies

| Tool          | Purpose                                        |
| ------------- | ---------------------------------------------- |
| Python        | Core pipeline language                         |
| requests      | Fetch data from REST API                       |
| pandas        | Transform and clean JSON data                  |
| Snowflake     | Cloud data warehouse — stores transformed data |
| python-dotenv | Secure credential management                   |
| logging       | Production-grade pipeline observability        |

---

## Pipeline Structure

### `api_pipeline.py`

Four modular functions — each with logging and error handling:

**`extract_from_api(url)`**
Fetches data from the REST Countries API using the `requests` library. Validates the HTTP status code before parsing — if the API returns anything other than 200, the pipeline fails fast with a clear error message instead of silently loading bad data.

**`transform(df)`**
Filters the raw response to only the columns needed for analysis — country name, population, region, and area. Handles nested JSON structure: the country name is not a flat string but a nested dictionary `{"common": "India", "official": "Republic of India"}` — extracted using pandas `apply()` and `lambda`.

**`connect_to_snowflake()`**
Establishes a Snowflake connection using credentials stored in a `.env` file — never hardcoded in source code. Uses `python-dotenv` and `os.getenv()` for credential protection.

**`load_to_snowflake(conn, df, table_name)`**
Writes the transformed dataframe to Snowflake using `write_pandas()`. Auto-creates the target table if it doesn't exist. Logs row count on success.

---

## Key Concepts Learned

**REST API ingestion** — A REST API is a URL that returns JSON data. The `requests` library fetches it in one line. Always validate the status code before parsing the response.

**Nested JSON handling** — Real-world API responses are rarely flat. Country names came nested as `name.common` inside a dictionary. Extracted using `df['name'].apply(lambda x: x.get('common'))`.

**Secure credential management** — Credentials never appear in source code. Stored in a `.env` file that is excluded from Git via `.gitignore`. Loaded at runtime using `python-dotenv`.

**Production logging** — `print()` disappears when the terminal closes. `logging` writes a permanent timestamped record to `api_pipeline.log` — so you know exactly what happened, when, and which step failed if something goes wrong at 2am.

**Error handling** — Every function is wrapped in `try/except`. Errors are logged with clear messages. The `finally` block always closes the Snowflake connection — even if the pipeline crashes midway.

---

## Sample Log Output

```
2026-04-03 09:23:10 - INFO - Extracting data from API: https://restcountries.com/v3.1/all
2026-04-03 09:23:12 - INFO - Transforming data...
2026-04-03 09:23:12 - INFO - Connecting to Snowflake...
2026-04-03 09:23:15 - INFO - Connected to Snowflake successfully.
2026-04-03 09:23:15 - INFO - Loading data to Snowflake table: countries
2026-04-03 09:23:19 - INFO - Data loaded successfully to Snowflake table: countries
2026-04-03 09:23:19 - INFO - Snowflake connection closed.
```

---

## Project Structure

```
python-de-pipelines/
├── api_pipeline.py     ← main pipeline script
├── .env                ← credentials (never committed to Git)
├── .gitignore          ← excludes .env and .venv
├── .venv/              ← virtual environment (never committed)
└── README.md
```

---

## How to Run

**Prerequisites:** Python 3.11+, Snowflake account

**1. Clone the repo**

```bash
git clone https://github.com/learningmaniac/python-de-pipelines.git
cd python-de-pipelines
```

**2. Create and activate virtual environment**

```bash
python -m venv .venv
.venv\Scripts\activate      # Windows
source .venv/Scripts/activate  # Git Bash
```

**3. Install dependencies**

```bash
pip install pandas requests snowflake-connector-python "snowflake-connector-python[pandas]" python-dotenv
```

**4. Create `.env` file**

```
SNOWFLAKE_USER=your_username
SNOWFLAKE_PASSWORD=your_password
SNOWFLAKE_ACCOUNT=your_account
SNOWFLAKE_WAREHOUSE=your_warehouse
SNOWFLAKE_DATABASE=your_database
SNOWFLAKE_SCHEMA=your_schema
```

**5. Run the pipeline**

```bash
python api_pipeline.py
```

---

## Data Source

[REST Countries API](https://restcountries.com) — free, no authentication required. Returns data for 250 countries including name, population, region, area, currencies, and capital city.
