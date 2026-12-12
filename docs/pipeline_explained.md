# The IIP Pipeline, Explained Simply

A walkthrough of the pipeline from the government API to the Metabase dashboard. At each
stage it covers **what the data looks like** and **what changes before the next stage**.
The three CSV files in `exports/` show these changes record by record.

---

## The big picture

```
MoSPI website (API)
      │   DAG 1: "Fetch and keep the original"
      ▼
RAW layer (MinIO)  ─────── original files, never edited
      │   DAG 2: "Clean and organise"
      ▼
SILVER layer (PostgreSQL) ── one clean, checked row per number
      │   DAG 3: "Calculate the answers"
      ▼
GOLD layer (PostgreSQL) ──── ready-made growth figures and KPIs
      │
      ▼
Metabase dashboard ───────── charts for people
```

**A useful analogy is a restaurant kitchen:**
- **Raw:** groceries just delivered. They go into the fridge in their original packaging, with the delivery slip attached.
- **Silver:** ingredients washed, chopped, labelled and checked. Anything spoiled is thrown out, and a note records what was thrown out and why.
- **Gold:** the finished dishes.
- **Metabase:** the plate in front of the customer.
- **Airflow:** the head chef, who decides what happens when and in what order, and keeps a log of everything.

This layered design is called the **Medallion architecture** (bronze/raw → silver → gold).

---

## What is the IIP?

The **Index of Industrial Production** measures how much India's factories, mines and
power plants produced in a month, compared with a **base year** that is set to 100.

- If the index is **126.3** in October 2026 (base year 2022-23), industry produced **26.3% more** than the 2022-23 average.
- The government (MoSPI) publishes it every month, broken down into:
  - **Sectors:** Mining, Manufacturing, Electricity, Water Supply.
  - **Use-based categories:** Capital Goods, Consumer Durables, and others.
  - **Industries:** for example, food products or basic metals.
- Every ~10 years MoSPI **re-bases** the index to a new base year. That is why the data contains 4 separate series: 1993-94, 2004-05, 2011-12 and 2022-23.

---

## Stage 0 — The source: MoSPI API

**What the data looks like:** a web address returns data in **JSON**, a text format for data. One record looks like:

```json
{"base_year": "2022-23", "year": 2026, "month": "October", "type": "Sectoral",
 "category": "Mining & Quarrying", "sub_category": "Fuel Minerals",
 "index": "104.5", "growth_rate": "4.6"}
```

**Problems with the data as it arrives:**
- **Numbers sent as text.** For example `"104.5"` arrives in quotes, as text, so a computer can't add it up yet.
- **Months as names.** `"October"` is a word, not a date.
- **Missing values look different.** The overall total has `sub_category: ""` (empty), and growth can be `null`.
- **Mixed hierarchy.** Totals, sectors and industries are all mixed together in one list.
- **Changing names.** The same sector was called `"Mining"` in older series and `"Mining & Quarrying"` in newer ones.

---

## Stage 1 — DAG 1 `iip_api_ingestion`: "Fetch and keep the original"

**When it runs:** every day at 6:00 AM IST, automatically.

**Steps in Airflow, in plain words:**

| Task | What it does |
|---|---|
| `start_pipeline` | Starts the run and gives it an ID |
| `validate_api_configuration` | Checks the settings make sense and the API is reachable |
| `fetch_monthly_iip_data` / `fetch_annual_iip_data` | Asks the API for data, **one month (or one financial year) per request**. Daily runs fetch the last 6 months, because MoSPI revises recent numbers |
| `validate_api_response` | Checks the reply: success code, expected fields, and the number of records matches what the API says it sent |
| `upload_raw_data_to_minio` | Saves each reply **exactly as received** into MinIO |
| `save_ingestion_metadata` | Writes a log entry: what was asked, when, how many records, and whether it succeeded |
| `end_pipeline` | Signals "new raw data is ready", which starts DAG 2 automatically |

**What the data looks like after DAG 1:**
- Files in MinIO, organised like a filing cabinet:
  ```
  raw/iip/frequency=monthly/year=2026/month=10/ingestion_ts=20261211T070013Z/
      response.json      ← the API's reply, untouched
      _metadata.json     ← the "delivery slip"
  ```
- The delivery slip (`_metadata.json`) records:
  - the request URL
  - the time of the download
  - the HTTP status (200 = OK)
  - the record count
  - a **SHA-256 fingerprint** of the file, a unique code that changes if even one character changes

**What changed:**
- **Values:** nothing. This is deliberate. Raw data is the **evidence**: if anything goes wrong later, we can always go back to the original.
- **What was added:**
  - **Organisation:** a folder per month and per download time.
  - **Context:** the metadata file.
  - **Safety:** a new download never overwrites an old one, so the history is kept. If the content hasn't changed (same fingerprint), the duplicate isn't stored again.

**Numbers:**
- 423 API requests: 391 months from 1994 to 2026, plus 32 financial years.
- 17,239 monthly records and 1,405 annual records.
- 6 requests correctly returned "No Data Found" because those months aren't published yet.

**Evidence: `exports/1_dag1_iip_api_ingestion_raw.csv`.**
- **What it shows:** each of the 43 records for October 2026, exactly as the API sent them. Text values appear in quotes (`"126.3"`) and the original JSON is in its own column. Next to each record is where it was stored and when.
- **Talking point:** "Notice the index is still text in quotes. DAG 1 doesn't change data; it preserves it."

---

## Stage 2 — DAG 2 `iip_raw_to_silver`: "Clean and organise"

**When it runs:** automatically, as soon as DAG 1 finishes with new data.

| Task | What it does |
|---|---|
| `list_raw_objects` | Finds raw folders **not processed yet**, so nothing is processed twice |
| `download_raw_data` | Reads those files from MinIO |
| `parse_json` | Turns the JSON text into data the program can work with |
| `flatten_records` | Turns each record into one row of a table, and tags every row with **where it came from**: the file and its position in the file |
| `validate_data` | Checks every row (see the list below). Bad rows go to a "rejected" table **with the reason**, and are not silently dropped |
| `clean_and_transform` | Fixes types and adds useful columns (see the list below) |
| `remove_duplicates` | If the same number appears twice, keeps one. If MoSPI revised a number, keeps the **newest** version |
| `load_silver_tables` | Saves everything to PostgreSQL in **one go**: either it all saves or nothing does, so the data is never half-loaded |
| `record_data_quality_metrics` | Saves a PASS/WARN/FAIL scorecard of the checks |
| `end_pipeline` | Signals "silver updated", which starts DAG 3 |

**Checks done in `validate_data`:**
- Required fields are present.
- The index is a positive number.
- The month name is real.
- The year falls inside its base-year series.
- The category is a known one.

**Changes made in `clean_and_transform`:**

| Before (raw) | After (silver) | Why |
|---|---|---|
| `"126.3"` (text) | `126.3000` (number) | So we can calculate with it |
| `"October"`, `2026` | `month_number 10`, `period_date 2026-10-01` | Real dates can be sorted and charted |
| — | `financial_year 2026-27` | India's financial year runs April–March |
| `sub_category ""` | `NULL` + `hierarchy_level GENERAL` | Marks the row as a total, a sector, or an industry |
| `"Mining & Quarrying"` / `"Mining"` | `sector_group Mining` | One name across all base-year series |
| `growth_rate "13.2"` / `null` | `13.2000` / `NULL` | Number, or a proper "missing" |
| — | `record_hash` (fingerprint) | Detects whether a value changed on revision |
| — | lineage columns (source file, record number, ingestion time, run ID) | Any silver row can be traced back to its raw file |

**What the data looks like after DAG 2:**
- Clean tables in PostgreSQL:
  - `silver.iip_monthly`: 17,239 rows
  - `silver.iip_annual`: 1,405 rows
- **One row per number**, with proper types and no duplicates.
- Supporting tables:
  - `rejected_records`: 0 rows, so all data passed.
  - `processed_files`
  - `data_quality_results`
  - `pipeline_lineage`

**Evidence: `exports/2_dag2_iip_raw_to_silver.csv`.**
- **What it shows:** the same 43 October 2026 records. The `raw_*` columns are the **before** values and the `silver_*` columns are the **after** values.
- The `changes_applied` column lists every change in words, for example: `index text "104.5" -> number 104.5000; month "October" -> month_number 10 + period_date 2026-10-01; ... category 'Mining & Quarrying' -> sector_group 'Mining'`.

---

## Stage 3 — DAG 3 `iip_silver_to_gold`: "Calculate the answers"

**When it runs:** automatically, as soon as DAG 2 finishes.

| Task | What it does |
|---|---|
| `validate_silver_data` | Makes sure silver has data and the key fields are complete before calculating anything |
| `calculate_monthly_metrics` | Keeps the **overall total** (General index) per month |
| `calculate_annual_metrics` | Yearly totals and yearly growth by sector and category |
| `calculate_sector_performance` | Mining / Manufacturing / Electricity / Water per month, with ranks |
| `calculate_category_analysis` | Use-based categories and individual industries per month, with ranks |
| `calculate_growth_rates` | **Month-on-month** and **year-on-year** growth |
| `load_gold_tables` | Swaps the new results in **all at once**, so the dashboard never sees half-finished numbers |
| `validate_gold_tables` | Checks the row counts, the KPIs, and that **our growth matches MoSPI's published growth** |
| `end_pipeline` | Done. The dashboard now shows the new numbers |

**The calculations:**
- **Month-on-month growth** = (this month − last month) ÷ last month × 100.
  Oct 2026: (126.3 − 123.8) ÷ 123.8 = **+2.02%**.
- **Year-on-year growth** = (this month − same month last year) ÷ same month last year × 100.
  Oct 2026: (126.3 − 111.6) ÷ 111.6 = **+13.17%**. MoSPI published **13.2%**, so the two match.
- **Comparisons stay inside one base-year series.** A 2022-23-based number is never compared with a 2011-12-based one, because their 100-points are different.
- **Gaps are never guessed.** If last year's month doesn't exist, growth is left blank. Example: the 2022-23 series starts in April 2023, so YoY is only possible from April 2024.

**What the data looks like after DAG 3: small, ready-to-use tables.**

| Gold table | Rows | Contents |
|---|---|---|
| `monthly_iip_summary` | 562 | One row per month per series: index, MoM growth, YoY growth, MoSPI's growth |
| `annual_iip_summary` | 434 | Yearly figures and growth |
| `sector_performance` | 1,729 | 4 sectors per month, with growth and rank |
| `category_analysis` | 16,677 | Categories and industries per month, with rank |
| `iip_kpis` | 11 | Headline numbers: latest index, YoY, FYTD growth, best/worst sector, and so on |

**What changed:**
- **Many rows → fewer rows:** each month has 43 silver rows, and the monthly summary keeps the 1 overall-total row.
- **New calculated columns:** previous month, previous year, growth %, and rank.

**Evidence: `exports/3_dag3_iip_silver_to_gold.csv`.**
- **What it shows:** all 43 months of the current series, with the silver input next to the gold output.
- The `how_yoy_was_calculated` column shows the actual formula with numbers, for example: `YoY = (126.3 - 111.6) / 111.6 x 100 = 13.17%; MoSPI published 13.2%`.
- The first months show **why growth is blank**: there is no earlier year to compare with.

---

## Stage 4 — Metabase: "Serve it"

**What it is:** Metabase reads the gold tables with a **read-only** login, so it can look but never change anything.

**What it shows:** 16 charts:
- headline numbers
- the trend line
- computed vs published growth (two overlapping lines, which is visual proof that the maths is right)
- sector and category bars
- top and bottom 10 industries
- 30-year history
- a data-quality scorecard

**What changed:** nothing in the data. This stage is presentation only, and the numbers update by themselves after each run.

---

## Things that make this "production-grade" (good points for a viva/presentation)

1. **Automated end to end.** One clock-based trigger at 6 AM; DAG 2 and DAG 3 start on their own when new data arrives (Airflow **Datasets**).
2. **Idempotent: safe to re-run.**
   - Running the same day twice doesn't create duplicate data.
   - Already-processed files are skipped.
   - The UPSERT (update-or-insert) logic keeps the newest version of each record.
3. **Nothing is lost.**
   - Raw files are never overwritten.
   - Rejected rows are kept with reasons.
4. **Lineage.** Any number on the dashboard can be traced: gold → silver row → raw file → exact API request.
5. **Data quality.** Checks at every layer are recorded as PASS/WARN/FAIL in `silver.data_quality_results` and shown on the dashboard.
6. **Security.**
   - Passwords live in `.env`, not in the code.
   - The dashboard uses a read-only database user.
7. **Tested.** 68 automated tests.
8. **Reproducible.**
   - The whole stack starts with `docker compose up`.
   - The dashboard is rebuilt by a script.
   - The CSV evidence is regenerated by `scripts/export_transformation_evidence.py`.
