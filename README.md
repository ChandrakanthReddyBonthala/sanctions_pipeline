# Sanctions Data Pipeline

A production-style ETL pipeline that downloads **government sanctions lists** (US OFAC, UN Security Council, UK, EU and more) in mixed formats, normalises them into clean CSVs and syncs them into a **MySQL** database for analysis.

Driven entirely by an Excel source list, so adding a new sanctions feed means adding one row, not writing new code.

## Features

- **Multi-format ingestion:** XML, CSV, JSON/JSONL, Excel (.xlsx/.xls), PDF tables, ZIP and GZIP archives
- **Content sniffing:** detects the real format from file bytes, not the URL or extension (so an `.xlsx` is never mistaken for a ZIP)
- **Low-memory XML streaming:** `lxml.iterparse` to JSONL to chunked CSV, so 100 MB+ feeds do not exhaust RAM
- **Auto-detected XML record tags:** known sanctions tags (`INDIVIDUAL`, `ENTITY`, `Designation`, `sanctionEntity`, `sdnEntry` and others) with a structural heuristic fallback and an optional per-row override
- **Polite, resilient downloads:** thread-local sessions, retries with backoff, per-host rate limiting and HTTP `ETag` / `Last-Modified` caching (304 reuse)
- **Automatic translation to English:** batched Google Translate with a persistent cache
- **Traceability:** every row carries its source country, URL, filename, list row and download timestamp
- **Atomic output swap:** builds in `_staging/`, then swaps to `latest/` only if at least one source succeeded
- **MySQL sync:** config-driven column mapping loaded into `sanctions_records`, plus run metadata in `sanctions_metadata`

## Architecture

```
sources.xlsx ──► download (cache, rate limit) ──► sniff + unpack
                                                      │
          ┌──────────────┬───────────────┬────────────┴──────┐
          ▼              ▼               ▼                   ▼
     XML stream      CSV / JSON       Excel                PDF
   (JSONL → CSV)      (pandas)       (pandas)          (pdfplumber)
          └──────────────┴───────┬───────┴───────────────────┘
                                 ▼
                    translate to English (cached)
                                 ▼
              countries/<name>/rowN_*.csv + __metadata_rowN.csv
                                 ▼
                  atomic swap  _staging ──► latest
                                 ▼
               mapping.json ──► MySQL (sanctions_records, sanctions_metadata)
```

## Repository structure

```
sanctions-pipeline/
├── sanctions_pipeline.py     # main script
├── requirements.txt
├── schema.sql                # MySQL tables
├── mapping.example.json      # source CSV columns -> DB columns
├── .env.example              # DB credentials template
├── .gitignore
└── README.md
```

## Setup

```bash
git clone https://github.com/ChandrakanthReddyBonthala/sanctions-pipeline.git
cd sanctions-pipeline
python -m venv .venv
.venv\Scripts\activate            # Windows
pip install -r requirements.txt
```

1. **Database:** run `schema.sql` in MySQL. Add a column for every key you use in your mapping.
2. **Credentials:** copy `.env.example` to `.env` and fill in your MySQL details.
3. **Mapping:** copy `mapping.example.json` to `mapping.json` and adjust it to your real column names.
4. **Source list:** create an Excel file with one row per feed.

### Source list columns

| Column | Required | Notes |
|---|---|---|
| Country/Entity | yes | Blank cells inherit the row above |
| Downloadable URL | yes | Plain text or a hyperlink |
| Files Description | no | Write `skip` or `skip for now` to ignore a row |
| Format | no | Informational only (real format is detected) |
| Home Page URL, Update Frequency, Entitled With | no | Stored in metadata |
| Record Tag | no | Comma-separated XML tag override, e.g. `sdnEntry` |

Header names are matched fuzzily, so small spelling differences are fine.

## Usage

Set the paths at the top of the script (`INPUT_XLSX`, `OUT_DIR`, `MAPPING_FILE`), then run:

```bash
python sanctions_pipeline.py
```

or paste it into a single Jupyter cell.

### Key settings

| Setting | Purpose | Default |
|---|---|---|
| `MAX_WORKERS` | Parallel source downloads | `4` |
| `HOST_DELAY` | Seconds between requests to the same host | `2.0` |
| `SKIP_UNCHANGED` | Reuse cached output on HTTP 304 | `True` |
| `XML_MODE` | `join` merges repeated tags with ` | `; `index` makes `_1`, `_2` columns | `join` |
| `ONLY_COUNTRIES` | Restrict a run, e.g. `["USA", "UN"]` | all |
| `TRANSLATE_TO_EN` | Translate non-English feeds | `True` |
| `SYNC_TO_MYSQL` | Load results into MySQL after the run | `True` |

## Output

```
sanctions_output/
├── latest/
│   ├── countries/<country>/row<N>_*.csv        # cleaned data
│   ├── countries/<country>/__metadata_row<N>.csv
│   ├── summary.csv / summary.json              # status per source
│   └── run.log
└── translation_cache.json
```

## Tech stack

`Python` · `lxml` · `pandas` · `requests` · `openpyxl` · `pdfplumber` · `SQLAlchemy` · `PyMySQL` · `MySQL` · `deep-translator`

## Limitations

- Scanned (image-only) PDFs need OCR, which is not enabled by default.
- Machine translation can be imperfect, so spot-check translated names.
- Column mapping must be maintained per source when a government changes its schema.

## Disclaimer

For educational and research use. Sanctions data here is not legal or compliance advice. Always verify against the official source, and respect each publisher's terms of use.

## Author

**Chandrakanth Reddy Bonthala**, data analyst based in Hyderabad, India. [GitHub](https://github.com/ChandrakanthReddyBonthala)
