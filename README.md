# Palmer Penguins ETL Pipeline (Dockerized)

A small, containerized ETL pipeline. It reads the Palmer Penguins CSV, cleans it,
converts body mass from grams to kilograms, and saves the average body mass,
flipper length and bill length for each **species × island**. The results go to
CSV files in a host folder that is mounted into the container, so they are still
there after the container exits. As an option, the results can also be loaded
into PostgreSQL.

## Architecture

![Architecture diagram](assets/architecture.svg)

| Stage | Function(s) in `src/penguins_etl/pipeline.py` | What it does |
|---|---|---|
| Extract | `extract()` | Reads `data/penguins.csv` as text, treats `NA` and blanks as missing, and checks that all 8 required columns are present. |
| Transform | `clean_types()`, `remove_duplicates()`, `split_valid_invalid()`, `add_body_mass_kg()`, `summarize()` | Converts measurements to numbers (bad values become missing), trims and normalizes `sex`, drops exact duplicate rows, rejects rows with a missing or non-positive body mass (giving a reason for each), adds `body_mass_kg`, and averages by species and island. Missing bill or flipper values are skipped in the averages; the penguin is not dropped. |
| Load | `load_files()`, `load_database()`, `write_metrics()` | Writes three CSVs and `run_metrics.json` to the output folder. If DB settings are present, it also replaces the tables `penguins_clean` and `penguin_summary` in PostgreSQL. |

`run_pipeline()` runs the three stages in order, and `main()` is the command-line entry point (`penguins-etl`).

## Data source

* **Palmer Penguins**: 344 penguins from 3 islands in the Palmer Archipelago, Antarctica.
  Downloaded from <https://raw.githubusercontent.com/allisonhorst/palmerpenguins/main/inst/extdata/penguins.csv>
  (dataset page: <https://allisonhorst.github.io/palmerpenguins/>).
* Data were collected by Dr. Kristen Gorman and the Palmer Station LTER. Cite as: Horst AM, Hill AP, Gorman KB (2020).
  *palmerpenguins: Palmer Archipelago (Antarctica) penguin data.* R package. doi:10.5281/zenodo.3960218. License: CC0.
* The full file is small, so it is bundled as the fixed sample: `data/penguins.csv`.
  Two of its rows have no measurements, and 11 have no recorded sex.

## Requirements

Only **Docker** is needed. Python and the dependencies are installed inside the image
(`pyproject.toml` + `uv.lock`, installed with `uv sync --frozen`).

## Build

```bash
docker build -t penguins-etl:1.0.0 .
```

## Run the full pipeline on the sample data (one command)

macOS / Linux:

```bash
docker run --rm -v "$(pwd)/output:/app/output" penguins-etl:1.0.0
```

Windows PowerShell:

```bash
docker run --rm -v "${PWD}/output:/app/output" penguins-etl:1.0.0
```

To run it on a different file, mount a data folder and pass `--input`:

```bash
docker run --rm -v "$(pwd)/data:/app/data" -v "$(pwd)/output:/app/output" penguins-etl:1.0.0 penguins-etl --input data/penguins.csv --output-dir output
```

## Run the automated tests inside the container

```bash
docker run --rm penguins-etl:1.0.0 pytest -v
```

pytest reports each test as PASSED or FAILED and exits with a non-zero status if any test fails.

## Output location

All results are written to **`./output/`** on the host (mounted as `/app/output` in the container):

| File | Contents |
|---|---|
| `summary_by_species_island.csv` | One row per species × island: `penguin_count`, `avg_body_mass_kg`, `avg_flipper_length_mm`, `avg_bill_length_mm` |
| `penguins_clean.csv` | Every accepted penguin with correct types and the new `body_mass_kg` column |
| `rejected_records.csv` | Rejected rows plus `rejection_reason` |
| `run_metrics.json` | Records read, duplicates removed, rejected, written, and elapsed seconds |

Example results from the sample run are committed in [`expected_output/`](expected_output/).
`summary_by_species_island.csv`:

| species | island | penguin_count | avg_body_mass_kg | avg_flipper_length_mm | avg_bill_length_mm |
|---|---|---|---|---|---|
| Adelie | Biscoe | 44 | 3.71 | 188.8 | 39.0 |
| Adelie | Dream | 56 | 3.688 | 189.7 | 38.5 |
| Adelie | Torgersen | 51 | 3.706 | 191.2 | 39.0 |
| Chinstrap | Dream | 68 | 3.733 | 195.8 | 48.8 |
| Gentoo | Biscoe | 123 | 5.076 | 217.2 | 47.5 |

## Tests

`tests/test_pipeline.py` has 9 tests. They use the fixed fixture `tests/fixtures/sample_penguins.csv`
(8 rows: one duplicate, one `NA` row, one `abc` mass, one negative mass, one missing flipper, one `" FEMALE "`).
The expected result is in `tests/fixtures/expected_summary.csv`.

| Required case | Test(s) |
|---|---|
| Extraction | `test_extract_reads_all_records_and_expected_fields`, `test_extract_missing_column_raises_clear_error` |
| Transformation | `test_transformations_produce_correct_values`, `test_remove_duplicates_counts_removed_rows` |
| Invalid / missing data | `test_invalid_and_missing_body_mass_are_rejected_with_reason`, `test_unknown_sex_becomes_missing` |
| Loading | `test_load_files_writes_expected_fields_and_values`, `test_load_database_writes_tables` |
| Complete pipeline | `test_complete_pipeline_produces_expected_output_and_metrics` |

## Configuration

The default run needs no configuration. Optional environment variables:

| Variable | Default | Purpose |
|---|---|---|
| `INPUT_PATH` | `data/penguins.csv` | Input CSV (same as `--input`) |
| `OUTPUT_DIR` | `output` | Output folder (same as `--output-dir`) |
| `DB_HOST`, `DB_PORT`, `DB_NAME`, `DB_USER`, `DB_PASSWORD` | unset | If `DB_HOST` is set, the results are also loaded into PostgreSQL |
| `DATABASE_URL` | unset | Full SQLAlchemy URL; takes priority over the `DB_*` variables |

See [`.env.example`](.env.example). Never commit your real `.env`.

---

## Extra credit

### 1. Run metrics (+5)
Every run logs and saves `output/run_metrics.json`, for example:

```json
{
  "records_read": 344,
  "duplicates_removed": 0,
  "records_rejected": 2,
  "records_written": 342,
  "summary_rows_written": 5,
  "database_loaded": true,
  "elapsed_seconds": 0.4337,
  "rejection_reasons": {"missing_body_mass": 2}
}
```

### 2. Load into a database: PostgreSQL (+5)
Database credentials come from environment variables (`.env`, based on `.env.example`).
`docker-compose.yml` starts PostgreSQL 16 and the pipeline container together:

```bash
cp .env.example .env
```

```bash
docker compose up --build --abort-on-container-exit --exit-code-from etl
```

Check the tables (start the database again, then query it):

```bash
docker compose up -d postgres
```

```bash
docker compose exec postgres psql -U etl_user -d penguins -c "SELECT * FROM penguin_summary;"
```

```bash
docker compose down
```

Output from a real run is saved in [`evidence/compose_postgres_run.txt`](evidence/compose_postgres_run.txt).
It shows 5 summary rows and 342 clean rows in PostgreSQL.

### 3. Published image on GitHub Container Registry (+5)
`.github/workflows/publish.yml` builds the image, runs the tests inside it, and pushes it
(for amd64 and arm64) to `ghcr.io/<owner>/<repo>` whenever a version tag is pushed:

```bash
git tag v1.0.0
```

```bash
git push origin v1.0.0
```

After the workflow finishes, set the package visibility to **Public** (GitHub → Packages → penguins-etl → Package settings).
Then anyone can run it without building:

```bash
docker run --rm -v "$(pwd)/output:/app/output" ghcr.io/<github-username>/penguins-etl:1.0.0
```

### 4. Cloud execution (optional; the extra-credit total is capped at 15)
On an EC2 instance with Docker installed:

```bash
docker run --rm -v "$HOME/output:/app/output" ghcr.io/<github-username>/penguins-etl:1.0.0 && cat ~/output/run_metrics.json
```

## Project layout

```
.
├── Dockerfile, docker-compose.yml, pyproject.toml, uv.lock, .env.example
├── src/penguins_etl/pipeline.py   # extract / transform / load functions
├── data/penguins.csv              # bundled sample input
├── tests/                         # pytest tests + fixtures
├── expected_output/               # results of the sample run
├── evidence/                      # PostgreSQL run log
├── assets/architecture.svg        # architecture diagram
└── output/                        # created by the run (git-ignored)
```

## Credits

* Data: Horst, Hill & Gorman, *palmerpenguins* (CC0); collected by Dr. Kristen Gorman and the Palmer Station LTER.
* Tools: pandas, SQLAlchemy, psycopg, pytest, uv, Docker, PostgreSQL.
* Code: Ruby Xiao, written with help from Claude (Anthropic). Licensed MIT (see `LICENSE`).
