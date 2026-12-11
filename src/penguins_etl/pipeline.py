"""Palmer Penguins ETL pipeline.

Extract  -> read the raw penguins CSV.
Transform -> fix types, drop duplicates, reject rows with missing/invalid body
             mass, convert grams to kilograms, and summarise by species/island.
Load     -> write CSV files (and, optionally, a PostgreSQL database) plus run metrics.

Each stage is a separate function so it can be tested on its own.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path

import pandas as pd

logger = logging.getLogger("penguins_etl")

# Columns the raw file must contain. Extraction fails loudly if any are absent.
REQUIRED_COLUMNS = [
    "species",
    "island",
    "bill_length_mm",
    "bill_depth_mm",
    "flipper_length_mm",
    "body_mass_g",
    "sex",
    "year",
]
NUMERIC_COLUMNS = ["bill_length_mm", "bill_depth_mm", "flipper_length_mm", "body_mass_g"]
VALID_SEXES = {"male", "female"}

CLEAN_FILE = "penguins_clean.csv"
SUMMARY_FILE = "summary_by_species_island.csv"
REJECTED_FILE = "rejected_records.csv"
METRICS_FILE = "run_metrics.json"


@dataclass
class TransformResult:
    """Everything the transform stage produces."""

    clean: pd.DataFrame
    summary: pd.DataFrame
    rejected: pd.DataFrame
    duplicates_removed: int = 0


@dataclass
class RunMetrics:
    """Counts and timing recorded for one pipeline run."""

    records_read: int = 0
    duplicates_removed: int = 0
    records_rejected: int = 0
    records_written: int = 0
    summary_rows_written: int = 0
    database_loaded: bool = False
    elapsed_seconds: float = 0.0
    rejection_reasons: dict[str, int] = field(default_factory=dict)


# --------------------------------------------------------------------------- #
# Extract
# --------------------------------------------------------------------------- #
def extract(path: str | Path) -> pd.DataFrame:
    """Read the raw penguins CSV and check that every expected column exists.

    "NA" and empty strings are read as missing values. All columns are read as
    text so that the transform stage owns every type conversion.
    """
    path = Path(path)
    if not path.exists():
        raise FileNotFoundError(f"Input file not found: {path}")

    df = pd.read_csv(path, dtype=str, na_values=["NA", ""], keep_default_na=False)
    missing = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(f"Input file is missing required columns: {missing}")

    logger.info("Extracted %d records from %s", len(df), path)
    return df[REQUIRED_COLUMNS]


# --------------------------------------------------------------------------- #
# Transform
# --------------------------------------------------------------------------- #
def clean_types(df: pd.DataFrame) -> pd.DataFrame:
    """Trim text, normalise sex values, and convert measurements to numbers.

    Values that cannot be parsed as numbers (e.g. "abc") become NaN; an
    unknown sex value becomes missing rather than an invented category.
    """
    out = df.copy()
    for col in ["species", "island", "sex"]:
        out[col] = out[col].str.strip()
    out["sex"] = out["sex"].str.lower()
    out.loc[~out["sex"].isin(VALID_SEXES), "sex"] = pd.NA
    for col in NUMERIC_COLUMNS:
        out[col] = pd.to_numeric(out[col], errors="coerce")
    out["year"] = pd.to_numeric(out["year"], errors="coerce").astype("Int64")
    return out


def remove_duplicates(df: pd.DataFrame) -> tuple[pd.DataFrame, int]:
    """Drop exact duplicate rows. Returns the deduplicated frame and the count removed."""
    deduped = df.drop_duplicates().reset_index(drop=True)
    return deduped, len(df) - len(deduped)


def split_valid_invalid(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Separate usable rows from rejected ones.

    A row is rejected when species or island is missing, or when body mass is
    missing or not positive (the summary is about mass, so these rows cannot
    contribute). Rejected rows keep a `rejection_reason` column.
    """
    reason = pd.Series(pd.NA, index=df.index, dtype="object")
    reason[df["body_mass_g"] <= 0] = "non_positive_body_mass"
    reason[df["body_mass_g"].isna()] = "missing_body_mass"
    reason[df["island"].isna()] = "missing_island"
    reason[df["species"].isna()] = "missing_species"

    rejected = df[reason.notna()].assign(rejection_reason=reason[reason.notna()])
    valid = df[reason.isna()]
    return valid.reset_index(drop=True), rejected.reset_index(drop=True)


def add_body_mass_kg(df: pd.DataFrame) -> pd.DataFrame:
    """Add body_mass_kg = body_mass_g / 1000, rounded to 3 decimals."""
    return df.assign(body_mass_kg=(df["body_mass_g"] / 1000).round(3))


def summarize(df: pd.DataFrame) -> pd.DataFrame:
    """Average measurements per species and island.

    Missing bill/flipper values are ignored by the mean (pandas skips NaN),
    so one missing measurement does not discard the whole penguin.
    """
    summary = (
        df.groupby(["species", "island"], as_index=False)
        .agg(
            penguin_count=("body_mass_kg", "size"),
            avg_body_mass_kg=("body_mass_kg", "mean"),
            avg_flipper_length_mm=("flipper_length_mm", "mean"),
            avg_bill_length_mm=("bill_length_mm", "mean"),
        )
        .sort_values(["species", "island"])
        .reset_index(drop=True)
    )
    return summary.round({"avg_body_mass_kg": 3, "avg_flipper_length_mm": 1, "avg_bill_length_mm": 1})


def transform(raw: pd.DataFrame) -> TransformResult:
    """Run every transformation step in order."""
    typed = clean_types(raw)
    deduped, n_dupes = remove_duplicates(typed)
    valid, rejected = split_valid_invalid(deduped)
    clean = add_body_mass_kg(valid)
    summary = summarize(clean)
    logger.info(
        "Transformed: %d duplicates removed, %d rejected, %d clean, %d summary rows",
        n_dupes, len(rejected), len(clean), len(summary),
    )
    return TransformResult(clean=clean, summary=summary, rejected=rejected, duplicates_removed=n_dupes)


# --------------------------------------------------------------------------- #
# Load
# --------------------------------------------------------------------------- #
def load_files(result: TransformResult, output_dir: str | Path) -> dict[str, Path]:
    """Write the clean records, summary, and rejected rows as CSV files."""
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    paths = {
        "clean": output_dir / CLEAN_FILE,
        "summary": output_dir / SUMMARY_FILE,
        "rejected": output_dir / REJECTED_FILE,
    }
    result.clean.to_csv(paths["clean"], index=False)
    result.summary.to_csv(paths["summary"], index=False)
    result.rejected.to_csv(paths["rejected"], index=False)
    logger.info("Wrote output files to %s", output_dir.resolve())
    return paths


def database_url_from_env() -> str | None:
    """Build a SQLAlchemy URL from DB_* environment variables, or return None.

    DATABASE_URL wins if set. Otherwise DB_HOST, DB_USER, DB_PASSWORD and
    DB_NAME are required (DB_PORT defaults to 5432) and a PostgreSQL URL is built.
    """
    if os.getenv("DATABASE_URL"):
        return os.environ["DATABASE_URL"]
    host = os.getenv("DB_HOST")
    if not host:
        return None
    from urllib.parse import quote_plus

    user = os.environ["DB_USER"]
    password = quote_plus(os.environ["DB_PASSWORD"])
    name = os.environ["DB_NAME"]
    port = os.getenv("DB_PORT", "5432")
    return f"postgresql+psycopg://{user}:{password}@{host}:{port}/{name}"


def load_database(result: TransformResult, database_url: str, retries: int = 10) -> None:
    """Replace the penguins_clean and penguin_summary tables in a database.

    Retries the connection a few times because a database container may still
    be starting when the pipeline container begins.
    """
    from sqlalchemy import create_engine, text

    engine = create_engine(database_url)
    for attempt in range(1, retries + 1):
        try:
            with engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            break
        except Exception as exc:  # noqa: BLE001 - any connection error is retried
            if attempt == retries:
                raise
            logger.warning("Database not ready (attempt %d/%d): %s", attempt, retries, exc)
            time.sleep(3)

    with engine.begin() as conn:
        result.clean.to_sql("penguins_clean", conn, if_exists="replace", index=False)
        result.summary.to_sql("penguin_summary", conn, if_exists="replace", index=False)
    engine.dispose()
    logger.info("Loaded tables penguins_clean and penguin_summary into the database")


def write_metrics(metrics: RunMetrics, output_dir: str | Path) -> Path:
    """Save run metrics as JSON next to the other outputs."""
    path = Path(output_dir) / METRICS_FILE
    path.write_text(json.dumps(asdict(metrics), indent=2) + "\n")
    return path


# --------------------------------------------------------------------------- #
# Orchestration
# --------------------------------------------------------------------------- #
def run_pipeline(input_path: str | Path, output_dir: str | Path, database_url: str | None = None) -> RunMetrics:
    """Run extract -> transform -> load and return the run metrics."""
    start = time.perf_counter()
    raw = extract(input_path)
    result = transform(raw)
    load_files(result, output_dir)
    if database_url:
        load_database(result, database_url)

    metrics = RunMetrics(
        records_read=len(raw),
        duplicates_removed=result.duplicates_removed,
        records_rejected=len(result.rejected),
        records_written=len(result.clean),
        summary_rows_written=len(result.summary),
        database_loaded=bool(database_url),
        elapsed_seconds=round(time.perf_counter() - start, 4),
        rejection_reasons=result.rejected["rejection_reason"].value_counts().to_dict()
        if not result.rejected.empty
        else {},
    )
    write_metrics(metrics, output_dir)
    logger.info("Run metrics: %s", json.dumps(asdict(metrics)))
    return metrics


def main(argv: list[str] | None = None) -> None:
    """Command-line entry point."""
    parser = argparse.ArgumentParser(description="Palmer Penguins ETL pipeline")
    parser.add_argument("--input", default=os.getenv("INPUT_PATH", "data/penguins.csv"))
    parser.add_argument("--output-dir", default=os.getenv("OUTPUT_DIR", "output"))
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    run_pipeline(args.input, args.output_dir, database_url_from_env())


if __name__ == "__main__":
    main()
