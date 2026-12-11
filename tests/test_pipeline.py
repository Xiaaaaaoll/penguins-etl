"""Automated tests for the penguins ETL pipeline.

The fixture tests/fixtures/sample_penguins.csv has 8 rows:
  * row 2 is an exact duplicate of row 1
  * row 3 has sex " FEMALE " (should normalise to "female")
  * row 4 has every measurement "NA"           -> rejected (missing_body_mass)
  * row 6 has body_mass_g "abc"                -> rejected (missing_body_mass)
  * row 7 is missing only flipper_length_mm    -> kept
  * row 8 has body_mass_g -100                 -> rejected (non_positive_body_mass)
So: 8 read, 1 duplicate removed, 3 rejected, 4 clean rows, 2 summary rows.
"""

import json
from pathlib import Path

import pandas as pd
import pytest
from sqlalchemy import create_engine

from penguins_etl.pipeline import (
    REQUIRED_COLUMNS,
    add_body_mass_kg,
    clean_types,
    extract,
    load_database,
    load_files,
    remove_duplicates,
    run_pipeline,
    split_valid_invalid,
    transform,
)

FIXTURES = Path(__file__).parent / "fixtures"
SAMPLE = FIXTURES / "sample_penguins.csv"
EXPECTED_SUMMARY = FIXTURES / "expected_summary.csv"


# 1. Extraction ------------------------------------------------------------- #
def test_extract_reads_all_records_and_expected_fields():
    """Known 8-row input -> 8 records with exactly the required columns; "NA" is missing."""
    df = extract(SAMPLE)
    assert len(df) == 8
    assert list(df.columns) == REQUIRED_COLUMNS
    assert df.loc[0, "species"] == "Adelie"
    assert df.loc[0, "body_mass_g"] == "3750"  # still text: transform owns typing
    assert pd.isna(df.loc[3, "body_mass_g"])


def test_extract_missing_column_raises_clear_error(tmp_path):
    """A file without body_mass_g is refused with a message naming the column."""
    bad = tmp_path / "bad.csv"
    bad.write_text("species,island\nAdelie,Dream\n")
    with pytest.raises(ValueError, match="body_mass_g"):
        extract(bad)


# 2. Transformation --------------------------------------------------------- #
def test_transformations_produce_correct_values():
    """Types are converted, duplicates dropped, grams -> kg, and the summary matches."""
    result = transform(extract(SAMPLE))

    assert result.duplicates_removed == 1
    assert len(result.clean) == 4
    assert result.clean["body_mass_g"].dtype == "float64"

    first = result.clean.iloc[0]
    assert first["body_mass_kg"] == 3.75  # 3750 g -> 3.75 kg
    assert result.clean.iloc[1]["sex"] == "female"  # " FEMALE " normalised

    expected = pd.read_csv(EXPECTED_SUMMARY)
    pd.testing.assert_frame_equal(result.summary, expected, check_dtype=False)


def test_remove_duplicates_counts_removed_rows():
    """Two identical rows plus one distinct row -> 2 rows kept, 1 removed."""
    df = pd.DataFrame({"a": [1, 1, 2], "b": ["x", "x", "y"]})
    deduped, removed = remove_duplicates(df)
    assert removed == 1
    assert deduped["a"].tolist() == [1, 2]


# 3. Invalid or missing data ------------------------------------------------ #
def test_invalid_and_missing_body_mass_are_rejected_with_reason():
    """'NA', 'abc' and -100 body masses are rejected; a missing flipper alone is kept."""
    typed, _ = remove_duplicates(clean_types(extract(SAMPLE)))
    valid, rejected = split_valid_invalid(typed)

    assert len(rejected) == 3
    assert rejected["rejection_reason"].tolist() == [
        "missing_body_mass",      # NA
        "missing_body_mass",      # "abc" could not be parsed
        "non_positive_body_mass", # -100
    ]
    # Gentoo with missing flipper length is still a valid record.
    assert ((valid["body_mass_g"] == 5700) & valid["flipper_length_mm"].isna()).any()


def test_unknown_sex_becomes_missing():
    """An unrecognised sex value such as '.' is set to missing, not kept as a category."""
    raw = pd.DataFrame([{c: "1" for c in REQUIRED_COLUMNS} | {"species": "Adelie", "island": "Dream", "sex": "."}])
    assert pd.isna(clean_types(raw).loc[0, "sex"])


# 4. Loading ---------------------------------------------------------------- #
def test_load_files_writes_expected_fields_and_values(tmp_path):
    """Saved CSVs exist and contain the expected columns and values."""
    result = transform(extract(SAMPLE))
    paths = load_files(result, tmp_path)

    summary = pd.read_csv(paths["summary"])
    assert list(summary.columns) == [
        "species", "island", "penguin_count",
        "avg_body_mass_kg", "avg_flipper_length_mm", "avg_bill_length_mm",
    ]
    gentoo = summary[summary["species"] == "Gentoo"].iloc[0]
    assert gentoo["avg_body_mass_kg"] == 5.1

    clean = pd.read_csv(paths["clean"])
    assert "body_mass_kg" in clean.columns and len(clean) == 4
    assert len(pd.read_csv(paths["rejected"])) == 3


def test_load_database_writes_tables(tmp_path):
    """Database load (SQLite stands in for PostgreSQL) creates both tables with the right rows."""
    url = f"sqlite:///{tmp_path / 'penguins.db'}"
    load_database(transform(extract(SAMPLE)), url, retries=1)

    engine = create_engine(url)
    summary = pd.read_sql("SELECT * FROM penguin_summary ORDER BY species", engine)
    clean_count = pd.read_sql("SELECT COUNT(*) AS n FROM penguins_clean", engine)["n"][0]
    engine.dispose()
    assert summary["species"].tolist() == ["Adelie", "Gentoo"]
    assert summary["avg_body_mass_kg"].tolist() == [3.5, 5.1]
    assert clean_count == 4


# 5. Complete pipeline ------------------------------------------------------ #
def test_complete_pipeline_produces_expected_output_and_metrics(tmp_path):
    """Extract -> transform -> load on the fixture yields the expected summary and metrics."""
    metrics = run_pipeline(SAMPLE, tmp_path)

    actual = pd.read_csv(tmp_path / "summary_by_species_island.csv")
    expected = pd.read_csv(EXPECTED_SUMMARY)
    pd.testing.assert_frame_equal(actual, expected)

    assert metrics.records_read == 8
    assert metrics.duplicates_removed == 1
    assert metrics.records_rejected == 3
    assert metrics.records_written == 4
    assert metrics.rejection_reasons == {"missing_body_mass": 2, "non_positive_body_mass": 1}

    saved = json.loads((tmp_path / "run_metrics.json").read_text())
    assert saved["records_written"] == 4
    assert saved["elapsed_seconds"] >= 0
