"""Offline integration tests with a deterministic synthetic source."""
from pathlib import Path
import pandas as pd
import pytest
from src.generator import generate_data
from src.transformation.transform import (
    create_spark_session, read_bronze, standardize_schema, validate_basic_quality,
    deduplicate_url, build_basic_quarantine, reconcile_data, F,
)


@pytest.fixture(scope="module")
def spark():
    session = create_spark_session()
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def test_three_batches(spark, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    Path("data/source").mkdir(parents=True)
    source = {"url": ["source"], "shares": [100], "global_sentiment_polarity": [0.2],
              "n_tokens_content": [100], "num_imgs": [2], "is_weekend": [0]}
    for day in ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday"):
        source["weekday_is_" + day] = [int(day == "monday")]
    for channel in ("lifestyle", "entertainment", "bus", "socmed", "tech", "world"):
        source["data_channel_is_" + channel] = [int(channel == "tech")]
    for i in range(61-len(source)):
        source["fixture_" + str(i)] = [0]
    pd.DataFrame(source).to_csv("data/source/popularity.csv", index=False)
    silver_paths = []
    quarantine_paths = []
    for i, batch in enumerate(("20260101", "20260102", "20260103")):
        generate_data.generate_batch(batch, 1000, 42+i)
        bronze = standardize_schema(read_bronze(spark, str(tmp_path / f"data/generated/batch_{batch}.csv"))).cache()
        clean, duplicates = deduplicate_url(validate_basic_quality(bronze))
        clean = clean.cache()
        quarantine = build_basic_quarantine(bronze).unionByName(
            duplicates.withColumn("error_reason", F.lit("DUPLICATE_URL"))).cache()
        reconcile_data(bronze, clean, quarantine)
        assert clean.count() == 980 and quarantine.count() == 20
        sp, qp = str(tmp_path / f"silver/{batch}"), str(tmp_path / f"quarantine/{batch}")
        clean.write.mode("overwrite").parquet(sp)
        quarantine.write.mode("overwrite").parquet(qp)
        silver_paths.append(sp)
        quarantine_paths.append(qp)
        bronze.unpersist(); clean.unpersist(); quarantine.unpersist()
    silver = spark.read.parquet(*silver_paths)
    assert silver.count() == silver.select("url").distinct().count() == 2940
    assert spark.read.parquet(*quarantine_paths).count() == 60


def test_extended_rules(spark):
    row = {"url": "", "shares": 100, "global_sentiment_polarity": 0.1, "num_imgs": -1,
           "is_weekend": 1, "data_channel_is_tech": 1, "data_channel_is_world": 1}
    row.update({"weekday_is_" + day: int(day == "monday") for day in
        ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday")})
    df = spark.createDataFrame([row])
    assert validate_basic_quality(df).count() == 0
    assert set(build_basic_quarantine(df).first().error_reason.split("|")) == {
        "INVALID_URL", "INVALID_WEEKEND", "INVALID_CHANNEL", "INVALID_COUNT"}
