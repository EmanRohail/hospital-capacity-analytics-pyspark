"""Find the dataset CSV files and load them into Spark."""
import glob
import os
import zipfile

from pyspark.sql import SparkSession

REQUIRED_COLUMNS = [
    "hospital_pk", "collection_week", "state", "hospital_name", "hospital_subtype",
    "all_adult_hospital_inpatient_beds_7_day_avg",
    "all_adult_hospital_inpatient_bed_occupied_7_day_avg",
]


def find_csv_files(data_path, extract_dir):
    """Accept a ZIP, a folder or a single CSV and return the CSV paths."""
    if data_path.lower().endswith(".zip"):
        with zipfile.ZipFile(data_path) as archive:
            archive.extractall(extract_dir)
        data_path = extract_dir

    if os.path.isdir(data_path):
        files = sorted(glob.glob(os.path.join(data_path, "**", "*.csv"), recursive=True))
    else:
        files = [data_path] if os.path.isfile(data_path) else []

    if not files:
        raise FileNotFoundError(f"No CSV files found in {data_path}")
    return files


def create_spark():
    return (SparkSession.builder
            .appName("HospitalCapacityManagement")
            .master("local[*]")
            .config("spark.sql.shuffle.partitions", "16")
            .getOrCreate())


def load_raw(spark, csv_files):
    raw = (spark.read.option("header", True)
           .option("inferSchema", True)
           .option("mode", "PERMISSIVE")
           .csv(csv_files))
    missing = [c for c in REQUIRED_COLUMNS if c not in raw.columns]
    if missing:
        raise ValueError(f"Required columns missing: {missing}")
    return raw
