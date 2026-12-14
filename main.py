"""Run the full analysis: python main.py --data Hospital_Data_Parts.zip"""
import argparse
import os
import tempfile

from src import analysis
from src.cleaning import clean_data
from src.data_loading import create_spark, find_csv_files, load_raw
from src.visualization import save_charts


def main():
    parser = argparse.ArgumentParser(description="Hospital capacity analysis with PySpark")
    parser.add_argument("--data", required=True, help="ZIP, folder or CSV file")
    parser.add_argument("--output", default="outputs", help="folder for tables and charts")
    args = parser.parse_args()
    os.makedirs(args.output, exist_ok=True)

    spark = create_spark()
    with tempfile.TemporaryDirectory() as tmp:
        csv_files = find_csv_files(args.data, tmp)
        print(f"CSV files found: {len(csv_files)}")

        valid = clean_data(load_raw(spark, csv_files)).cache()
        print(f"Valid occupancy rows: {valid.count():,}")

        summary = analysis.summarize_hospitals(valid)
        top = analysis.top_hospitals(summary)
        episodes = analysis.high_occupancy_episodes(valid).cache()
        priority = analysis.priority_ranking(summary, episodes)

        tables = {
            "national_weekly_trend": analysis.national_trend(valid).toPandas(),
            "top_hospitals": top.toPandas(),
            "priority_facilities": priority.toPandas(),
            "high_occupancy_episodes": episodes.toPandas(),
            "hospital_size_comparison": analysis.size_comparison(valid),
            "hospital_type_comparison": analysis.type_comparison(valid),
            "threshold_analysis": analysis.threshold_analysis(valid),
        }
        for name, table in tables.items():
            table.to_csv(os.path.join(args.output, f"{name}.csv"), index=False)

        save_charts(
            args.output,
            national=tables["national_weekly_trend"],
            top10=tables["top_hospitals"].head(10),
            size=tables["hospital_size_comparison"],
            types=tables["hospital_type_comparison"],
            thresholds=tables["threshold_analysis"],
            episodes=tables["high_occupancy_episodes"],
            priority10=tables["priority_facilities"].head(10),
        )

    spark.stop()
    print(f"Saved {len(tables)} tables and 7 charts to {args.output}/")


if __name__ == "__main__":
    main()
