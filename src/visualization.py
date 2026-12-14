"""Draw and save the seven charts."""
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import seaborn as sns

sns.set_theme(style="whitegrid")


def _save(output_dir, filename, title, xlabel, ylabel, rotation=0):
    plt.title(title)
    plt.xlabel(xlabel)
    plt.ylabel(ylabel)
    plt.xticks(rotation=rotation)
    plt.tight_layout()
    plt.savefig(os.path.join(output_dir, filename), dpi=180, bbox_inches="tight")
    plt.close()


def save_charts(output_dir, national, top10, size, types, thresholds, episodes, priority10):
    plt.figure(figsize=(12, 5))
    plt.plot(national["week"], national["mean_occupancy"], marker="o")
    _save(output_dir, "national_weekly_trend.png",
          "National Average Hospital Occupancy by Week",
          "Week", "Average Occupancy (%)", rotation=45)

    plt.figure(figsize=(12, 6))
    sns.barplot(data=top10, x="mean_occupancy", y="hospital_name")
    _save(output_dir, "top_hospitals.png",
          "Top 10 Hospitals by Mean Occupancy", "Mean Occupancy (%)", "Hospital")

    plt.figure(figsize=(9, 5))
    sns.barplot(data=size, x="size_group", y="mean_occupancy")
    _save(output_dir, "hospital_size.png",
          "Average Occupancy by Hospital Size",
          "Hospital Size", "Average Occupancy (%)", rotation=30)

    plt.figure(figsize=(10, 5))
    sns.barplot(data=types, x="hospital_subtype", y="mean_occupancy")
    _save(output_dir, "hospital_type.png",
          "Average Occupancy by Hospital Type",
          "Hospital Type", "Average Occupancy (%)", rotation=35)

    plt.figure(figsize=(9, 5))
    sns.barplot(data=thresholds, x="threshold_pct", y="share_valid_weeks_pct")
    _save(output_dir, "threshold_analysis.png",
          "Occupancy Threshold Analysis",
          "Occupancy Threshold (%)", "Share of Valid Weeks (%)")

    plt.figure(figsize=(9, 5))
    sns.histplot(data=episodes, x="duration_weeks", bins=15, kde=True)
    _save(output_dir, "episode_duration.png",
          "High Occupancy Episode Duration", "Duration (Weeks)", "Number of Episodes")

    plt.figure(figsize=(12, 6))
    sns.barplot(data=priority10, x="priority_score", y="hospital_name")
    _save(output_dir, "priority_ranking.png",
          "Top 10 Priority Facilities", "Priority Score", "Hospital")
