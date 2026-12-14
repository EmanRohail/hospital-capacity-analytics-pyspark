# Hospital Capacity Management

Big data analysis of adult inpatient bed occupancy in US hospitals using **PySpark**.
It finds which hospitals run fullest, how long the pressure lasts, and which facilities to look at first.

Built as a group project for a university Big Data Analytics course.

## Research questions

1. Which hospitals and weeks have the highest occupancy?
2. How often and for how long is occupancy high?
3. Does pressure differ by hospital size or type?
4. Which facilities should be prioritized?

## Dataset

[COVID-19 Reported Patient Impact and Hospital Capacity by Facility](https://catalog.data.gov/dataset/covid-19-reported-patient-impact-and-hospital-capacity-by-facility) (US HHS).
The data is not included in this repository.

| | |
|---|---|
| Raw rows | 1,045,406 (128 columns, 13 CSV parts) |
| Valid facility-weeks | 863,647 |
| Facilities | 5,064 |
| Reporting weeks | 215 |

## Key findings

- **26.4%** of hospital-weeks were at or above 85% occupancy, and **4.0%** were at or above 100%.
- **3,649** facilities reached 85% at least once.
- Large hospitals (100+ beds) averaged **76.7%** occupancy, compared with 59.7% for medium and 55.8% for small.
- Long Term (**74.4%**) and Short Term (**70.0%**) hospitals were far busier than Critical Access (50.8%) and Children's (50.0%) hospitals.
- Some facilities stayed at or above 85% for **198 consecutive weeks**.

![National weekly occupancy](images/national_weekly_trend.png)

| Hospital size | Hospital type |
|---|---|
| ![By size](images/hospital_size.png) | ![By type](images/hospital_type.png) |

| Thresholds | Episode duration |
|---|---|
| ![Thresholds](images/threshold_analysis.png) | ![Episode duration](images/episode_duration.png) |

![Top hospitals](images/top_hospitals.png)

![Priority ranking](images/priority_ranking.png)

## Method

- **Occupancy rate** = occupied adult inpatient beds / staffed adult inpatient beds (7-day averages).
- HHS suppression codes are treated as missing values.
- Only rates between 0% and 150% are kept.
- A **high-occupancy episode** is a run of consecutive weeks at or above 85%.
- **Priority score** (0–100), for facilities with at least 26 reported weeks:
  40% mean occupancy + 35% share of weeks ≥85% + 25% longest episode, each as a percentile rank.

The priority score is a project-defined screening measure, not an official or clinical rating.

## Run it

Requires Python 3.10+ and Java 17 or newer.

```bash
pip install -r requirements.txt
python main.py --data path/to/Hospital_Data_Parts.zip
```

`--data` accepts a ZIP, a folder of CSV files or a single CSV. Tables and charts are saved to `outputs/`.

## Project structure

```
├── main.py               # runs the whole pipeline
├── src/
│   ├── data_loading.py   # find and read the CSV files
│   ├── cleaning.py       # cleaning and occupancy rate
│   ├── analysis.py       # the four research questions
│   └── visualization.py  # charts
├── images/               # charts shown above
└── requirements.txt
```

## Tools

Python · PySpark · pandas · Matplotlib · Seaborn
