# ⚡ Electricity Consumption Forecasting with Apache Spark

![Python](https://img.shields.io/badge/Python-3.9--3.12-blue?logo=python&logoColor=white)
![Spark](https://img.shields.io/badge/Apache%20Spark-3.5.9-E25A1C?logo=apachespark&logoColor=white)
![MLlib](https://img.shields.io/badge/Spark%20MLlib-Linear%20Regression-orange)
![Tests](https://img.shields.io/badge/tests-24%20passing-brightgreen)
![Power BI](https://img.shields.io/badge/Power%20BI-ready%20exports-F2C811?logo=powerbi&logoColor=black)

An end-to-end, reproducible pipeline that forecasts **next-hour electricity demand** for Tetouan City, Morocco, using **PySpark** and **Spark MLlib**. It covers data-quality checks, hourly aggregation, leak-free time-series features, a Linear Regression model benchmarked against a persistence baseline, publication-quality charts, and Power BI-ready datasets.

![Actual vs predicted demand on the test period](outputs/graphs/01_actual_vs_predicted_test_period.png)

---

## 📌 Highlights

| Metric (held-out test set, 1,743 hours) | Persistence baseline | **Linear Regression** |
|---|---|---|
| RMSE | 5,497.11 | **2,350.31** |
| MAE | 4,036.40 | **1,748.62** |
| R² | 0.8455 | **0.9718** |
| MAPE | 6.23 % | **2.78 %** |

The model cuts forecast error by **more than half** (RMSE −57.2 %, MAE −56.7 %) compared with simply repeating the previous hour's demand. Every number in this README comes from `outputs/metrics/model_metrics.json`, produced by running the pipeline on the real UCI dataset.

---

## 📖 Table of Contents

1. [Problem Statement](#-problem-statement)
2. [Dataset](#-dataset)
3. [Tech Stack](#-tech-stack)
4. [Pipeline Architecture](#-pipeline-architecture)
5. [Project Structure](#-project-structure)
6. [Getting Started](#-getting-started)
7. [Methodology](#-methodology)
8. [Results](#-results)
9. [Visualizations](#-visualizations)
10. [Power BI Dashboard](#-power-bi-dashboard)
11. [Testing](#-testing)
12. [Limitations](#-limitations)
13. [Future Work](#-future-work)
14. [Acknowledgements](#-acknowledgements)

---

## 🎯 Problem Statement

Electric utilities rely on short-term load forecasts to schedule generation and keep the grid stable. Given historical demand, calendar information and weather readings, this project predicts the **combined demand of three distribution zones for the next hour**.

---

## 📊 Dataset

**Power Consumption of Tetouan City** from the [UCI Machine Learning Repository](https://archive.ics.uci.edu/dataset/849/power+consumption+of+tetouan+city).

| Property | Value |
|---|---|
| Rows | 52,416 |
| Columns | 9 (timestamp, temperature, humidity, wind speed, general diffuse flows, diffuse flows, zone 1–3 consumption) |
| Sampling | Every 10 minutes |
| Period | 2017-01-01 00:00 → 2017-12-30 23:50 |
| License | CC BY 4.0 (confirm on the UCI page before redistributing) |

> The raw CSV is **not committed** to the repository. See [Dataset setup](#3-add-the-dataset) below.

---

## 🛠 Tech Stack

| Purpose | Tools |
|---|---|
| Distributed processing | Apache Spark 3.5.9 (PySpark, Spark SQL) |
| Machine learning | Spark MLlib (`VectorAssembler`, `LinearRegression`, `RegressionEvaluator`) |
| Small-result handling | Pandas, NumPy |
| Visualization | Matplotlib |
| Testing | Pytest |
| Reporting | Power BI Desktop |

---

## 🏗 Pipeline Architecture

```mermaid
flowchart LR
    A[UCI CSV<br/>data/raw] --> B[load_data<br/>schema + timestamp parsing]
    B --> C[explore_data<br/>EDA report]
    B --> D[clean_data<br/>quality rules + gap detection]
    D --> E[Hourly aggregation]
    E --> F[feature_engineering<br/>calendar, lags, rolling]
    F --> G[Chronological split<br/>80 / 20]
    G --> H[train_model<br/>Linear Regression]
    G --> I[Persistence baseline<br/>lag_1]
    H --> J[evaluate_model<br/>RMSE / MAE / R²]
    I --> J
    J --> K[visualize_results<br/>outputs/graphs]
    J --> L[export_powerbi<br/>powerbi/data]
```

The pipeline runs as 13 stages. Each stage is timed and logged, and any failure stops the run with a descriptive error.

---

## 📁 Project Structure

```
Electricity-Consumption-Forecasting/
├── data/
│   ├── raw/                    # place the UCI CSV here (git-ignored)
│   └── processed/              # generated cleaned, hourly and feature datasets
├── src/
│   ├── config.py               # paths, column mappings, features, plausibility rules
│   ├── spark_session.py        # Spark session factory (UTC timezone, env-based tuning)
│   ├── load_data.py            # schema validation, timestamp parsing, optional download
│   ├── explore_data.py         # exploratory data analysis report
│   ├── clean_data.py           # quality rules, gap detection, hourly aggregation
│   ├── feature_engineering.py  # calendar, weather, lag & rolling features + chronological split
│   ├── train_model.py          # Spark ML pipeline, coefficients, encoding comparison
│   ├── evaluate_model.py       # metrics, baseline, MLlib cross-check, reports
│   ├── visualize_results.py    # 11 Matplotlib charts
│   ├── export_powerbi.py       # Power BI-ready CSV exports
│   ├── utils.py                # logging and file-writing helpers
│   └── main.py                 # pipeline entry point
├── tests/                      # unit tests for cleaning, features and evaluation
├── outputs/
│   ├── graphs/                 # PNG charts
│   ├── metrics/                # model_metrics.json, coefficients
│   ├── predictions/            # test-set predictions
│   └── reports/                # data-quality, exploration & evaluation reports
├── powerbi/                    # dashboard guide, DAX measures, exported data
├── requirements.txt
├── pytest.ini
├── .env.example
└── README.md
```

---

## 🚀 Getting Started

### Prerequisites

- **Python** 3.9 – 3.12
- **Java JDK** 17 recommended (Spark 3.5.x also supports 8, 11 and 21)

### 1. Clone the repository

```bash
git clone https://github.com/<your-username>/Electricity-Consumption-Forecasting.git
cd Electricity-Consumption-Forecasting
```

### 2. Create a virtual environment and install dependencies

**Linux / macOS**
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
```

**Windows (Command Prompt)**
```bat
py -3.12 -m venv .venv
.venv\Scripts\activate.bat
python -m pip install --upgrade pip
pip install -r requirements.txt
```

**Windows (PowerShell)**
```powershell
py -3.12 -m venv .venv
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass   # only if activation is blocked
.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
```

Confirm Java is available with `java -version`. If it isn't found, set `JAVA_HOME` to your JDK folder.

### 3. Add the dataset

Download the zip from the [UCI dataset page](https://archive.ics.uci.edu/dataset/849/power+consumption+of+tetouan+city) and extract `Tetuan City power consumption.csv` into `data/raw/`.

Alternatively, if you have internet access:

```bash
python -m src.load_data --download
```

The pipeline checks for the file before starting Spark and prints these instructions if it's missing. It never substitutes synthetic data.

### 4. Run the pipeline

```bash
python -m src.main
```

To use a CSV stored elsewhere:

```bash
python -m src.main --input "path/to/Tetuan City power consumption.csv"
```

A full run takes about 2 minutes on a small machine, mostly Spark start-up. Exit codes are `0` for success, `1` for a pipeline error and `2` if the dataset is not found.

### Configuration (optional)

Settings are read from environment variables (see `.env.example`):

| Variable | Default | Description |
|---|---|---|
| `SPARK_MASTER` | `local[*]` | Spark master URL |
| `SPARK_DRIVER_MEMORY` | `2g` | Driver memory |
| `SPARK_LOG_LEVEL` | `ERROR` | Spark log verbosity |
| `SPARK_SHUFFLE_PARTITIONS` | `4` | Shuffle partitions |
| `HADOOP_HOME` | — | Windows only; needed with `winutils.exe` to save the MLlib model |

> **Windows note:** without `winutils.exe`, the pipeline still completes. Only the model save is skipped, and this is recorded in `model_metrics.json`.

---

## 🔬 Methodology

### Data cleaning

| Issue | Policy |
|---|---|
| Invalid timestamps | Row removed and counted |
| Unparseable or non-finite numbers | Set to NULL and counted; row kept |
| Implausible values (e.g. negative consumption, humidity outside 0–100) | Set to NULL and counted |
| Statistical extremes (> 3 × IQR) | Reported only, never removed |
| Duplicate timestamps | Collapsed to one row (mean); conflicts counted |
| Missing 10-minute intervals | Detected and listed; **never imputed** |
| Hourly completeness | An hour counts only with all 6 readings |

On the real UCI file, the data turned out to be very clean: 0 invalid timestamps, 0 duplicates, 0 gaps and 0 missing values, producing 8,736 complete hourly records. The only flag was 20 extreme zone-3 readings, which were reported but kept. The cleaning logic is still validated on deliberately broken data in the unit tests.

### Target variable

```
total_power_consumption = mean(Zone 1) + mean(Zone 2) + mean(Zone 3)   # per hour
```

This is the combined average power demand in the dataset's own (undocumented) units. It is **not** energy in kWh.

### Feature engineering

- **Calendar:** hour, day of week, day of month, month, weekend flag, plus sine/cosine encodings
- **Weather:** temperature, humidity, wind speed, general diffuse flows, diffuse flows (hourly means)
- **History:** `lag_1`, `lag_24`, plus optional `lag_168` and `rolling_mean_24`

To prevent data leakage, lags are matched by timestamp (a missing hour yields NULL instead of an unrelated value), the rolling mean uses only the previous 24 hours, and the train/test split is strictly chronological.

### Model

A Spark ML `Pipeline` of `VectorAssembler` → `LinearRegression` (closed-form normal-equation solver, so results are deterministic).

**Features used:** `hour`, `day_of_week`, `month`, `temperature`, `humidity`, `wind_speed`, `general_diffuse_flows`, `diffuse_flows`, `lag_1`, `lag_24`

**Chronological split (80 / 20):**

| Set | Hours | Period |
|---|---|---|
| Train | 6,969 | 2017-01-02 00:00 → 2017-10-19 08:00 |
| Test | 1,743 | 2017-10-19 09:00 → 2017-12-30 23:00 |

The first 24 hours were dropped because `lag_24` is unavailable for them.

Raw and cyclical (sine/cosine) calendar features were compared on a validation slice **inside the training period** so the test set stayed untouched. The difference was negligible (RMSE −0.10 %), so the simpler raw features were kept.

### Baseline

The **persistence baseline** predicts each hour using the previous hour's actual demand. Since electricity demand is strongly autocorrelated, this is a meaningful bar that any useful model must beat.

---

## 📈 Results

### Model performance

| Model | RMSE | MAE | R² | MAPE | Bias |
|---|---|---|---|---|---|
| Persistence baseline | 5,497.11 | 4,036.40 | 0.8455 | 6.23 % | −5.88 |
| **Linear Regression** | **2,350.31** | **1,748.62** | **0.9718** | **2.78 %** | −221.65 |

Training metrics (RMSE 2,739.71, R² 0.9750) are close to test metrics, showing no sign of overfitting. All metrics are computed with Spark SQL and cross-checked against MLlib's `RegressionEvaluator` on every run; the pipeline aborts if they disagree.

### Most influential coefficients

| Feature | Coefficient | Interpretation |
|---|---|---|
| `lag_24` | +0.797 | Demand closely repeats the same hour of the previous day (dominant predictor) |
| `lag_1` | +0.181 | Smaller short-term persistence effect |
| `day_of_week` | −703.2 | Demand declines through the week, capturing the weekend dip |
| `hour` | +51.8 | Linear approximation of the daily cycle |
| `temperature` | +35.1 | +1 °C ≈ +35 units, all else equal |

### Key findings

- Demand follows a strong daily cycle, lowest around **06:00** and peaking around **20:00**.
- Weekends show lower demand, with **Sunday** the lowest day.
- **Zone 1** is the largest consumer, followed by Zone 2 and Zone 3.
- Temperature has a moderate positive relationship with demand (hourly Pearson r = 0.49).
- The model relies most on yesterday's demand at the same hour.

Full details are in `outputs/reports/evaluation_report.md`.

---

## 🖼 Visualizations

| | |
|---|---|
| ![Actual vs predicted](outputs/graphs/01_actual_vs_predicted_test_period.png) | ![Representative 24 hours](outputs/graphs/02_representative_24h.png) |
| ![Hourly demand over time](outputs/graphs/03_hourly_demand_over_time.png) | ![Average demand by hour](outputs/graphs/04_avg_demand_by_hour.png) |
| ![Average demand by weekday](outputs/graphs/05_avg_demand_by_day_of_week.png) | ![Temperature vs demand](outputs/graphs/06_temperature_vs_demand.png) |
| ![Residual distribution](outputs/graphs/07_residual_distribution.png) | ![Actual vs predicted scatter](outputs/graphs/08_actual_vs_predicted_scatter.png) |
| ![Baseline vs Linear Regression](outputs/graphs/09_baseline_vs_linear_regression.png) | ![Zone comparison](outputs/graphs/10_zone_demand_comparison.png) |
| ![Demand distribution](outputs/graphs/11_demand_distribution.png) | |

---

## 📊 Power BI Dashboard

The pipeline exports dashboard-ready CSVs to `powerbi/data/`:

| File | Contents |
|---|---|
| `hourly_electricity.csv` | 8,736 hourly records |
| `test_predictions.csv` | 1,743 actual vs. predicted values |
| `model_metrics.csv` | Model comparison metrics |
| `data_quality_summary.csv` | Data-quality checks |
| `missing_values_by_column.csv` | Null counts per column |
| `missing_intervals.csv` | Detected time gaps |

Build instructions are in `powerbi/README.md`, DAX measures in `powerbi/dax_measures.md`, and the layout in `powerbi/dashboard_design.md`.

> A `.pbix` file is not included; the dashboard needs to be assembled in Power BI Desktop using the guide. Reference values are provided to verify your build.

---

## ✅ Testing

The project has **24 unit tests** covering data cleaning, feature engineering and evaluation. They start a local Spark session and take about a minute.

```bash
python -m pytest
```

`test_real_exported_predictions_are_valid` runs only after the pipeline has generated `powerbi/data/test_predictions.csv`.

---

## ⚠️ Limitations

- **Only one year of data (2017),** so yearly seasonality can't be validated. The test period includes November and December, which the model never saw during training.
- **One-step-ahead forecasting** uses actual previous-hour values; multi-step forecasts would be less accurate.
- **Linear Regression** only approximates the non-linear daily shape; the evening ramp (around 17:00) is systematically under-predicted.
- **Seasonal-naive baseline** (same hour yesterday) was not evaluated and could be a stronger benchmark given how important `lag_24` is.
- **Units** for consumption, wind speed and diffuse flows aren't documented in the source data.

---

## 🔮 Future Work

- Compare against seasonal-naive and tree-based / gradient-boosted models
- Try one-hot or cyclical hour encodings to capture the daily shape
- Add public holiday and Ramadan calendars
- Extend to day-ahead (multi-step) forecasting using weather forecasts
- Use time-series cross-validation and add prediction intervals
- Incorporate data from additional years

---

## 🙏 Acknowledgements

Dataset: **Power Consumption of Tetouan City**, UCI Machine Learning Repository.

Salam, A. and El Hibaoui, A. (2018). *Comparison of Machine Learning Algorithms for the Power Consumption Prediction – Case Study of Tetouan City.* 6th International Renewable and Sustainable Energy Conference (IRSEC).
