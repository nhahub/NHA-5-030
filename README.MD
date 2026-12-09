<div align="center">

# ⚡ Egypt Energy Tracker (1990–2026)

### From Raw Energy Data to Executive Insight on a 100% Cloud Databricks Lakehouse

*Three international sources. One governed pipeline. One Big Table. One dashboard.*

<br/>

[![Databricks](https://img.shields.io/badge/Databricks-FF3621?style=for-the-badge&logo=databricks&logoColor=white)](https://www.databricks.com/)
[![PySpark](https://img.shields.io/badge/PySpark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Delta Lake](https://img.shields.io/badge/Delta_Lake-00ADD8?style=for-the-badge&logo=databricks&logoColor=white)](https://delta.io/)
[![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)](https://www.python.org/)
[![Databricks SQL](https://img.shields.io/badge/Databricks_SQL-FF3621?style=for-the-badge&logo=databricks&logoColor=white)](https://www.databricks.com/product/databricks-sql)
[![Power BI](https://img.shields.io/badge/Power_BI-F2C811?style=for-the-badge&logo=powerbi&logoColor=black)](https://powerbi.microsoft.com/)

<br/>

<img src="assets/overview.png" alt="Egypt Energy Tracker Overview" width="100%"/>

</div>

---

> **⚡ In one line:** Egypt Energy Tracker ingests **EIA**, **World Bank**, and **IRENA** data into Databricks, validates it with a quarantine-first quality framework, models it into **one denormalized Gold table**, runs it **monthly** with Databricks Workflows, and serves it through a **two-page Power BI dashboard**.

| 🌍 Sources | 🏅 Layers | 🗂️ Gold Table | 📅 Coverage | ⏱️ Schedule |
| :---: | :---: | :---: | :---: | :---: |
| **3** | **Bronze → Silver → Gold** | **1 OBT** | **1990–2026** | **Monthly** |

---

## 📋 Table of Contents

1. [Business Problem, Solution & Target Users](#-business-problem-solution--target-users)
2. [Project Poster](#️-project-poster)
3. [Tech Stack](#️-tech-stack)
4. [Medallion Pipeline Breakdown](#-medallion-pipeline-breakdown)
5. [Orchestration & Execution](#️-orchestration--execution)
6. [Analytical KPIs & Power BI Dashboard](#-analytical-kpis--power-bi-dashboard)
7. [Development Timeline (8 Weeks)](#️-development-timeline-8-weeks)
8. [Repository Structure](#-repository-structure)
9. [Future Enhancements](#-future-enhancements)
10. [Team & Program Credits](#-team--program-credits)

---

## 🎯 Business Problem, Solution & Target Users

### 😵 The Problem
Egypt's energy transition data is scattered across international agencies, each with its own schemas, units, and naming conventions. Simple questions turn into data-wrangling projects:

- *How fast has installed renewable capacity grown, and in which technologies?*
- *How does renewable growth relate to electricity access and per-capita energy use?*

### 💡 The Solution
A governed **Medallion Lakehouse** on Databricks that:

- **Unifies** 3 sources (EIA API, World Bank API, IRENA CSV) with full run tracking.
- **Standardizes** data through config files instead of hard-coded rules.
- **Protects quality** by quarantining bad rows instead of dropping them.
- **Simplifies analytics** with one join-free Gold table.
- **Automates** everything on a monthly schedule with failure alerts.

### 👥 Target Users

| User | What they get |
| :--- | :--- |
| 🔬 **Energy analysts & researchers** | One trusted dataset for Egypt's energy trends (1990–2026) |
| 🏛️ **Policy & planning stakeholders** | An executive dashboard to track renewable progress |
| 🛠️ **Data & BI teams** | A clean, documented table to build on |

---

## 🗺️ Project Poster

<p align="center"><img src="assets/project_poster.png" alt="Egypt Energy Tracker Project Poster" width="100%"/></p>

<p align="center"><em>The full journey on one page: three raw sources flow through Bronze, Silver, and Gold into a single table that powers the dashboard.</em></p>

---

## 🛠️ Tech Stack

| Layer | Tool | Purpose |
| :--- | :--- | :--- |
| **Platform** | Databricks | Unified cloud compute, notebooks, and SQL |
| **Processing** | PySpark | Distributed ingestion, transformation, and Gold modeling |
| **Programming** | Python (Pandas) | API ingestion, config handling, and DQ validation logic |
| **Storage** | Delta Lake | ACID transactions, schema enforcement, and time travel |
| **Governance** | Unity Catalog | Volumes (Bronze), schemas `workspace.default` and `workspace.gold` |
| **Analytics** | Databricks SQL | SQL querying over the Gold table |
| **Orchestration** | Databricks Workflows | Sequential DAG, monthly schedule, failure alerts |
| **BI** | Power BI | Executive dashboard over the Gold OBT |

---

## 🏅 Medallion Pipeline Breakdown

### 🥉 Bronze: Raw Ingestion

> **Keep it raw, keep it replayable.** Nothing is altered on the way in.

- **Location:** `/Volumes/workspace/default/bronze_data/raw`
- **Run manifest:** `_manifests/latest.json` records every run, its **source mode** (`api` or `mock`), and the **file paths** written.

| Source | Format | Key Metrics |
| :--- | :---: | :--- |
| **EIA API** | JSON | Energy mix, production, and consumption |
| **World Bank API** | JSON | `EG.ELC.ACCS.ZS` (Electricity Access %)<br/>`EG.FEC.RNEW.ZS` (Renewable Consumption %)<br/>`EG.USE.PCAP.KG.OE` (Energy Use per Capita) |
| **IRENA Dataset** | CSV | Installed renewable capacity (MW) by technology |

---

### 🥈 Silver: Clean & Validated (`workspace.default`)

**Config-driven standardization**

| Config File | Purpose |
| :--- | :--- |
| `energy_source_mapping.csv` | Maps EIA source names to standardized sources |
| `unit_conversion.csv` | Normalizes units across sources |
| `irena_technology_mapping.csv` | Maps IRENA technologies to standard categories |

**Clean Delta tables:** `clean_energy_mix` • `clean_wb_indicators` • `clean_irena_capacity`

> 🚫 **Zero Silent Drops.** Invalid rows are never discarded. They are isolated in `quarantine_rows` with a `rejected_rule` and a `rejected_reason`, so every anomaly stays traceable.

| Component | Role |
| :--- | :--- |
| `workspace.default.quarantine_rows` | Holds rejected rows with `rejected_rule` and `rejected_reason` |
| `workspace.default.dq_report_summary` | Logs run-level data quality metrics |
| **Cross-source validation** | Compares EIA and World Bank figures for consistency |

---

### 🥇 Gold: One Big Table (`workspace.gold`)

**Table:** `workspace.gold.obt_egypt_energy`
**Grain:** one row per `year` for Egypt (`country_iso3 = 'EGY'`), with a `decade` attribute.

> 💡 **Why One Big Table instead of a Star Schema?**
> The OBT **eliminates runtime joins** and **optimizes Power BI queries on Delta Lake**. One flat table keeps the model simple and the dashboard fast.

#### 📖 Data Dictionary

| Column | Source | Description |
| :--- | :---: | :--- |
| `year` | n/a | Calendar year (grain of the table) |
| `country_iso3` | n/a | ISO3 country code, always `'EGY'` |
| `country_name` | n/a | Country name (Egypt) |
| `region` | n/a | Geographic region label |
| `decade` | n/a | Decade bucket derived from `year` |
| `electricity_access_pct` | World Bank | Access to electricity (% of population) |
| `renewable_consumption_pct` | World Bank | Renewable energy consumption (% of total final consumption) |
| `energy_use_kg_oil_eq_pc` | World Bank | Energy use per capita (kg of oil equivalent) |
| `total_renewable_capacity_mw` | IRENA | Total installed renewable capacity (MW) |
| `solar_capacity_mw` | IRENA | Installed solar capacity (MW) |
| `wind_capacity_mw` | IRENA | Installed wind capacity (MW) |
| `hydro_capacity_mw` | IRENA | Installed hydro capacity (MW) |
| `total_eia_energy_value` | EIA | Total energy value for the year |
| `eia_renewable_value` | EIA | Renewable portion of the EIA energy value |
| `eia_fossil_value` | EIA | Fossil portion of the EIA energy value |

---

## ⚙️ Orchestration & Execution

**Databricks Workflows** runs a sequential DAG. Each layer starts only after the previous one succeeds.

```text
🥉 Bronze  ──►  🥈 Silver  ──►  🥇 Gold
```

- **Schedule:** monthly
- **Alerting:** failure notifications enabled

<p align="center"><img src="assets/databricks_workflow.png" alt="Databricks Workflow DAG" width="90%"/></p>
<p align="center"><em>The Bronze → Silver → Gold workflow in Databricks.</em></p>

### ▶️ Manual Execution

1. **Prepare:** confirm the Unity Catalog volume `/Volumes/workspace/default/bronze_data/raw` and the config CSVs are in place.
2. **Run scripts in order:** Bronze (`ingestion/`) → Silver (`transformation/`) → Gold (`warehouse/`).
3. **Check ingestion:** open `_manifests/latest.json` for the run and source mode (`api` or `mock`).
4. **Check quality:** review `dq_report_summary` and `quarantine_rows`.
5. **Verify output:** query `workspace.gold.obt_egypt_energy`.
6. **Or run it all:** open **Workflows** and click **Run now**.

---

## 📊 Analytical KPIs & Power BI Dashboard

### 🎯 Target KPIs

<p align="center"><img src="assets/target_kpis.png" alt="Target KPIs" width="90%"/></p>

---

### 📈 Power BI Dashboard

<h4 align="center">Page 1 · Egypt Energy Analytics</h4>

<p align="center"><img src="assets/dashboard_overview.png" alt="Power BI Page 1: Egypt Energy Analytics" width="100%"/></p>

| Executive KPI | Value |
| :--- | :---: |
| ⚡ Electricity Access | **98.43%** |
| 🔋 Avg Energy Use | **8,595 kWh** |
| 📈 Peak Energy Use | **10,435 kWh** |
| 🌱 Renewable Use | **7.05%** |

- **Capacity Share by Technology:** 💧 **Hydro 65.64%** · ☀️ **Solar 19.35%** · 🌬️ **Wind 15.01%**
- **Total Renewable Capacity Growth** by year
- **Individual Energy Consumption** trend
- **Renewable Consumption Share** over time
- **Interactive Year filter** across all visuals

<br/>

<h4 align="center">Page 2 · Egypt Trends & Technology</h4>

<p align="center"><img src="assets/dashboard_trends.png" alt="Power BI Page 2: Egypt Trends and Technology" width="100%"/></p>

| Executive KPI | Value |
| :--- | :---: |
| 🔌 Total Renewable Capacity | **4.27 GW** |
| 💧 Avg Hydro | **2.78 GW** |
| ☀️ Avg Solar | **820 MW** |
| 🌬️ Avg Wind | **636 MW** |

- **Renewable Capacity Trajectory by Source (MW)**
- **Energy Use per Capita by Decade** (`1990` to `2020`)
- **Installed Capacity Comparison** across decades
- **Renewable Consumption Share by Year**
- **Interactive Decade slicers:** `1990` · `2000` · `2010` · `2020`

---

## 🗓️ Development Timeline (8 Weeks)

<p align="center"><img src="assets/timeline.png" alt="Development Timeline" width="100%"/></p>

---

## 📁 Repository Structure

```text
egypt-energy-tracker/
├── 📂 assets/                              # Overview, poster, workflow, KPI & dashboard images
│   ├── overview.png
│   ├── project_poster.png
│   ├── databricks_workflow.png
│   ├── target_kpis.png
│   ├── dashboard_overview.png
│   ├── dashboard_trends.png
│   └── timeline.png
├── 📂 config/                              # Standardization mappings & unit conversion tables
│   ├── energy_source_mapping.csv
│   ├── unit_conversion.csv
│   └── irena_technology_mapping.csv
├── 📂 ingestion/                           # Bronze layer raw ingestion scripts
│   └── bronze_ingestion.py
├── 📂 transformation/                      # Silver layer cleaning, DQ rules & verification
│   ├── silver_transformation_dq.py
│   └── verify_silver_tables.py
├── 📂 warehouse/                           # Gold layer One Big Table (OBT) modeling
│   └── build_one_big_table.py
├── 📂 sql/                                 # Unity Catalog schema setup & Gold analytics queries
│   ├── create_staging_schema.sql
│   └── gold_analytics_checks.sql
├── 📂 dashboards/                          # Power BI (.pbix) report files
│   ├── energy_analytics.pbix
│   └── trends_and_tech.pbix
├── 📂 docs/                                # Project presentation & documentation
│   └── Egypt_Energy_Transition_Tracker_Presentation_v15.pptx
├── 📄 .gitignore                           # Excludes secrets, logs, caches & local data
├── 📄 requirements.txt                     # Python dependencies
└── 📄 README.md                            # Project documentation
```

---

## 🔮 Future Enhancements

- 📈 **Forecasting** toward Egypt's renewable energy targets
- 🌐 **Public-facing website** to share insights
- ➕ **More energy sources and indicators**
- 🔌 **Public API** for programmatic access to Gold data
- 🗺️ **MENA region scaling** beyond Egypt

---

## 👥 Team & Program Credits

| | |
| :--- | :--- |
| **Program** | DEPI (Digital Egypt Pioneers Initiative) |
| **Track** | AI, Data Science and Microsoft Data Engineering |
| **Group** | `ALX5_AIS5_S3` |
| **Team** | `2` |
| **Instructor** | **Mohamed Hamed** |

| Team Member | Role |
| :--- | :--- |
| **Nesreen Oun** | Team Leader · Data Warehouse (One Big Table) |
| **Marshlino Nader** | Data Ingestion Engineer |
| **George Wagih** | Transformation & Data Quality Engineer |
| **Ahmed Ibrahim** | Cloud & Orchestration Engineer |
| **Malk Medhat** | Analytics & BI Engineer |

<br/>

<div align="center">

**⚡ Egypt Energy Tracker** · Built on Databricks · DEPI 2026

</div>
