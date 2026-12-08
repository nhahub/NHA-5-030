# Egypt Energy Transition Tracker

> End-to-end data engineering & analytics pipeline with Databricks and Power BI.
> *DEPI Graduation Project · Track: AI, Data Science and Microsoft Data Engineering*

We collect energy data, clean it, and show it in easy dashboards.
**Our question: where is Egypt in its energy transition?**

![nessreen.png](./Images/Egypt_Energy_Transition_Tracker_Infographic_v3.png)

---

## Table of Contents

1. [Overview](#overview)
2. [The Problem](#the-problem)
3. [Data Sources](#data-sources)
4. [Architecture](#architecture)
5. [One Big Table](#one-big-table)
6. [Data Cleaning & Quality](#data-cleaning--quality)
7. [Dashboards](#dashboards)
8. [Results](#results)
9. [Target KPIs](#target-kpis)
10. [Tech Stack](#tech-stack)
11. [Project Timeline](#project-timeline)
12. [Team](#team)
13. [Setup](#setup)
14. [Future Enhancements](#future-enhancements)

---

## Overview

Energy data about Egypt is spread across several organizations, each with its own formats, units and naming.
This project builds **one centralized pipeline** that ingests that data, cleans and standardizes it,
combines it into a single warehouse table, and serves it through **interactive Power BI dashboards**.

**Target users:** general public, students & researchers, energy analysts, and journalists.

## The Problem

- Energy data about Egypt is scattered across organizations, APIs and datasets.
- Sources use different formats, schemas, units and names (3 sources, 3 formats, 3 different units).
- It is hard to get one consistent view of the energy transition.

## Data Sources

| Source | What it provides |
| --- | --- |
| **EIA API** (U.S. Energy Information Administration) | Energy mix and power generation |
| **World Bank API** | Development indicators: electricity access, energy use per person |
| **IRENA statistics** | Installed renewable capacity |

## Architecture

Batch ELT pipeline with a medallion-style data lake, orchestrated by Databricks Workflows.

```
Data Sources ──► Ingestion ──► Processing ──► Storage ──► Warehouse ──► Visualization
EIA · World Bank  Python        Databricks    Raw ·        One Big       Power BI
· IRENA           (REST APIs)   (PySpark)     Processed ·  Table         Dashboards
                                              Curated

![nessreen.png](./Images/overview.png)
![nessreen.png](./Images/databricks_workflow.png)

```

| Layer | Purpose |
| --- | --- |
| **Bronze (Raw)** | Data exactly as we got it, unchanged |
| **Silver (Clean / Processed)** | Cleaned, validated, standardized with PySpark |
| **Gold (Curated)** | Analytics-ready datasets for dashboards |

**Databricks Workflows** chain the notebooks and run everything automatically: ingestion → processing → data quality → One Big Table build, with scheduling, retries and monitoring.

## One Big Table

Instead of a normalized star schema, the warehouse combines the three cleaned sources into a single wide,
denormalized table stored as a Databricks (Delta) table, which keeps querying simple.

| Component | Content |
| --- | --- |
| `clean_mix` | Energy mix and generation |
| `wb_indicator` | World Bank indicators |
| `clean_irena` | Renewable capacity (solar, wind, hydro) |

Shared building blocks: **Country & Year** (common keys) and **Value & Unit** (measures).
Each row comes from one source; columns that do not apply stay empty.

## Data Cleaning & Quality

Processing and data quality run in PySpark on Databricks:
![nessreen.png](./Images/)

| Step | What we do |
| --- | --- |
| Check | Is the data in the right format? (schema validation) |
| Fix | Empty values and duplicates |
| Match | Same units and names everywhere |
| Join | 3 sources become 1 dataset |
| Calculate | Yearly totals and renewable share |

**Goal:** 98% or more of the rows pass the checks.

## Dashboards

Two Power BI report pages:

**1. Energy Analytics** – KPI cards, individual energy consumption, renewable share over time, total renewable capacity growth and a capacity share donut. A year slicer updates the whole page.

| Metric | Value |
| --- | --- |
| Electricity access | 98.43% |
| Renewable share of energy use | 7.05% |
| Renewable capacity | 4.27 kMW |

**2. Trends & Technology** – capacity trajectory by source since 1990, energy use per capita by decade, renewable share by year and an installed capacity comparison for solar, wind and hydro. A decade slicer (1990, 2000, 2010, 2020) filters the page.

| Metric | Value |
| --- | --- |
| Highest energy use | 897.22 kg per person |
| Average energy use | 739.01 kg per person |
| Clean energy capacity | 2842 MW |

![nessreen.png](./Images/سسس.jpeg)
![nessreen.png](./Images/ىثص.jpeg)


## Results

**Achieved**
- 3 data sources in one pipeline
- Clean data with automatic checks
- Pipeline runs on a schedule

**Renewable capacity mix**

| Source | Share |
| --- | --- |
| Hydro | 65.64% |
| Solar | 19.35% |
| Wind | 15.01% |

## Target KPIs

Proposed targets from the project plan:

| KPI | Target |
| --- | --- |
| Pipeline success rate | ≥ 95% |
| Data quality pass rate | ≥ 98% |
| Sources integrated | 3 / 3 |
| Dashboard load time | < 5 s |

![nessreen.png](./Images/target_kpis.png)
## Tech Stack

| Area | Technology |
| --- | --- |
| Ingestion | Python (REST APIs) |
| Processing | PySpark (Apache Spark) |
| Data platform | Databricks |
| Warehouse | One Big Table (Delta table) |
| Orchestration | Databricks Workflows |
| Visualization | Power BI |

## Project Timeline

![nessreen.png](./Images/timeline.png)
Eight phases, one per week.

| Week | Phase |
| --- | --- |
| 1 | Plan |
| 2 | Collect (ingestion) |
| 3 | Store (data lake & processing) |
| 4 | Clean (data quality) |
| 5 | Warehouse (One Big Table) |
| 6 | Dashboard |
| 7 | Automate (orchestration) |
| 8 | Docs & submission |

## Team

**Team 30 · Group ALX5_AIS5_S3** · Instructor: Mohamed Hamed

| Member | Role |
| --- | --- |
| Nesreen Oun (Team Leader) | Data Warehouse – builds the One Big Table |
| Marshlino Nader | Data Ingestion Engineer |
| George Wagih | Transformation & Data Quality Engineer |
| Ahmed Ibrahim | Cloud & Orchestration Engineer |
| Malk Medhat | Analytics & BI Engineer |

## Setup

> Fill in the details below to match your repository.

1. **Prerequisites:** a Databricks workspace, Power BI Desktop, Python 3.x.
2. **Credentials:** add the API keys/tokens your sources require (e.g. EIA) as Databricks secrets or environment variables. Never commit them.
3. **Run:** import the notebooks into Databricks and run the Databricks Workflow (ingestion → processing → data quality → One Big Table).
4. **Dashboards:** open the Power BI file and point it at the One Big Table.

## Future Enhancements

- Forecasting toward Egypt's renewable energy targets
- Public-facing website
- More energy sources & indicators
- Data download & public API

---

*Built entirely on Databricks & Power BI, with Skills Dinamix · Digital Egypt Pioneers Initiative (DEPI).*