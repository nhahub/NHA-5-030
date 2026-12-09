# Databricks notebook source
# DBTITLE 1,Silver — Transformation & Data Quality (Raw → Clean)
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

BRONZE_PATH = Path(os.getenv("BRONZE_PATH", "/Volumes/workspace/default/bronze_data"))
PROCESSED_PATH = Path(os.getenv("PROCESSED_PATH", str(BRONZE_PATH.parent / "processed_data")))
CATALOG = os.getenv("UC_CATALOG", "workspace")
SCHEMA = os.getenv("UC_SCHEMA", "default")

RAW_ROOT = BRONZE_PATH / "raw"
CLEAN_DIR = PROCESSED_PATH / "clean"
QUARANTINE_DIR = PROCESSED_PATH / "quarantine"
REPORT_DIR = PROCESSED_PATH / "reports"
CONFIG_DIR = PROCESSED_PATH / "config"

START_YEAR = 1990
END_YEAR = 2026

ALLOW_MOCK = True
EIA_ACTIVITY_FILTER = None
EIA_CROSSCHECK_ACTIVITY = None
CROSS_CHECK_TOLERANCE_PP = 20.0

WB_META = {
    "EG.FEC.RNEW.ZS": ("%", True),
    "EG.ELC.ACCS.ZS": ("%", True),
    "EG.USE.PCAP.KG.OE": ("kg of oil equivalent per capita", False),
}

DEFAULT_ENERGY_MAPPING = [
    {"raw_product_name": "petroleum and other liquids", "product_id": "", "standard_name": "Oil", "category": "Fossil"},
    {"raw_product_name": "oil", "product_id": "", "standard_name": "Oil", "category": "Fossil"},
    {"raw_product_name": "natural gas", "product_id": "", "standard_name": "Gas", "category": "Fossil"},
    {"raw_product_name": "gas", "product_id": "", "standard_name": "Gas", "category": "Fossil"},
    {"raw_product_name": "coal", "product_id": "", "standard_name": "Coal", "category": "Fossil"},
    {"raw_product_name": "hydroelectricity", "product_id": "", "standard_name": "Hydro", "category": "Renewable"},
    {"raw_product_name": "hydro", "product_id": "", "standard_name": "Hydro", "category": "Renewable"},
    {"raw_product_name": "non-hydroelectric renewables", "product_id": "", "standard_name": "Renewables", "category": "Renewable"},
    {"raw_product_name": "renewables", "product_id": "", "standard_name": "Renewables", "category": "Renewable"},
    {"raw_product_name": "nuclear", "product_id": "", "standard_name": "Nuclear", "category": "Nuclear"},
]
DEFAULT_UNIT_CONVERSION = [
    {"raw_unit": "billion kilowatthours", "target_unit": "TWh", "factor": 1.0},
    {"raw_unit": "twh", "target_unit": "TWh", "factor": 1.0},
    {"raw_unit": "quad btu", "target_unit": "TWh", "factor": 293.071},
    {"raw_unit": "mw", "target_unit": "MW", "factor": 1.0},
    {"raw_unit": "gw", "target_unit": "MW", "factor": 1000.0},
    {"raw_unit": "kw", "target_unit": "MW", "factor": 0.001},
]
DEFAULT_IRENA_TECH = [
    {"raw_technology": "solar pv", "technology": "Solar PV", "technology_group": "Solar"},
    {"raw_technology": "solar photovoltaic", "technology": "Solar PV", "technology_group": "Solar"},
    {"raw_technology": "onshore wind", "technology": "Onshore Wind", "technology_group": "Wind"},
    {"raw_technology": "onshore wind energy", "technology": "Onshore Wind", "technology_group": "Wind"},
    {"raw_technology": "offshore wind", "technology": "Offshore Wind", "technology_group": "Wind"},
    {"raw_technology": "offshore wind energy", "technology": "Offshore Wind", "technology_group": "Wind"},
    {"raw_technology": "hydropower", "technology": "Hydropower", "technology_group": "Hydro"},
    {"raw_technology": "renewable hydropower", "technology": "Hydropower", "technology_group": "Hydro"},
    {"raw_technology": "bioenergy", "technology": "Bioenergy", "technology_group": "Bioenergy"},
    {"raw_technology": "geothermal energy", "technology": "Geothermal", "technology_group": "Geothermal"},
]

run_ts = datetime.now(timezone.utc)
run_id = run_ts.strftime("%Y%m%dT%H%M%SZ")


class SchemaError(Exception):
    pass


def get_spark():
    try:
        from pyspark.sql import SparkSession
        return SparkSession.builder.getOrCreate()
    except Exception:
        return None


def ensure_dirs():
    spark = get_spark()
    if spark is not None:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`")
        parts = PROCESSED_PATH.parts
        if len(parts) >= 5 and parts[1] == "Volumes":
            spark.sql(f"CREATE VOLUME IF NOT EXISTS `{parts[2]}`.`{parts[3]}`.`{parts[4]}`")
    for d in (CLEAN_DIR, QUARANTINE_DIR, REPORT_DIR, CONFIG_DIR):
        d.mkdir(parents=True, exist_ok=True)


def _silver_col(c) -> str:
    return re.sub(r"[^0-9a-zA-Z]+", "_", str(c).strip()).strip("_").lower()


def norm(s):
    return re.sub(r"\s+", " ", str(s)).strip().lower() if pd.notna(s) else None


def silver_write_table(df: pd.DataFrame, table_name: str, mode: str = "overwrite") -> str:
    """Save a pandas DataFrame as a Delta SQL table in Unity Catalog: catalog.schema.table"""
    df = df.copy()
    df.columns = [_silver_col(c) for c in df.columns]
    full_name = f"`{CATALOG}`.`{SCHEMA}`.`{table_name}`"

    spark = get_spark()
    if spark is None:
        raise RuntimeError("Spark session not found — شغّل الـ notebook جوه Databricks.")

    from pyspark.sql import types as T

    fields, kinds = [], []
    for col, dt in df.dtypes.items():
        if pd.api.types.is_bool_dtype(dt):
            fields.append(T.StructField(col, T.BooleanType(), True)); kinds.append("bool")
        elif pd.api.types.is_integer_dtype(dt):
            fields.append(T.StructField(col, T.LongType(), True)); kinds.append("int")
        elif pd.api.types.is_float_dtype(dt):
            fields.append(T.StructField(col, T.DoubleType(), True)); kinds.append("float")
        else:
            fields.append(T.StructField(col, T.StringType(), True)); kinds.append("str")

    def conv(v, kind):
        if v is None or (not isinstance(v, str) and pd.isna(v)):
            return None
        return {"bool": bool, "int": int, "float": float, "str": str}[kind](v)

    rows = [tuple(conv(v, k) for v, k in zip(r, kinds)) for r in df.itertuples(index=False, name=None)]
    sdf = spark.createDataFrame(rows, T.StructType(fields))

    writer = sdf.write.format("delta").mode(mode)
    if mode == "overwrite":
        writer = writer.option("overwriteSchema", "true")
    writer.saveAsTable(full_name)

    print(f"[✔] saved table {CATALOG}.{SCHEMA}.{table_name} ({len(df)} rows, mode={mode})")
    return f"{CATALOG}.{SCHEMA}.{table_name}"


def load_or_create_config(filename: str, default_rows: list) -> pd.DataFrame:
    path = CONFIG_DIR / filename
    if not path.exists():
        pd.DataFrame(default_rows).to_csv(path, index=False, encoding="utf-8")
    return pd.read_csv(path, dtype=str, keep_default_na=False)


def prep_strings(df: pd.DataFrame) -> pd.DataFrame:
    for c in df.columns:
        if df[c].dtype == object:
            df[c] = df[c].astype("string").str.strip().replace("", pd.NA).astype(object)
            df[c] = df[c].where(df[c].notna(), np.nan)
    return df


def check_schema(df: pd.DataFrame, required: list, source: str):
    missing = [c for c in required if c not in df.columns]
    if missing:
        raise SchemaError(f"[{source}] missing required columns: {missing} (found: {list(df.columns)})")


class DQTracker:
    def __init__(self, source: str, mode: str):
        self.source = source
        self.mode = mode
        self.rows_in = 0
        self.excluded_by_config = 0
        self.rule_counts = {}
        self.warnings = []
        self.profile = {}
        self._rejected = []

    def reject(self, df: pd.DataFrame, mask, rule: str, reason) -> pd.DataFrame:
        mask = pd.Series(mask, index=df.index).fillna(False).astype(bool)
        if mask.any():
            bad = df[mask].copy()
            bad["rejected_rule"] = rule
            bad["rejected_reason"] = reason if isinstance(reason, str) else reason[mask]
            self._rejected.append(bad)
            self.rule_counts[rule] = self.rule_counts.get(rule, 0) + int(mask.sum())
        return df[~mask].copy()

    def warn(self, rule: str, message: str):
        self.warnings.append({"rule": rule, "message": message})

    def quarantine_df(self) -> pd.DataFrame:
        return pd.concat(self._rejected, ignore_index=True) if self._rejected else pd.DataFrame()

    def summary(self, rows_clean: int) -> dict:
        q = self.quarantine_df()
        n_q = len(q)
        top = q["rejected_reason"].value_counts().head(10).to_dict() if n_q else {}
        return {
            "source": self.source,
            "source_mode": self.mode,
            "contains_mock_data": str(self.mode).startswith("mock"),
            "status": "PASSED" if n_q == 0 else "PASSED_WITH_REJECTS",
            "rows_in": self.rows_in,
            "rows_clean": rows_clean,
            "rows_quarantined": n_q,
            "rows_excluded_by_config": self.excluded_by_config,
            "counts_reconcile": self.rows_in == rows_clean + n_q + self.excluded_by_config,
            "rejections_by_rule": self.rule_counts,
            "top_rejection_reasons": top,
            "warnings": self.warnings,
            "profile": self.profile,
        }


def gap_warnings(t: DQTracker, df: pd.DataFrame, group_cols: list, label: str):
    for keys, g in df.groupby(group_cols):
        years = set(g["year"])
        gaps = [y for y in range(min(years), max(years) + 1) if y not in years]
        if gaps:
            keys = keys if isinstance(keys, tuple) else (keys,)
            t.warn("completeness", f"{label} {'/'.join(map(str, keys))}: missing years inside series {gaps[:10]}")
        if min(years) > START_YEAR or max(years) < END_YEAR:
            keys = keys if isinstance(keys, tuple) else (keys,)
            t.warn("completeness", f"{label} {'/'.join(map(str, keys))}: covers {min(years)}-{max(years)} only (target {START_YEAR}-{END_YEAR})")


def transform_eia(raw: pd.DataFrame, mapping: pd.DataFrame, units: pd.DataFrame, t: DQTracker) -> pd.DataFrame:
    df = raw.copy()
    df.columns = [_silver_col(c) for c in df.columns]
    check_schema(df, ["period", "productname", "unit", "value"], "eia")
    for c in ["productid", "activityid", "activityname", "countryregionid", "countryregionname"]:
        if c not in df.columns:
            df[c] = np.nan
    df = prep_strings(df)
    t.rows_in = len(df)

    t.profile["activity_unit_combos"] = (
        df.groupby(["activityname", "unit"], dropna=False).size().reset_index(name="rows")
        .sort_values("rows", ascending=False).head(25).fillna("n/a").to_dict("records")
    )
    t.profile["raw_products_sample"] = sorted(df["productname"].dropna().unique().tolist())[:50]

    if EIA_ACTIVITY_FILTER:
        keep = df["activityname"].isin(EIA_ACTIVITY_FILTER)
        t.excluded_by_config = int((~keep).sum())
        df = df[keep].copy()

    yr = pd.to_numeric(df["period"], errors="coerce")
    df = t.reject(df, yr.isna() | (yr % 1 != 0), "schema", "period is not an integer year")
    df["year"] = pd.to_numeric(df["period"]).astype(int)
    df = t.reject(df, (df["year"] < START_YEAR) | (df["year"] > END_YEAR), "range", f"year outside {START_YEAR}-{END_YEAR}")

    df = t.reject(df, df["value"].isna(), "completeness", "value is missing")
    df = t.reject(df, pd.to_numeric(df["value"], errors="coerce").isna(), "schema", "value is not numeric")
    df["value_num"] = pd.to_numeric(df["value"]).astype(float)
    df = t.reject(df, df["value_num"] < 0, "range", "value is negative")

    df["product_key"] = df["productname"].map(norm)
    df = df.merge(mapping[["product_key", "standard_name", "category"]], on="product_key", how="left").reset_index(drop=True)
    df = t.reject(df, df["standard_name"].isna(), "referential_mapping",
                  "product not in energy_source_mapping: " + df["productname"].astype(str))

    df["unit_key"] = df["unit"].map(norm)
    df = df.merge(units[["unit_key", "target_unit", "factor"]], on="unit_key", how="left").reset_index(drop=True)
    df = t.reject(df, df["target_unit"].isna(), "referential_unit",
                  "unit not in unit_conversion: " + df["unit"].astype(str))
    df["value_std"] = (df["value_num"] * df["factor"].astype(float)).round(6)

    df["activity"] = df["activityname"].fillna("n/a")
    df = df.sort_values(["year", "standard_name", "activity", "productname"]).reset_index(drop=True)
    df = t.reject(df, df.duplicated(["year", "standard_name", "activity"], keep="first"),
                  "uniqueness", "duplicate (year, energy_source, activity)")

    if df.empty:
        return pd.DataFrame()

    gap_warnings(t, df, ["standard_name", "activity"], "eia")

    total = df.groupby(["year", "activity", "target_unit"])["value_std"].transform("sum")
    df["share_of_total_pct"] = np.where(total > 0, df["value_std"] / total * 100, np.nan).round(4)

    clean = pd.DataFrame({
        "year": df["year"],
        "country_iso3": df["countryregionid"].fillna("EGY"),
        "energy_source": df["standard_name"],
        "source_category": df["category"],
        "activity": df["activity"],
        "value": df["value_std"],
        "unit": df["target_unit"],
        "share_of_total_pct": df["share_of_total_pct"],
        "original_value": df["value_num"],
        "original_unit": df["unit"],
        "product_id": df["productid"],
        "source_system": "EIA",
    })
    return clean.sort_values(["year", "activity", "energy_source"]).reset_index(drop=True)


def transform_worldbank(raw: pd.DataFrame, t: DQTracker) -> pd.DataFrame:
    df = raw.copy()
    df.columns = [_silver_col(c) for c in df.columns]
    check_schema(df, ["year", "indicator_id", "value"], "worldbank")
    for c in ["country_iso3", "country_name", "indicator_name"]:
        if c not in df.columns:
            df[c] = np.nan
    df = prep_strings(df)
    t.rows_in = len(df)

    yr = pd.to_numeric(df["year"], errors="coerce")
    df = t.reject(df, yr.isna() | (yr % 1 != 0), "schema", "year is not an integer")
    df["year"] = pd.to_numeric(df["year"]).astype(int)
    df = t.reject(df, (df["year"] < START_YEAR) | (df["year"] > END_YEAR), "range", f"year outside {START_YEAR}-{END_YEAR}")

    df = t.reject(df, df["value"].isna(), "completeness", "value is missing")
    df = t.reject(df, pd.to_numeric(df["value"], errors="coerce").isna(), "schema", "value is not numeric")
    df["value"] = pd.to_numeric(df["value"]).astype(float)

    df = t.reject(df, ~df["indicator_id"].isin(WB_META.keys()), "referential_indicator",
                  "unknown indicator_id: " + df["indicator_id"].astype(str))
    is_pct = df["indicator_id"].map(lambda i: WB_META.get(i, ("", False))[1])
    df = t.reject(df, is_pct & ((df["value"] < 0) | (df["value"] > 100)), "range", "percentage outside 0-100")
    df = t.reject(df, df["value"] < 0, "range", "value is negative")

    df = df.sort_values(["year", "indicator_id"]).reset_index(drop=True)
    df = t.reject(df, df.duplicated(["year", "indicator_id"], keep="first"), "uniqueness", "duplicate (year, indicator_id)")
    if df.empty:
        return pd.DataFrame()

    gap_warnings(t, df, ["indicator_id"], "worldbank")

    clean = pd.DataFrame({
        "year": df["year"],
        "country_iso3": df["country_iso3"].fillna("EGY"),
        "indicator_id": df["indicator_id"],
        "indicator_name": df["indicator_name"],
        "value": df["value"].round(6),
        "unit": df["indicator_id"].map(lambda i: WB_META[i][0]),
        "source_system": "WorldBank",
    })
    return clean.reset_index(drop=True)


def transform_irena(raw: pd.DataFrame, tech_map: pd.DataFrame, units: pd.DataFrame, t: DQTracker) -> pd.DataFrame:
    df = raw.copy()
    df.columns = [_silver_col(c) for c in df.columns]
    check_schema(df, ["year", "technology", "value"], "irena")
    for c in ["country", "variable", "unit"]:
        if c not in df.columns:
            df[c] = np.nan
    df = prep_strings(df)
    t.rows_in = len(df)

    yr = pd.to_numeric(df["year"], errors="coerce")
    df = t.reject(df, yr.isna() | (yr % 1 != 0), "schema", "year is not an integer")
    df["year"] = pd.to_numeric(df["year"]).astype(int)
    df = t.reject(df, (df["year"] < START_YEAR) | (df["year"] > END_YEAR), "range", f"year outside {START_YEAR}-{END_YEAR}")

    df = t.reject(df, df["value"].isna(), "completeness", "value is missing")
    df = t.reject(df, pd.to_numeric(df["value"], errors="coerce").isna(), "schema", "value is not numeric")
    df["value_num"] = pd.to_numeric(df["value"]).astype(float)
    df = t.reject(df, df["value_num"] < 0, "range", "value is negative")

    df["tech_key"] = df["technology"].map(norm)
    df = df.merge(tech_map[["tech_key", "technology_std", "technology_group"]], on="tech_key", how="left").reset_index(drop=True)
    df = t.reject(df, df["technology_std"].isna(), "referential_mapping",
                  "technology not in irena_technology_mapping: " + df["technology"].astype(str))

    df["unit_key"] = df["unit"].map(norm)
    df = df.merge(units[["unit_key", "target_unit", "factor"]], on="unit_key", how="left").reset_index(drop=True)
    df = t.reject(df, df["target_unit"].isna(), "referential_unit", "unit not in unit_conversion: " + df["unit"].astype(str))
    df["capacity_mw"] = (df["value_num"] * df["factor"].astype(float)).round(6)

    df = df.sort_values(["year", "technology_std"]).reset_index(drop=True)
    df = t.reject(df, df.duplicated(["year", "technology_std"], keep="first"), "uniqueness", "duplicate (year, technology)")
    if df.empty:
        return pd.DataFrame()

    gap_warnings(t, df, ["technology_std"], "irena")

    clean = pd.DataFrame({
        "year": df["year"],
        "country": df["country"].fillna("Egypt"),
        "technology": df["technology_std"],
        "technology_group": df["technology_group"],
        "capacity_mw": df["capacity_mw"],
        "variable": df["variable"],
        "original_value": df["value_num"],
        "original_unit": df["unit"],
        "source_system": "IRENA",
    })
    return clean.reset_index(drop=True)


def cross_source_check(eia: pd.DataFrame, wb: pd.DataFrame) -> dict:
    result = {"tolerance_pp": CROSS_CHECK_TOLERANCE_PP, "status": "SKIPPED", "years_compared": 0}
    if eia.empty or wb.empty:
        result["note"] = "EIA or World Bank clean data is empty"
        return result

    act = EIA_CROSSCHECK_ACTIVITY or eia.groupby("activity").size().idxmax()
    e = eia[eia["activity"] == act]
    e = e[e["unit"] == e["unit"].mode()[0]]
    total = e.groupby("year")["value"].sum()
    ren = e[e["source_category"] == "Renewable"].groupby("year")["value"].sum().reindex(total.index, fill_value=0)
    eia_pct = (ren / total * 100).rename("eia_renewable_pct")

    wb_pct = wb[wb["indicator_id"] == "EG.FEC.RNEW.ZS"].set_index("year")["value"].rename("wb_renewable_pct")
    cmp_df = pd.concat([eia_pct, wb_pct], axis=1, join="inner").dropna()
    result.update({"activity_used": act, "years_compared": len(cmp_df)})
    if cmp_df.empty:
        result["note"] = "no overlapping years between EIA and World Bank"
        return result

    cmp_df["diff_pp"] = (cmp_df["eia_renewable_pct"] - cmp_df["wb_renewable_pct"]).abs()
    over = cmp_df[cmp_df["diff_pp"] > CROSS_CHECK_TOLERANCE_PP].round(2).reset_index()
    result.update({
        "status": "OK" if over.empty else "WARN",
        "mean_abs_diff_pp": round(float(cmp_df["diff_pp"].mean()), 2),
        "max_abs_diff_pp": round(float(cmp_df["diff_pp"].max()), 2),
        "years_over_tolerance": over.to_dict("records"),
    })
    return result


def quarantine_to_table(qdf: pd.DataFrame, source: str) -> pd.DataFrame:
    cols = ["run_id", "source_system", "rejected_rule", "rejected_reason", "raw_record", "quarantined_at_utc"]
    if qdf.empty:
        return pd.DataFrame(columns=cols)
    raw_cols = [c for c in qdf.columns if c not in ("rejected_rule", "rejected_reason")]
    raw_json = [
        json.dumps({k: v for k, v in rec.items() if pd.notna(v)}, default=str, ensure_ascii=False)
        for rec in qdf[raw_cols].to_dict("records")
    ]
    return pd.DataFrame({
        "run_id": run_id,
        "source_system": source,
        "rejected_rule": qdf["rejected_rule"].values,
        "rejected_reason": qdf["rejected_reason"].values,
        "raw_record": raw_json,
        "quarantined_at_utc": run_ts.isoformat(),
    })


def load_eia(files) -> pd.DataFrame:
    frames = [
        pd.DataFrame(json.loads(Path(f).read_text(encoding="utf-8")).get("response", {}).get("data", []))
        for f in files
    ]
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def load_worldbank(files) -> pd.DataFrame:
    rows = []
    for f in files:
        payload = json.loads(Path(f).read_text(encoding="utf-8"))
        data = payload[1] if isinstance(payload, list) and len(payload) > 1 and payload[1] else []
        for e in data:
            rows.append({
                "year": e.get("date"),
                "country_iso3": e.get("countryiso3code"),
                "country_name": (e.get("country") or {}).get("value"),
                "indicator_id": (e.get("indicator") or {}).get("id"),
                "indicator_name": (e.get("indicator") or {}).get("value"),
                "value": e.get("value"),
            })
    return pd.DataFrame(rows)


def load_irena(files) -> pd.DataFrame:
    return pd.read_csv(Path(files[0]), dtype=str)


def run_source(source, entry, loader, transform_fn, clean_csv, clean_table):
    mode = (entry or {}).get("mode", "unknown")
    t = DQTracker(source, mode)

    def stop(status, message):
        print(f"[{'–' if status == 'SKIPPED' else '✘'}] {source}: {message}")
        summary = {"source": source, "source_mode": mode, "status": status, "message": message,
                   "rows_in": 0, "rows_clean": 0, "rows_quarantined": 0}
        return pd.DataFrame(), summary, pd.DataFrame()

    if entry is None:
        return stop("FAILED", "no entry for this source in the Bronze manifest")
    if entry.get("status") == "SKIPPED":
        return stop("SKIPPED", entry.get("message", "skipped by ingestion"))
    if entry.get("status") != "SUCCESS":
        return stop("FAILED", f"ingestion failed: {entry.get('error')}")

    try:
        files = [RAW_ROOT / f["relative_path"] for f in entry["files"]]
        raw = loader(files)
        clean = transform_fn(raw, t)
        summary = t.summary(len(clean))
    except (FileNotFoundError, SchemaError, KeyError, ValueError, pd.errors.EmptyDataError) as exc:
        return stop("FAILED", f"{type(exc).__name__}: {exc}")

    summary["bronze_files"] = [f["relative_path"] for f in entry["files"]]
    clean.to_csv(CLEAN_DIR / clean_csv, index=False, encoding="utf-8")
    if not clean.empty:
        summary["clean_sql_table"] = silver_write_table(clean, clean_table, mode="overwrite")

    q = t.quarantine_df()
    if not q.empty:
        q.to_csv(QUARANTINE_DIR / f"{source}_quarantine_{run_id}.csv", index=False, encoding="utf-8")
    return clean, summary, quarantine_to_table(q, source)


ensure_dirs()

energy_mapping = load_or_create_config("energy_source_mapping.csv", DEFAULT_ENERGY_MAPPING)
energy_mapping["product_key"] = energy_mapping["raw_product_name"].map(norm)
unit_conv = load_or_create_config("unit_conversion.csv", DEFAULT_UNIT_CONVERSION)
unit_conv["unit_key"] = unit_conv["raw_unit"].map(norm)
unit_conv["factor"] = pd.to_numeric(unit_conv["factor"])
irena_tech = load_or_create_config("irena_technology_mapping.csv", DEFAULT_IRENA_TECH)
irena_tech["tech_key"] = irena_tech["raw_technology"].map(norm)
irena_tech = irena_tech.rename(columns={"technology": "technology_std"})

for name, cfg, key in [("energy_source_mapping", energy_mapping, "product_key"),
                       ("unit_conversion", unit_conv, "unit_key"),
                       ("irena_technology_mapping", irena_tech, "tech_key")]:
    if cfg[key].duplicated().any():
        raise SchemaError(f"config/{name}.csv has duplicate keys: {cfg[cfg[key].duplicated()][key].tolist()}")

manifest_file = RAW_ROOT / "_manifests" / "latest.json"
if not manifest_file.exists():
    raise FileNotFoundError(f"{manifest_file} not found — شغّل Stage 1 (ingestion) الأول.")
bronze_manifest = json.loads(manifest_file.read_text(encoding="utf-8"))
entries = {e["source"]: e for e in bronze_manifest["sources"]}
modes = {s: entries.get(s, {}).get("mode", "unknown") for s in ("eia", "worldbank", "irena")}

mock_sources = [s for s, m in modes.items() if str(m).startswith("mock")]
if mock_sources and not ALLOW_MOCK:
    raise RuntimeError(f"Mock data detected for {mock_sources}; set ALLOW_MOCK=True or run Stage 1 with real data.")
if mock_sources:
    print(f"⚠️ المصادر دي اشتغلت بـ mock data: {mock_sources}")

eia_clean, eia_sum, eia_q = run_source(
    "eia", entries.get("eia"), load_eia,
    lambda raw, t: transform_eia(raw, energy_mapping, unit_conv, t),
    "energy_mix_clean.csv", "clean_energy_mix",
)
wb_clean, wb_sum, wb_q = run_source(
    "worldbank", entries.get("worldbank"), load_worldbank,
    transform_worldbank, "wb_indicators_clean.csv", "clean_wb_indicators",
)
irena_clean, irena_sum, irena_q = run_source(
    "irena", entries.get("irena"), load_irena,
    lambda raw, t: transform_irena(raw, irena_tech, unit_conv, t),
    "irena_capacity_clean.csv", "clean_irena_capacity",
)

cross = cross_source_check(eia_clean, wb_clean)

summaries = [eia_sum, wb_sum, irena_sum]
if any(s["status"] == "FAILED" for s in summaries):
    overall = "FAILED"
elif any(s["rows_quarantined"] > 0 for s in summaries if s["status"] != "SKIPPED"):
    overall = "PASSED_WITH_REJECTS"
else:
    overall = "PASSED"

report = {
    "run_id": run_id,
    "run_ts_utc": run_ts.isoformat(),
    "bronze_run_id": bronze_manifest["run_id"],
    "bronze_ingest_date": bronze_manifest["ingest_date"],
    "overall_status": overall,
    "year_range": [START_YEAR, END_YEAR],
    "contains_mock_data": bool(mock_sources),
    "sources": {s["source"]: s for s in summaries},
    "cross_source_check": cross,
}
report_path = REPORT_DIR / f"data_quality_report_{run_id}.json"
report_path.write_text(json.dumps(report, ensure_ascii=False, indent=2, default=str), encoding="utf-8")

# ---- حفظ جداول الـ quarantine والـ report كـ SQL tables ----
all_q = pd.concat([eia_q, wb_q, irena_q], ignore_index=True)
if len(all_q.columns) > 0:
    silver_write_table(all_q, "quarantine_rows", mode="append")

silver_write_table(
    pd.DataFrame([{
        "run_id": run_id,
        "run_ts_utc": run_ts.isoformat(),
        "source_system": s["source"],
        "source_mode": s.get("source_mode"),
        "status": s["status"],
        "rows_in": s["rows_in"],
        "rows_clean": s["rows_clean"],
        "rows_quarantined": s["rows_quarantined"],
        "warnings_count": len(s.get("warnings", [])),
    } for s in summaries]),
    "dq_report_summary", mode="append",
)

print(f"\nTransformation & DQ finished — run {run_id} — overall: {overall}")
for s in summaries:
    print(f"[{'✔' if s['status'] != 'FAILED' else '✘'}] {s['source']:<10} in={s['rows_in']:<5} "
          f"clean={s['rows_clean']:<5} quarantined={s['rows_quarantined']:<4} status={s['status']}")
print(f"[i] cross-source check: {cross['status']} (years compared: {cross['years_compared']})")
print(f"Report -> {report_path}")

if overall == "FAILED":
    raise RuntimeError("At least one source failed — see the data quality report.")
