# Databricks notebook source
# DBTITLE 1,EIA API key
try:
    dbutils.widgets.text("eia_api_key", "8LwrtmTRmJpdFMpz7RpnkRcmLk7qGQQRnmKnn6HM", "EIA API key")  # noqa: F821
except NameError:
    pass

# COMMAND ----------

# DBTITLE 1,Bronze — Ingestion (Data Sources → Raw)
import hashlib
import json
import logging
import os
import re
import shutil
import sqlite3
import uuid
from abc import ABC, abstractmethod
from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

DEFAULT_CONFIG = {
    "paths": {
        "root": "/Volumes/workspace/default/bronze_data",
        "irena_input_file": None,
    },
    "unity_catalog": {"catalog": "workspace", "schema": "default", "write_sql_tables": True},
    "years": {"start": 1990, "end": 2026},
    "http": {"timeout_seconds": 60, "max_retries": 5, "backoff_factor": 1.5},
    "allow_mock_fallback": True,
    "eia": {
        "base_url": "https://api.eia.gov/v2/international/data/",
        "country": "EGY",
        "frequency": "annual",
        "page_size": 5000,
        "secret_scope": None,
        "secret_key": None,
    },
    "worldbank": {
        "base_url": "https://api.worldbank.org/v2",
        "country": "EGY",
        "per_page": 200,
        "indicators": ["EG.FEC.RNEW.ZS", "EG.ELC.ACCS.ZS", "EG.USE.PCAP.KG.OE"],
    },
    "irena": {"enabled": True, "version_label": None},
}

USER_OVERRIDES = {}


def deep_merge(base: dict, override: dict) -> dict:
    for k, v in (override or {}).items():
        if isinstance(v, dict) and isinstance(base.get(k), dict):
            deep_merge(base[k], v)
        else:
            base[k] = v
    return base


def load_dotenv():
    candidates = [Path(".env")]
    try:
        candidates.append(Path(__file__).with_name(".env"))
    except NameError:
        pass
    for p in candidates:
        if p.is_file():
            for line in p.read_text(encoding="utf-8").splitlines():
                line = line.strip()
                if line and not line.startswith("#") and "=" in line:
                    k, v = line.split("=", 1)
                    os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))
            break


def load_config() -> dict:
    cfg = deepcopy(DEFAULT_CONFIG)
    candidates = [os.getenv("INGEST_CONFIG"), "config.yaml"]
    try:
        candidates.append(str(Path(__file__).with_name("config.yaml")))
    except NameError:
        pass
    for c in candidates:
        if c and Path(c).is_file():
            import yaml
            with open(c, encoding="utf-8") as f:
                deep_merge(cfg, yaml.safe_load(f) or {})
            cfg["_config_file"] = str(Path(c).resolve())
            break
    deep_merge(cfg, USER_OVERRIDES)
    if os.getenv("BRONZE_PATH"):
        cfg["paths"]["root"] = os.environ["BRONZE_PATH"]
    return cfg


def resolve_eia_key(cfg: dict):
    key = os.getenv("EIA_API_KEY", "").strip()
    scope, name = cfg["eia"].get("secret_scope"), cfg["eia"].get("secret_key")
    if not key and scope and name:
        try:
            key = dbutils.secrets.get(scope, name).strip()  # noqa: F821
        except Exception:
            key = ""
    if not key:
        try:
            key = dbutils.widgets.get("eia_api_key").strip()  # noqa: F821
        except Exception:
            key = ""
    if not key:
        key = "8LwrtmTRmJpdFMpz7RpnkRcmLk7qGQQRnmKnn6HM"
    return None if (not key or key.startswith("PUT_YOUR")) else key


def get_spark():
    try:
        from pyspark.sql import SparkSession
        return SparkSession.getActiveSession()
    except Exception:
        return None


def _clean_col(c) -> str:
    return re.sub(r"[^0-9a-zA-Z_]+", "_", str(c).strip()).strip("_").lower()


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def write_sql_table(df: pd.DataFrame, table_name: str, mode: str, catalog: str, schema: str, sqlite_path: Path) -> str:
    df = df.copy()
    df.columns = [_clean_col(c) for c in df.columns]
    spark = get_spark()
    if spark is not None:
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
        writer = spark.createDataFrame(rows, T.StructType(fields)).write.mode(mode)
        if mode == "overwrite":
            writer = writer.option("overwriteSchema", "true")
        full_name = f"{catalog}.{schema}.{table_name}"
        writer.saveAsTable(full_name)
        return full_name

    with sqlite3.connect(sqlite_path) as con:
        df.to_sql(table_name, con, if_exists="replace" if mode == "overwrite" else "append", index=False)
    return f"sqlite:{table_name}"


class IngestionError(Exception):
    pass


class SkipSource(Exception):
    pass


@dataclass
class Context:
    cfg: dict
    session: requests.Session
    logger: logging.Logger
    run_id: str
    ingest_date: str
    root: Path
    raw_root: Path
    eia_key: str = None

    def secrets(self) -> list:
        return [s for s in (self.eia_key,) if s]

    def redact(self, text) -> str:
        text = str(text)
        for s in self.secrets():
            text = text.replace(s, "***")
        return text

    def write_table(self, df, table_name, mode="overwrite"):
        uc = self.cfg["unity_catalog"]
        if not uc.get("write_sql_tables", True):
            return None
        return write_sql_table(df, table_name, mode, uc["catalog"], uc["schema"], self.root / "warehouse_local.db")


def make_session(http_cfg: dict) -> requests.Session:
    session = requests.Session()
    retry = Retry(
        total=http_cfg["max_retries"],
        backoff_factor=http_cfg["backoff_factor"],
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
        respect_retry_after_header=True,
    )
    session.mount("https://", HTTPAdapter(max_retries=retry))
    return session


def setup_logger(raw_root: Path, run_id: str) -> logging.Logger:
    log_dir = raw_root / "_logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("ingestion")
    logger.setLevel(logging.INFO)
    logger.handlers.clear()
    fmt = logging.Formatter("%(asctime)s | %(levelname)-7s | %(message)s")
    for handler in (logging.StreamHandler(), logging.FileHandler(log_dir / f"ingestion_{run_id}.log", encoding="utf-8")):
        handler.setFormatter(fmt)
        logger.addHandler(handler)
    return logger


def year_coverage(df: pd.DataFrame, year_col: str, start: int, end: int) -> dict:
    empty = {"min_year": None, "max_year": None, "distinct_years": 0, "coverage_warning": "no data"}
    if year_col is None or year_col not in df.columns:
        return {**empty, "coverage_warning": "year column not found"}
    years = sorted({int(y) for y in pd.to_numeric(df[year_col], errors="coerce").dropna()})
    if not years:
        return empty
    missing = [y for y in range(start, end + 1) if y not in years]
    warning = f"missing {len(missing)} year(s): {missing[:5]}{'...' if len(missing) > 5 else ''}" if missing else None
    return {"min_year": years[0], "max_year": years[-1], "distinct_years": len(years), "coverage_warning": warning}


class BaseIngestor(ABC):
    source = ""
    table_name = ""

    def __init__(self, ctx: Context):
        self.ctx = ctx
        self.cfg = ctx.cfg
        self.log = ctx.logger

    @abstractmethod
    def extract(self, stage_dir: Path) -> dict:
        pass

    @abstractmethod
    def to_table_frame(self, files: list) -> pd.DataFrame:
        pass

    def year_column(self, df: pd.DataFrame):
        return None

    def http_get(self, url: str, params: dict) -> requests.Response:
        self.log.info("GET %s params=%s", url, self.ctx.redact(json.dumps(params, default=str)))
        resp = self.ctx.session.get(url, params=params, timeout=self.cfg["http"]["timeout_seconds"])
        resp.raise_for_status()
        return resp

    def save_response(self, path: Path, resp: requests.Response):
        path.write_text(self.ctx.redact(resp.content.decode("utf-8")), encoding="utf-8")

    @property
    def mock_allowed(self) -> bool:
        return bool(self.cfg.get("allow_mock_fallback", False))

    def run(self) -> dict:
        ctx = self.ctx
        entry = {
            "source": self.source,
            "status": "FAILED",
            "ingest_date": ctx.ingest_date,
            "started_at_utc": datetime.now(timezone.utc).isoformat(),
        }
        stage_dir = ctx.raw_root / "_staging" / f"{self.source}_{ctx.run_id}"
        try:
            stage_dir.mkdir(parents=True, exist_ok=True)
            res = self.extract(stage_dir)
            files = self._publish(stage_dir)
            file_entries = [
                {
                    "relative_path": p.relative_to(ctx.raw_root).as_posix(),
                    "path": str(p),
                    "bytes": p.stat().st_size,
                    "sha256": sha256_file(p),
                }
                for p in files
            ]
            combined = hashlib.sha256(
                "\n".join(f"{f['relative_path']}:{f['sha256']}" for f in file_entries).encode()
            ).hexdigest()
            entry.update({
                "status": "SUCCESS",
                "mode": res["mode"],
                "request_params": res["request_params"],
                "row_count": res["row_count"],
                "files": file_entries,
                "checksum_sha256": combined,
                **res.get("extra", {}),
            })
            self._post_publish(entry, files)
            self.log.info("[%s] SUCCESS mode=%s rows=%s files=%s", self.source, res["mode"], res["row_count"], len(files))
        except SkipSource as exc:
            entry.update({"status": "SKIPPED", "message": ctx.redact(exc)})
            self.log.warning("[%s] SKIPPED: %s", self.source, ctx.redact(exc))
        except Exception as exc:
            entry.update({"status": "FAILED", "error": ctx.redact(f"{type(exc).__name__}: {exc}")})
            self.log.error("[%s] FAILED: %s", self.source, entry["error"])
        finally:
            shutil.rmtree(stage_dir, ignore_errors=True)
            entry["finished_at_utc"] = datetime.now(timezone.utc).isoformat()
        return entry

    def _publish(self, stage_dir: Path) -> list:
        target = self.ctx.raw_root / self.source / f"ingest_date={self.ctx.ingest_date}"
        if target.exists():
            shutil.rmtree(target)
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.move(str(stage_dir), str(target))
        return sorted(p for p in target.rglob("*") if p.is_file())

    def _post_publish(self, entry: dict, files: list):
        years = self.cfg["years"]
        try:
            df = self.to_table_frame(files)
            entry.update(year_coverage(df, self.year_column(df), years["start"], years["end"]))
            tbl = df.copy()
            tbl["_source_mode"] = entry["mode"]
            tbl["_ingest_date"] = self.ctx.ingest_date
            tbl["_run_id"] = self.ctx.run_id
            entry["sql_table"] = self.ctx.write_table(tbl, self.table_name, "overwrite")
        except Exception as exc:
            entry["sql_error"] = self.ctx.redact(f"{type(exc).__name__}: {exc}")
            self.log.warning("[%s] SQL table/coverage step failed: %s", self.source, entry["sql_error"])


class EIAIngestor(BaseIngestor):
    source = "eia"
    table_name = "bronze_eia_energy"

    def year_column(self, df):
        return "period"

    def extract(self, stage_dir: Path) -> dict:
        c, years = self.cfg["eia"], self.cfg["years"]
        base_params = {
            "frequency": c["frequency"],
            "data[0]": "value",
            "facets[countryRegionId][]": c["country"],
            "start": str(years["start"]),
            "end": str(years["end"]),
            "length": c["page_size"],
        }
        if not self.ctx.eia_key:
            return self._mock(stage_dir, base_params)

        files, rows, page, offset = [], 0, 1, 0
        while True:
            resp = self.http_get(c["base_url"], {**base_params, "api_key": self.ctx.eia_key, "offset": offset})
            body = resp.json().get("response", {})
            data = body.get("data", [])
            if not data:
                if page == 1:
                    raise IngestionError("EIA returned no rows — check facets / years / API key")
                break
            path = stage_dir / f"eia_international_page_{page:04d}.json"
            self.save_response(path, resp)
            files.append(path)
            rows += len(data)
            total = int(body.get("total", rows))
            offset += c["page_size"]
            page += 1
            if offset >= total:
                break
        return {"mode": "live", "request_params": {**base_params, "endpoint": c["base_url"]},
                "row_count": rows, "files": files, "extra": {"pages": len(files), "total_reported": total}}

    def _mock(self, stage_dir: Path, base_params: dict) -> dict:
        if not self.mock_allowed:
            raise IngestionError("EIA_API_KEY is missing and allow_mock_fallback=false")
        self.log.warning("⚠️ EIA_API_KEY مش موجود — بيانات MOCK للتجربة بس")
        products = [
            ("mock-oil", "Petroleum and other liquids", 20.0, 0.4),
            ("mock-gas", "Natural gas", 30.0, 1.8),
            ("mock-coal", "Coal", 0.5, 0.0),
            ("mock-hydro", "Hydroelectricity", 13.0, 0.05),
            ("mock-ren", "Non-hydroelectric renewables", 0.1, 0.35),
        ]
        years = self.cfg["years"]
        data = [
            {
                "period": str(yr), "countryRegionId": "EGY", "countryRegionName": "Egypt",
                "productId": pid, "productName": pname, "activityId": "mock", "activityName": "Generation",
                "unit": "Billion Kilowatthours", "value": str(round(base + (yr - years["start"]) * growth, 2)),
            }
            for yr in range(years["start"], years["end"] + 1)
            for pid, pname, base, growth in products
        ]
        path = stage_dir / "eia_international_MOCK_page_0001.json"
        payload = {"response": {"total": len(data), "data": data}, "request": {"note": "MOCK"}, "apiVersion": "mock"}
        path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
        return {"mode": "mock_fallback", "request_params": {**base_params, "note": "MOCK"},
                "row_count": len(data), "files": [path], "extra": {"pages": 1}}

    def to_table_frame(self, files):
        frames = []
        for f in files:
            data = json.loads(f.read_text(encoding="utf-8")).get("response", {}).get("data", [])
            part = pd.DataFrame(data)
            part["_source_file"] = f.name
            frames.append(part)
        return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


class WorldBankIngestor(BaseIngestor):
    source = "worldbank"
    table_name = "bronze_worldbank_indicators"

    def year_column(self, df):
        return "date"

    def extract(self, stage_dir: Path) -> dict:
        c, years = self.cfg["worldbank"], self.cfg["years"]
        files, rows, non_null = [], 0, 0
        for ind in c["indicators"]:
            page = 1
            while True:
                params = {"format": "json", "date": f"{years['start']}:{years['end']}", "per_page": c["per_page"], "page": page}
                resp = self.http_get(f"{c['base_url']}/country/{c['country']}/indicator/{ind}", params)
                payload = resp.json()
                if not isinstance(payload, list) or len(payload) < 2:
                    raise IngestionError(f"unexpected World Bank response for {ind}: {str(payload)[:200]}")
                meta, data = payload[0], payload[1] or []
                path = stage_dir / f"worldbank_{ind}_page_{page:04d}.json"
                self.save_response(path, resp)
                files.append(path)
                rows += len(data)
                non_null += sum(1 for e in data if e.get("value") is not None)
                if page >= int(meta.get("pages", 1)):
                    break
                page += 1
        if rows == 0:
            raise IngestionError("World Bank returned no rows")
        return {
            "mode": "live",
            "request_params": {"endpoint": f"{c['base_url']}/country/{c['country']}/indicator/<id>",
                               "indicators": c["indicators"], "date": f"{years['start']}:{years['end']}",
                               "per_page": c["per_page"]},
            "row_count": rows, "files": files, "extra": {"non_null_rows": non_null},
        }

    def to_table_frame(self, files):
        rows = []
        for f in files:
            payload = json.loads(f.read_text(encoding="utf-8"))
            for e in (payload[1] or []) if isinstance(payload, list) and len(payload) > 1 else []:
                rows.append({
                    "indicator_id": (e.get("indicator") or {}).get("id"),
                    "indicator_name": (e.get("indicator") or {}).get("value"),
                    "country_id": (e.get("country") or {}).get("id"),
                    "country_name": (e.get("country") or {}).get("value"),
                    "country_iso3": e.get("countryiso3code"),
                    "date": e.get("date"),
                    "value": e.get("value"),
                    "unit": e.get("unit"),
                    "obs_status": e.get("obs_status"),
                    "decimal": e.get("decimal"),
                    "_source_file": f.name,
                })
        return pd.DataFrame(rows)


class IRENAIngestor(BaseIngestor):
    source = "irena"
    table_name = "bronze_irena_capacity"

    def year_column(self, df):
        return next((c for c in df.columns if str(c).strip().lower() == "year"), None)

    def extract(self, stage_dir: Path) -> dict:
        c = self.cfg["irena"]
        if not c.get("enabled", True):
            raise SkipSource("IRENA disabled in config.yaml")
        src = Path(self.cfg["paths"].get("irena_input_file") or (self.ctx.root / "irena_egypt_raw.csv"))
        if not src.exists():
            if self.mock_allowed:
                return self._mock(stage_dir, src)
            raise SkipSource(f"IRENA file not found: {src} (optional source)")

        dest = stage_dir / src.name
        shutil.copy2(src, dest)
        rows = len(pd.read_csv(dest, dtype=str))
        st = src.stat()
        return {
            "mode": "live_file",
            "request_params": {"input_file": str(src)},
            "row_count": rows,
            "files": [dest],
            "extra": {
                "source_file_sha256": sha256_file(src),
                "source_file_modified_utc": datetime.fromtimestamp(st.st_mtime, timezone.utc).isoformat(),
                "version_label": c.get("version_label"),
            },
        }

    def _mock(self, stage_dir: Path, src: Path) -> dict:
        self.log.warning("⚠️ ملف IRENA مش موجود (%s) — بيانات MOCK للتجربة بس", src)
        techs = [("Solar PV", 10.0, 45.0), ("Onshore Wind", 60.0, 32.0), ("Hydropower", 2745.0, 2.0), ("Bioenergy", 2.0, 1.5)]
        years = self.cfg["years"]
        rows = [
            {"Country": "Egypt", "Year": yr, "Technology": t, "Variable": "Electricity Installed Capacity",
             "Unit": "MW", "Value": round(base + (yr - years["start"]) * growth, 2)}
            for yr in range(years["start"], years["end"] + 1)
            for t, base, growth in techs
        ]
        dest = stage_dir / "irena_egypt_raw_MOCK.csv"
        pd.DataFrame(rows).to_csv(dest, index=False, encoding="utf-8")
        return {"mode": "mock_fallback", "request_params": {"input_file": None, "note": "MOCK"},
                "row_count": len(rows), "files": [dest], "extra": {}}

    def to_table_frame(self, files):
        df = pd.read_csv(files[0], dtype=str)
        df["_source_file"] = files[0].name
        return df


def write_manifest(ctx: Context, entries: list) -> Path:
    manifest_dir = ctx.raw_root / "_manifests"
    manifest_dir.mkdir(parents=True, exist_ok=True)
    statuses = [e["status"] for e in entries]
    overall = "FAILED" if "FAILED" in statuses else ("PARTIAL" if "SKIPPED" in statuses else "SUCCESS")
    manifest = {
        "run_id": ctx.run_id,
        "ingest_date": ctx.ingest_date,
        "overall_status": overall,
        "years": ctx.cfg["years"],
        "allow_mock_fallback": ctx.cfg["allow_mock_fallback"],
        "sources": entries,
    }
    text = json.dumps(manifest, ensure_ascii=False, indent=2, default=str)
    path = manifest_dir / f"ingestion_manifest_{ctx.run_id}.json"
    path.write_text(text, encoding="utf-8")
    (manifest_dir / "latest.json").write_text(text, encoding="utf-8")
    return path


def manifest_table_frame(ctx: Context, entries: list) -> pd.DataFrame:
    return pd.DataFrame([{
        "run_id": ctx.run_id,
        "ingest_date": ctx.ingest_date,
        "source": e["source"],
        "status": e["status"],
        "mode": e.get("mode"),
        "started_at_utc": e.get("started_at_utc"),
        "finished_at_utc": e.get("finished_at_utc"),
        "row_count": e.get("row_count"),
        "checksum_sha256": e.get("checksum_sha256"),
        "min_year": e.get("min_year"),
        "max_year": e.get("max_year"),
        "distinct_years": e.get("distinct_years"),
        "coverage_warning": e.get("coverage_warning"),
        "request_params": json.dumps(e.get("request_params"), default=str),
        "files_json": json.dumps([f["relative_path"] for f in e.get("files", [])]),
        "message": e.get("message") or e.get("error"),
    } for e in entries])


def main():
    load_dotenv()
    cfg = load_config()
    run_ts = datetime.now(timezone.utc)
    root = Path(cfg["paths"]["root"])
    raw_root = root / "raw"
    raw_root.mkdir(parents=True, exist_ok=True)
    run_id = f"{run_ts.strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:6]}"

    ctx = Context(
        cfg=cfg,
        session=make_session(cfg["http"]),
        logger=setup_logger(raw_root, run_id),
        run_id=run_id,
        ingest_date=run_ts.strftime("%Y-%m-%d"),
        root=root,
        raw_root=raw_root,
        eia_key=resolve_eia_key(cfg),
    )
    ctx.logger.info("Ingestion run %s | years %s-%s | root=%s", run_id, cfg["years"]["start"], cfg["years"]["end"], root)

    entries = [cls(ctx).run() for cls in (EIAIngestor, WorldBankIngestor, IRENAIngestor)]
    manifest_path = write_manifest(ctx, entries)
    try:
        ctx.write_table(manifest_table_frame(ctx, entries), "bronze_ingestion_manifest", "append")
    except Exception as exc:
        ctx.logger.warning("manifest SQL table failed: %s", ctx.redact(exc))

    print(f"\nIngestion finished — run {run_id}")
    for e in entries:
        line = f"[{ {'SUCCESS': '✔', 'SKIPPED': '–', 'FAILED': '✘'}[e['status']] }] {e['source']:<10} {e['status']:<8}"
        if e["status"] == "SUCCESS":
            line += f" ({e['mode']}): {e['row_count']} rows, years {e.get('min_year')}-{e.get('max_year')}"
        else:
            line += f" {e.get('message') or e.get('error')}"
        print(line)
        if e.get("coverage_warning"):
            print(f"      ⚠️ {e['coverage_warning']}")
    print(f"Manifest -> {manifest_path}")

    if any(e["status"] == "FAILED" for e in entries):
        raise RuntimeError("At least one source failed — see the manifest and log.")


main()
