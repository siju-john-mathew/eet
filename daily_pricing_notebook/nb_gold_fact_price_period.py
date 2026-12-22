# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "b44a5246-09cc-4d63-b172-21ec3a4a044b",
# META       "default_lakehouse_name": "lh_silver_ent",
# META       "default_lakehouse_workspace_id": "34642caa-efff-4248-ae8d-524260639c2b",
# META       "known_lakehouses": [
# META         {
# META           "id": "68ce4ca8-d59d-45ce-92ba-3ebb720cff12"
# META         },
# META         {
# META           "id": "b44a5246-09cc-4d63-b172-21ec3a4a044b"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC create schema if not exists lh_gold.fact

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# FACT 1 — fact_price_period (AUTO MULTI-SNAPSHOT, WIDE format)
#
# ============================================================
from pyspark.sql import functions as F
from datetime import date, timedelta, datetime
import pandas as pd
import calendar
from notebookutils import variableLibrary
VAR_LIB    = "eet-fabric-variable-library"
SILVER_ENT = notebookutils.variableLibrary.get(f"$(/**/{VAR_LIB}/silver_ent)")
LH_GOLD    = notebookutils.variableLibrary.get(f"$(/**/{VAR_LIB}/lh_gold)")

OUT_TABLE = "lh_gold.fact.fact_price_period"

SRC_CUSTOM         = f"{SILVER_ENT}.aspect.silver_daily_price_report"
SRC_PLATTS         = f"{SILVER_ENT}.platts.natgas_platts_code"
SRC_DFL            = f"{SILVER_ENT}.reuters.natgas_dated_and_dfl"
SRC_FX_FORWARD     = f"{SILVER_ENT}.reuters.natgas_forex_eur_usd"
SRC_NG_SETTLED     = f"{SILVER_ENT}.reuters.natgas_settled"
SRC_NG_FX_V3       = f"{SILVER_ENT}.reuters.natgas_eur_usd"
SRC_NG_RECKONER    = f"{SILVER_ENT}.platts.natgas_platts_reuters_reckoner"
SRC_ICIS_BENZENE   = f"{SILVER_ENT}.platts.benzene_data_price_forecast_short_te"
SRC_ICIS_PROPYLENE = f"{SILVER_ENT}.platts.propylene_data_price_forecast_short_te"
SRC_ICIS_ETHYLENE  = f"{SILVER_ENT}.platts.ethylene_data_price_forecast_short_te"

DIM_PRODUCT             = f"{LH_GOLD}.dim_tables.dim_product"
DIM_FORWARD_MARKER      = f"{LH_GOLD}.dim_tables.dim_forward_marker"
DIM_TIME_BUCKET         = f"{LH_GOLD}.dim_tables.dim_time_bucket"
DIM_EB_COEFFICIENTS     = f"{LH_GOLD}.dim_tables.dim_eb_shell_coefficients"
DIM_DATE_TABLE          = f"{LH_GOLD}.dim_tables.dim_date"

# ---- BUSINESS LOGIC / FORMULA WIRING (intentionally code-resident) ----
PROPYLENE_PURITY_FACTOR = 0.9885
CHEMICAL_COEFFICIENTS = {
    "PROPYLENE": {
        "naphtha": 1.6122,
        "constant": 135.57,
        "purity": 0.9885
    },
    "ETHYLENE": {
        "naphtha": 1.4898,
        "constant": 323.62
    },
    "BENZENE": {
        "constant": -911.6843606,
        "brent": 15.90053739,
        "naphtha": -5.185588389,
        "ethylene": 3.065738631,
        "propylene": -0.003971502
    }
}
ICIS_KEYS               = {1: "AAPZE00", 4: "AAPST00", 6: "AAUDC00"}
ICIS_NEEDS_FX           = {"AAPST00", "AAUDC00"}
ICIS_BOM_USES_FORWARD   = {6}
ICE_BRENT_KEY           = 8
EURO_USD_PRODUCT_NAME   = "Euro to USD"
EB_SHELL_PRODUCT_NAME   = "EB using Shell formula"
NG_FOREX_PRODUCT_NAME   = "NG from Forex Natgas file"
DATED_BRENT_CUSTOM_COL  = "dated_brent_platts_european_marketscan_mean"
NG_MMBTU_PER_MT  = 52.2
NG_SETTLE_SCALE  = 10.0
EB_INPUT_PRODUCTS = {
    "fo35":     "Fuel Oil 3.5% Barges FOB Rotterdam",
    "bz":       "Benzene CP - ICIS",
    "gasoline": "Gasoline 10ppmS CIF NWE Cargo",
    "vgo":      "VGO 0.5% NWE fob",
    "c2":       "Ethylene CP - ICIS",
}
EXPECTED_FACT1_COUNT = 23   # guard: still expect 23 Fact-1 products


# ------------------------------------------------------------
# STEP 1 — Discover snapshots
# ------------------------------------------------------------
print("Discovering available snapshots in Silver...")
common_snapshots = None
required_tables = [SRC_CUSTOM, SRC_DFL, SRC_FX_FORWARD, SRC_NG_SETTLED,
                   SRC_NG_FX_V3, SRC_NG_RECKONER,
                   SRC_ICIS_BENZENE, SRC_ICIS_PROPYLENE, SRC_ICIS_ETHYLENE]
for tbl in required_tables:
    snaps = (spark.read.table(tbl).select("snapshot_date").distinct()
               .toPandas()["snapshot_date"]
               .apply(lambda x: x.date() if hasattr(x, "date") else x).tolist())
    snap_set = set(snaps)
    print(f"  {tbl}: {len(snap_set)} snapshots")
    common_snapshots = snap_set if common_snapshots is None else common_snapshots & snap_set

try:
    already_loaded = set(spark.read.table(OUT_TABLE).select("snapshot_date").distinct()
                          .toPandas()["snapshot_date"]
                          .apply(lambda x: x.date() if hasattr(x,"date") else x).tolist())
    print(f"\nAlready in {OUT_TABLE}: {len(already_loaded)} snapshots")
except Exception:
    already_loaded = set()
    print(f"\n{OUT_TABLE} doesn't exist yet — will create on first snapshot")

INCREMENTAL = True
to_process = sorted(common_snapshots - already_loaded) if INCREMENTAL else sorted(common_snapshots)
print(f"\nWill process {len(to_process)} snapshots: {to_process}\n")


# ------------------------------------------------------------
# STEP 2 — Load once
# ------------------------------------------------------------
# Holiday set (UK AND India) from dim_date.
hol_pdf = (spark.read.table(DIM_DATE_TABLE)
             .filter(F.col("is_uk_bank_holiday") == True)
             .select("full_date").toPandas())
uk_holidays = set(pd.to_datetime(hol_pdf["full_date"]).dt.date)


def is_workday(d): return d.weekday() < 5 and d not in uk_holidays
def workday_offset(d, n):
    step = 1 if n > 0 else -1
    cur, moves = d, abs(n)
    while moves > 0:
        cur += timedelta(days=step)
        if is_workday(cur): moves -= 1
    return cur
def first_wd_of_month(y, m):
    cur = date(y, m, 1)
    while not is_workday(cur): cur += timedelta(days=1)
    return cur
def last_day_of_month(y, m):
    return date(y, m, calendar.monthrange(y, m)[1])
def add_months(d, n):
    total = d.month - 1 + n
    return date(d.year + total // 12, total % 12 + 1, 1)

# ---- dim_product: now filter by is_fact1 flag (was FACT1_PRODUCT_NAMES) ----
dim_product_full = spark.read.table(DIM_PRODUCT).toPandas()
assert "is_fact1" in dim_product_full.columns, (
    "dim_product is missing column `is_fact1`. Add it and set TRUE for the 23 Fact-1 "
    "products before running (UAT migration step)."
)
dim_product = dim_product_full[dim_product_full["is_fact1"] == True].reset_index(drop=True)
assert len(dim_product) == EXPECTED_FACT1_COUNT, (
    f"Expected {EXPECTED_FACT1_COUNT} Fact-1 products (is_fact1=TRUE), got {len(dim_product)}. "
    "Check dim_product.is_fact1 population."
)

dim_forward_marker = spark.read.table(DIM_FORWARD_MARKER).toPandas()

# ---- dim_time_bucket: now ordered by sort_order (was hardcoded BUCKETS) ----
dim_time_bucket = spark.read.table(DIM_TIME_BUCKET).toPandas()
assert "sort_order" in dim_time_bucket.columns, (
    "dim_time_bucket is missing column `sort_order`. Add it (1..19 in display order) "
    "before running (UAT migration step)."
)
dim_time_bucket = dim_time_bucket.sort_values("sort_order").reset_index(drop=True)
# Derive the bucket ordering FROM the dim (replaces hardcoded BUCKETS list)
BUCKETS = dim_time_bucket["bucket_code"].tolist()
assert BUCKETS[:4] == ["FTD","MTD","M-1","BOM"], (
    f"Unexpected bucket order from dim_time_bucket.sort_order: {BUCKETS[:6]}. "
    "Verify sort_order matches FTD,MTD,M-1,BOM,M+1..M+14,Full month."
)

fwd_col_map = dict(zip(dim_forward_marker["forward_marker_key"].astype(int),
                       dim_forward_marker["silver_custom_column"]))

eb_coef_pdf = spark.read.table(DIM_EB_COEFFICIENTS).toPandas()
EB = dict(zip(eb_coef_pdf["coefficient_name"], eb_coef_pdf["value"].astype(float)))


# ------------------------------------------------------------
# STEP 3 — Per-snapshot builder
# ------------------------------------------------------------
def build_fact1_for_snapshot(SNAPSHOT_DATE):
    BUSINESS_DATE = workday_offset(SNAPSHOT_DATE, -1)
    bd  = BUSINESS_DATE
    som = date(bd.year, bd.month, 1)
    prv = add_months(som, -1)
    prv_month_start = first_wd_of_month(prv.year, prv.month)
    cur_month_first = date(bd.year, bd.month, 1)

    bucket_targets = {
        "FTD": {"start": bd, "end": bd},
        "MTD": {"start": first_wd_of_month(bd.year, bd.month), "end": bd},
        "M-1": {"start": first_wd_of_month(prv.year, prv.month), "end": last_day_of_month(prv.year, prv.month)},
        "BOM": {"start": workday_offset(bd, 1), "end": workday_offset(bd, 1)},
    }
    for i in range(1, 15):
        t = add_months(som, i); fwd_wd = first_wd_of_month(t.year, t.month)
        bucket_targets[f"M+{i}"] = {"start": fwd_wd, "end": fwd_wd}
    bucket_targets["Full month"] = {"start": bd, "end": bd}

    custom_pdf = (spark.read.table(SRC_CUSTOM)
                    .filter(F.col("snapshot_date") == F.lit(SNAPSHOT_DATE)).toPandas())
    custom_pdf["date"] = pd.to_datetime(custom_pdf["date"], errors="coerce").dt.date

    platts_pdf = (spark.read.table(SRC_PLATTS)
                    .filter(F.col("snapshot_date") == F.lit(SNAPSHOT_DATE)).toPandas())
    platts_pdf["AssessDate"] = pd.to_datetime(platts_pdf["AssessDate"], errors="coerce").dt.date
    platts_pdf = platts_pdf.drop_duplicates(subset=["AssessDate"], keep="first")

    dfl_pdf = (spark.read.table(SRC_DFL)
                 .filter(F.col("snapshot_date") == F.lit(SNAPSHOT_DATE)).toPandas())
    dfl_pdf["ym"] = pd.to_datetime(dfl_pdf["year_month"], errors="coerce").dt.strftime("%Y-%m")
    dfl_map = {r["ym"]: float(r["DFL_Reuters"]) for _, r in dfl_pdf.iterrows()
               if pd.notna(r["DFL_Reuters"]) and pd.notna(r["ym"])}

    fx_fwd_pdf = (spark.read.table(SRC_FX_FORWARD)
                    .filter(F.col("snapshot_date") == F.lit(SNAPSHOT_DATE)).toPandas())
    fx_by_proj = {r["projection"]: float(r["Settle"]) for _, r in fx_fwd_pdf.iterrows()
                  if pd.notna(r["Settle"])}

    ng_fx_pdf = (spark.read.table(SRC_NG_FX_V3)
                   .filter(F.col("snapshot_date") == F.lit(SNAPSHOT_DATE))
                   .select("date", "EUR_Bid_Close", "GBP_Bid_Close").toPandas())
    ng_fx_pdf["date"]          = pd.to_datetime(ng_fx_pdf["date"], errors="coerce").dt.date
    ng_fx_pdf["EUR_Bid_Close"] = pd.to_numeric(ng_fx_pdf["EUR_Bid_Close"], errors="coerce")
    ng_fx_pdf["GBP_Bid_Close"] = pd.to_numeric(ng_fx_pdf["GBP_Bid_Close"], errors="coerce")
    fx_eur_pdf = ng_fx_pdf.dropna(subset=["date","EUR_Bid_Close"]).drop_duplicates(subset=["date"])
    fx_spot_by_date = dict(zip(fx_eur_pdf["date"], fx_eur_pdf["EUR_Bid_Close"]))
    ng_gbp_pdf_clean = ng_fx_pdf.dropna(subset=["date","GBP_Bid_Close"]).drop_duplicates(subset=["date"])
    ng_gbp_by_date = dict(zip(ng_gbp_pdf_clean["date"], ng_gbp_pdf_clean["GBP_Bid_Close"]))

    if BUSINESS_DATE not in fx_spot_by_date:
        print(f"  WARNING: spot FX missing for BD={BUSINESS_DATE} — Euro_USD cells will be NULL for {SNAPSHOT_DATE}")

    ng_settle_pdf = (spark.read.table(SRC_NG_SETTLED)
                       .filter(F.col("snapshot_date") == F.lit(SNAPSHOT_DATE))
                       .select("Timestamp","SETTLE").toPandas())
    ng_settle_pdf["date"] = pd.to_datetime(ng_settle_pdf["Timestamp"], errors="coerce").dt.date
    ng_settle_pdf["SETTLE"] = pd.to_numeric(ng_settle_pdf["SETTLE"], errors="coerce")
    ng_settle_by_date = dict(zip(ng_settle_pdf["date"], ng_settle_pdf["SETTLE"]))

    ng_reck_pdf = (spark.read.table(SRC_NG_RECKONER)
                     .filter(F.col("snapshot_date") == F.lit(SNAPSHOT_DATE))
                     .select("projection","value").toPandas())
    ng_reck_pdf["value"] = pd.to_numeric(ng_reck_pdf["value"], errors="coerce")
    ng_reck_by_proj = dict(zip(ng_reck_pdf["projection"], ng_reck_pdf["value"]))

    def load_icis_ccy(tbl, code, currency):
        pdf = (spark.read.table(tbl)
                 .filter(F.col("associatedplattssymbol") == code)
                 .filter(F.col("snapshot_date") == F.lit(SNAPSHOT_DATE))
                 .filter(F.col("currency") == currency).toPandas())
        pdf["ym"] = pd.to_datetime(pdf["period"], errors="coerce").dt.strftime("%Y-%m")
        pdf = pdf.dropna(subset=["ym"]).drop_duplicates(subset=["ym"])
        return dict(zip(pdf["ym"], pdf["value"].astype(float)))

    icis_usd = {
        "AAPZE00": load_icis_ccy(SRC_ICIS_BENZENE,   "AAPZE00", "USD"),
        "AAPST00": load_icis_ccy(SRC_ICIS_PROPYLENE, "AAPST00", "USD"),
        "AAUDC00": load_icis_ccy(SRC_ICIS_ETHYLENE,  "AAUDC00", "USD"),
    }
    icis_eur = {
        "AAPZE00": load_icis_ccy(SRC_ICIS_BENZENE,   "AAPZE00", "EUR"),
        "AAPST00": load_icis_ccy(SRC_ICIS_PROPYLENE, "AAPST00", "EUR"),
        "AAUDC00": load_icis_ccy(SRC_ICIS_ETHYLENE,  "AAUDC00", "EUR"),
    }

    def march_avg_fx():
        from_d = bucket_targets["M-1"]["start"]; to_d = bucket_targets["M-1"]["end"]
        rates = [v for d, v in fx_spot_by_date.items() if from_d <= d <= to_d]
        return (sum(rates) / len(rates)) if rates else None
    def mtd_window_avg_fx():
        from_d = bucket_targets["MTD"]["start"]; to_d = BUSINESS_DATE
        rates = [v for d, v in fx_spot_by_date.items() if from_d <= d <= to_d]
        return (sum(rates) / len(rates)) if rates else None
    def fx_for_bucket(bcode, pk=None):
        if bcode in ("FTD", "Full month"): return fx_spot_by_date.get(BUSINESS_DATE)
        if bcode == "MTD": return mtd_window_avg_fx()
        if bcode == "M-1": return march_avg_fx()
        if bcode == "BOM":
            if pk in ICIS_BOM_USES_FORWARD: return fx_by_proj.get("BOM")
            return mtd_window_avg_fx()
        if bcode.startswith("M+"): return fx_by_proj.get(f"M{bcode.replace('M+', '')}")
        return None
    def euro_to_usd_value(bcode):
        if bcode in ("FTD", "MTD"): return fx_spot_by_date.get(BUSINESS_DATE)
        if bcode == "M-1": return march_avg_fx()
        if bcode == "BOM": return fx_by_proj.get("BOM")
        if bcode.startswith("M+"): return fx_by_proj.get(f"M{bcode.replace('M+', '')}")
        return None
    def ng_forex_value(bcode):
        if bcode == "FTD":
            settle = ng_settle_by_date.get(BUSINESS_DATE)
            prev_wd = workday_offset(BUSINESS_DATE, -1)
            gbp = ng_gbp_by_date.get(prev_wd)
            if settle is None or gbp is None: return None
            return (settle / NG_SETTLE_SCALE) * gbp * NG_MMBTU_PER_MT
        if bcode == "MTD":
            month_tag = date(bd.year, bd.month, 1)
            settles = [v for d, v in ng_settle_by_date.items() if date(d.year, d.month, 1) == month_tag]
            gbps    = [v for d, v in ng_gbp_by_date.items()    if date(d.year, d.month, 1) == month_tag]
            if not settles or not gbps: return ng_forex_value("FTD")
            return (sum(settles)/len(settles)/NG_SETTLE_SCALE) * (sum(gbps)/len(gbps)) * NG_MMBTU_PER_MT
        if bcode == "M-1":
            from_d = bucket_targets["M-1"]["start"]; to_d = bucket_targets["M-1"]["end"]
            settles = [v for d, v in ng_settle_by_date.items() if from_d <= d <= to_d and is_workday(d)]
            gbps    = [v for d, v in ng_gbp_by_date.items()    if from_d <= d <= to_d and is_workday(d)]
            if not settles or not gbps: return None
            return (sum(settles)/len(settles)/NG_SETTLE_SCALE) * (sum(gbps)/len(gbps)) * NG_MMBTU_PER_MT
        if bcode == "BOM":
            v = ng_reck_by_proj.get("BOM"); return v * NG_MMBTU_PER_MT if v is not None else None
        if bcode.startswith("M+"):
            n = int(bcode.replace("M+", "")); proj_key = f"M{min(n, 13)}"
            v = ng_reck_by_proj.get(proj_key); return v * NG_MMBTU_PER_MT if v is not None else None
        return None
    def cust_point(col, d):
        if not col or col not in custom_pdf.columns or d is None: return None
        r = custom_pdf[custom_pdf["date"] == d]
        if r.empty: return None
        v = r[col].iloc[0]
        if pd.isna(v) or (isinstance(v, str) and v.strip().lower() == "nan"): return 0.0
        return float(v)
    def cust_avg(col, s, e):
        if not col or col not in custom_pdf.columns: return None
        r = custom_pdf[(custom_pdf["date"] >= s) & (custom_pdf["date"] <= e)]
        v = pd.to_numeric(r[col], errors="coerce").dropna()
        return float(v.mean()) if not v.empty else None
    def platts_avg(code, s, e):
        if not code or code not in platts_pdf.columns: return None
        r = platts_pdf[(platts_pdf["AssessDate"] >= s) & (platts_pdf["AssessDate"] <= e)]
        v = pd.to_numeric(r[code], errors="coerce").dropna()
        return float(v.mean()) if not v.empty else None
    def platts_point(code, d):
        if not code or code not in platts_pdf.columns or d is None: return None
        r = platts_pdf[platts_pdf["AssessDate"] == d]
        if r.empty: return None
        v = pd.to_numeric(r[code], errors="coerce").dropna()
        return float(v.iloc[0]) if not v.empty else None
    def icis_usd_at(code, d):
        if d is None: return None
        return icis_usd.get(code, {}).get(d.strftime("%Y-%m"))
    def icis_eur_at(code, d):
        if d is None: return None
        return icis_eur.get(code, {}).get(d.strftime("%Y-%m"))
    def dfl_at(d):
        if d is None: return 0.0
        return dfl_map.get(d.strftime("%Y-%m"), 0.0)
    def thirty_wd_avg(col, business_date):
        if not col or col not in custom_pdf.columns: return None
        end = workday_offset(business_date, -1); start = workday_offset(end, -29)
        r = custom_pdf[(custom_pdf["date"] >= start) & (custom_pdf["date"] <= end)]
        v = pd.to_numeric(r[col], errors="coerce").dropna()
        return float(v.mean()) if not v.empty else None
    def eb_shell_formula(fo35, bz, gasoline, vgo, c2):
        if any(v is None for v in (fo35, bz, gasoline, vgo, c2)): return None
        part1 = EB["c2_yield"] * (EB["sfr"] * fo35 - EB["quality_penalty"] - EB["freight_to_ara"])
        part2 = EB["c6_yield"] * (bz - EB["frt_from_refinery_to_ara"])
        part3 = -EB["mogas_comp_yield"] * (gasoline - EB["discount"])
        part4 = -EB["peb_res_yield"] * vgo
        part5 = (EB["refinery_fixed_cost"] + EB["refinery_ovc"]
                 + EB["refinery_maintenance"] + EB["overall_premium_factor"])
        proc_fee_raw = EB["c2_yield"] * (c2 - EB["sfr"] * fo35) / 2 - 35
        proc_fee = min(max(proc_fee_raw, 20), 120)
        return part1 + part2 + part3 + part4 + part5 + proc_fee

    results = []
    for _, p in dim_product.iterrows():
        pk           = int(p["product_key"])
        product_name = p["product_name"]
        platts_code  = p["product_code"]
        cust_col     = p["silver_custom_column"]
        fwd_key      = p["forward_marker_key"]
        fwd_col      = fwd_col_map.get(int(fwd_key)) if pd.notna(fwd_key) else None
        if product_name == EB_SHELL_PRODUCT_NAME: continue
        prem_key = p.get("forward_premium_marker_key")
        prem_col = fwd_col_map.get(int(prem_key)) if pd.notna(prem_key) else None
        premium = None
        if prem_col is not None and cust_col is not None:
            own_30 = thirty_wd_avg(cust_col, BUSINESS_DATE)
            mkt_30 = thirty_wd_avg(prem_col, BUSINESS_DATE)
            if own_30 is not None and mkt_30 is not None:
                premium = own_30 - mkt_30
        for _, b in dim_time_bucket.iterrows():
            bcode = b["bucket_code"]; tgt = bucket_targets[bcode]
            price = None
            if pk in ICIS_KEYS:
                code = ICIS_KEYS[pk]
                mtd_start = bucket_targets["MTD"]["start"]
                m1_start  = bucket_targets["M-1"]["start"]; m1_end = bucket_targets["M-1"]["end"]
                if bcode in ("FTD", "MTD"):
                    price = platts_avg(code, mtd_start, BUSINESS_DATE)
                    if price is None: price = icis_usd_at(code, cur_month_first)
                    elif code in ICIS_NEEDS_FX:
                        fx = fx_for_bucket(bcode, pk)
                        if fx is not None: price = price * fx
                elif bcode == "M-1":
                    price = platts_avg(code, m1_start, m1_end)
                    if price is None: price = icis_usd_at(code, m1_start)
                    elif code in ICIS_NEEDS_FX:
                        fx = fx_for_bucket(bcode, pk)
                        if fx is not None: price = price * fx
                elif bcode == "BOM":
                    price = platts_avg(code, mtd_start, BUSINESS_DATE)
                    if price is None: price = icis_usd_at(code, cur_month_first)
                    elif code in ICIS_NEEDS_FX:
                        fx = fx_for_bucket(bcode, pk)
                        if fx is not None: price = price * fx
                elif bcode.startswith("M+"):
                    if code in ICIS_NEEDS_FX:
                        v = icis_eur_at(code, tgt["start"])
                        if v is not None:
                            fx = fx_for_bucket(bcode, pk)
                            v = v * fx if fx is not None else None
                        price = v
                    else:
                        price = icis_usd_at(code, tgt["start"])
                if pk == 4 and price is not None:
                    price = price * PROPYLENE_PURITY_FACTOR
            elif product_name == EURO_USD_PRODUCT_NAME:
                price = euro_to_usd_value(bcode)
            elif product_name == NG_FOREX_PRODUCT_NAME:
                price = ng_forex_value(bcode)
            elif pk == ICE_BRENT_KEY:
                if bcode == "FTD": price = cust_point(cust_col, BUSINESS_DATE)
                elif bcode == "MTD": price = cust_avg(cust_col, bucket_targets["MTD"]["start"], BUSINESS_DATE)
                elif bcode == "M-1": price = cust_avg(cust_col, bucket_targets["M-1"]["start"], bucket_targets["M-1"]["end"])
                elif bcode == "BOM" or bcode.startswith("M+"):
                    base = cust_point(DATED_BRENT_CUSTOM_COL, tgt["start"])
                    if base is not None: price = base - dfl_at(tgt["start"])
            elif cust_col is not None:
                if bcode == "FTD": price = cust_point(cust_col, BUSINESS_DATE)
                elif bcode == "MTD": price = cust_avg(cust_col, bucket_targets["MTD"]["start"], BUSINESS_DATE)
                elif bcode == "M-1": price = cust_avg(cust_col, bucket_targets["M-1"]["start"], bucket_targets["M-1"]["end"])
                elif bcode == "BOM" or bcode.startswith("M+"):
                    base = cust_point(fwd_col, tgt["start"])
                    if base is not None:
                        price = base + premium if premium is not None else base
            elif platts_code is not None and platts_code in platts_pdf.columns:
                if bcode == "FTD": price = platts_point(platts_code, BUSINESS_DATE)
                elif bcode == "MTD": price = platts_avg(platts_code, bucket_targets["MTD"]["start"], BUSINESS_DATE)
                elif bcode == "M-1": price = platts_avg(platts_code, bucket_targets["M-1"]["start"], bucket_targets["M-1"]["end"])
            results.append({"product_key": pk, "bucket_code": bcode, "price_value": price})

    fact_long_pass1 = pd.DataFrame(results)
    name_to_pk_lookup = dict(zip(dim_product["product_name"], dim_product["product_key"].astype(int)))
    def lookup_value(product_name, bcode):
        pk = name_to_pk_lookup.get(product_name)
        if pk is None: return None
        row = fact_long_pass1[(fact_long_pass1["product_key"] == pk) &
                              (fact_long_pass1["bucket_code"] == bcode)]
        if row.empty: return None
        v = row["price_value"].iloc[0]
        return None if pd.isna(v) else float(v)
    eb_pk_row = dim_product[dim_product["product_name"] == EB_SHELL_PRODUCT_NAME]
    if not eb_pk_row.empty:
        eb_pk = int(eb_pk_row.iloc[0]["product_key"])
        for _, b in dim_time_bucket.iterrows():
            bcode = b["bucket_code"]
            if bcode == "Full month":
                results.append({"product_key": eb_pk, "bucket_code": bcode, "price_value": None}); continue
            fo35     = lookup_value(EB_INPUT_PRODUCTS["fo35"], bcode)
            bz       = lookup_value(EB_INPUT_PRODUCTS["bz"], bcode)
            gasoline = lookup_value(EB_INPUT_PRODUCTS["gasoline"], bcode)
            vgo      = lookup_value(EB_INPUT_PRODUCTS["vgo"], bcode)
            c2       = lookup_value(EB_INPUT_PRODUCTS["c2"], bcode)
            results.append({"product_key": eb_pk, "bucket_code": bcode,
                            "price_value": eb_shell_formula(fo35, bz, gasoline, vgo, c2)})

    fact_long = pd.DataFrame(results)
    prev_day = BUSINESS_DATE - timedelta(days=1)
    elapsed = prev_day.day
    days_in_month = calendar.monthrange(BUSINESS_DATE.year, BUSINESS_DATE.month)[1]
    remaining = days_in_month - elapsed
    mtd_lkp = fact_long[fact_long["bucket_code"] == "MTD"].groupby("product_key")["price_value"].first()
    bom_lkp = fact_long[fact_long["bucket_code"] == "BOM"].groupby("product_key")["price_value"].first()
    for idx in fact_long[fact_long["bucket_code"] == "Full month"].index:
        pk = fact_long.at[idx, "product_key"]
        m = mtd_lkp.get(pk); n = bom_lkp.get(pk)
        if pd.notna(m) and pd.notna(n):
            fact_long.at[idx, "price_value"] = (m * elapsed + n * remaining) / days_in_month

    # ------------------------------------------------------------
    # BEP FORWARD PRICE CALCULATIONS
    # ------------------------------------------------------------
    coefficients = CHEMICAL_COEFFICIENTS
    def chemical_source(product_name, bucket):

        matching = dim_product[
            dim_product["product_name"]
            .astype(str)
            .str.strip()
            .str.casefold() == product_name.casefold()
        ]

        if len(matching) != 1:
            raise ValueError(
                f"Expected one product named {product_name}; "
                f"found {len(matching)}"
            )

        source_pk = int(matching.iloc[0]["product_key"])

        rows = fact_long[
            (fact_long["product_key"] == source_pk) &
            (fact_long["bucket_code"] == bucket)
        ]

        if len(rows) != 1 or pd.isna(
            rows.iloc[0]["price_value"]
        ):
            raise ValueError(
                f"Missing {product_name}, {bucket}, "
                f"snapshot {SNAPSHOT_DATE}"
            )

        return float(rows.iloc[0]["price_value"])

    chemical_updates = []

    for month_number in range(1, 15):

        bucket = f"M+{month_number}"

        source_bucket = (
            "Full month"
            if month_number == 1
            else f"M+{month_number - 1}"
        )

        naphtha = chemical_source(
            "Naphtha Cargoes CIF NWE",
            source_bucket
        )

        brent = chemical_source(
            "Dated Brent",
            source_bucket
        )

        fx = fx_for_bucket(bucket)

        if fx is None or pd.isna(fx):
            raise ValueError(
                f"Missing EUR/USD FX for {bucket}, "
                f"snapshot {SNAPSHOT_DATE}"
            )

        p = coefficients["PROPYLENE"]
        e = coefficients["ETHYLENE"]
        z = coefficients["BENZENE"]

        # Excel rows 37 and 38:
        # Intermediate values before FX conversion

        propylene_intermediate = (
            p["naphtha"] * naphtha +
            p["constant"]
        )

        ethylene_intermediate = (
            e["naphtha"] * naphtha +
            e["constant"]
        )

        # Final Propylene and Ethylene values

        propylene = (
            propylene_intermediate *
            float(fx) *
            p["purity"]
        )

        ethylene = (
            ethylene_intermediate *
            float(fx)
        )

        # Excel row 39:
        # Benzene uses intermediate chemical values,
        # not FX-converted final values.

        benzene = (
            z["constant"] +
            z["brent"] * brent +
            z["naphtha"] * naphtha +
            z["ethylene"] * ethylene_intermediate +
            z["propylene"] * propylene_intermediate
        )

        for pk, value in [
            (4, propylene),
            (6, ethylene),
            (1, benzene)
        ]:

            mask = (
                (fact_long["product_key"] == pk) &
                (fact_long["bucket_code"] == bucket)
            )

            if mask.sum() != 1:
                raise ValueError(
                    f"Expected one row for product {pk}, "
                    f"bucket {bucket}"
                )

            chemical_updates.append((mask, value))

    for mask, value in chemical_updates:
        fact_long.loc[mask, "price_value"] = value            
    fact_long["snapshot_date"] = SNAPSHOT_DATE
    fact_long["business_date"] = BUSINESS_DATE
    return fact_long


# ------------------------------------------------------------
# STEP 4 — Process → pivot → upsert
# ------------------------------------------------------------
all_dfs = []
for snap in to_process:
    print(f"Building snapshot {snap} ...", end=" ")
    df = build_fact1_for_snapshot(snap)
    if df is None:
        print("SKIPPED"); continue
    all_dfs.append(df)
    print(f"{len(df)} rows")

if all_dfs:
    combined_long = pd.concat(all_dfs, ignore_index=True)
    wide_df = combined_long.pivot_table(
        index=["snapshot_date", "business_date", "product_key"],
        columns="bucket_code", values="price_value", aggfunc="first",
    ).reset_index()
    wide_df.columns.name = None
    wide_df = wide_df.merge(dim_product[["product_key","product_name"]],
                            on="product_key", how="left")
    wide_df["created_at"] = datetime.now()
    wide_df = wide_df.rename(columns={"Full month": "Full_month"})
    # Output column order now derived from dim-driven BUCKETS (sort_order)
    BUCKETS_OUT = [b if b != "Full month" else "Full_month" for b in BUCKETS]
    wide_df = wide_df[
        ["snapshot_date","business_date","product_key","product_name"]
        + BUCKETS_OUT + ["created_at"]
    ]
    print(f"\nPivoted to {len(wide_df)} wide rows ({len(to_process)} snapshots × {EXPECTED_FACT1_COUNT} products)")

    wide_sdf = spark.createDataFrame(wide_df)
    table_exists = spark._jsparkSession.catalog().tableExists(OUT_TABLE)
    if table_exists:
        existing_cols = set(spark.read.table(OUT_TABLE).columns)
        new_cols = set(wide_sdf.columns)
        if existing_cols != new_cols:
            print(f"  Schema mismatch — dropping old table.")
            spark.sql(f"DROP TABLE IF EXISTS {OUT_TABLE}")
            table_exists = False
    if not table_exists:
        wide_sdf.write.format("delta").mode("overwrite") \
            .partitionBy("snapshot_date").saveAsTable(OUT_TABLE)
        print(f" Created {OUT_TABLE} with {len(wide_df)} rows")
    else:
        wide_sdf.createOrReplaceTempView("_staging_fact1_wide")
        spark.sql(f"""
            MERGE INTO {OUT_TABLE} AS target
            USING _staging_fact1_wide AS source
            ON  target.snapshot_date = source.snapshot_date
            AND target.business_date = source.business_date
            AND target.product_key   = source.product_key
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """)
        print(f" Upserted {len(wide_df)} rows for {len(to_process)} snapshots")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark",
# META   "frozen": false,
# META   "editable": true
# META }
