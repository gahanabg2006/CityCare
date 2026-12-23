"""Download and prepare the shared CityCare NYC 311 (2024) sample dataset.

Outputs inside c:/Users/HP/CityCare/dataset/:
  - citycare_311.csv
  - data_quality_report.txt
  - dataset_info.json
"""

from __future__ import annotations

import calendar
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import requests

BASE_URL = "https://data.cityofnewyork.us/resource/erm2-nwe9.json"
METADATA_URL = "https://data.cityofnewyork.us/api/views/erm2-nwe9.json"
OUTPUT_DIR = Path(r"c:\Users\HP\CityCare\dataset")

TARGET_TOTAL_RECORDS = 50_000
WINDOWS_PER_MONTH = 10
PAGE_SIZE = 500
REQUEST_DELAY_SEC = 0.12
MAX_RETRIES = 6
TIMEOUT_SEC = 60

# Verified directly from https://data.cityofnewyork.us/api/views/erm2-nwe9.json
SELECTED_COLUMNS = [
    "unique_key",
    "created_date",
    "closed_date",
    "agency",
    "agency_name",
    "complaint_type",
    "descriptor",
    "status",
    "borough",
    "incident_zip",
    "latitude",
    "longitude",
]

# Hours rotated across the 10 windows per month for broad time-of-day coverage
WINDOW_HOURS = [0, 3, 6, 8, 10, 12, 15, 17, 20, 22]


def make_session() -> requests.Session:
    session = requests.Session()
    session.headers.update(
        {
            "User-Agent": "CityCare-Hackathon-DataLoader/1.0 (NYC-311-2024-Sample)",
            "Accept": "application/json",
        }
    )
    return session


def request_json(
    session: requests.Session,
    url: str,
    params: dict[str, Any] | None = None,
) -> tuple[Any, dict[str, str]]:
    """GET JSON with exponential backoff handling 429 rate limits and transient errors."""
    last_err: Exception | None = None
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            resp = session.get(url, params=params, timeout=TIMEOUT_SEC)
            if resp.status_code == 429:
                retry_after = resp.headers.get("Retry-After")
                wait = float(retry_after) if retry_after and retry_after.isdigit() else min(60.0, 2.0**attempt)
                print(f"[RATE LIMIT 429] Waiting {wait:.1f}s (attempt {attempt}/{MAX_RETRIES})...", flush=True)
                time.sleep(wait)
                continue
            if 500 <= resp.status_code < 600:
                wait = min(30.0, 1.5 * (2 ** (attempt - 1)))
                print(f"[HTTP {resp.status_code}] Retrying in {wait:.1f}s (attempt {attempt}/{MAX_RETRIES})...", flush=True)
                time.sleep(wait)
                continue
            resp.raise_for_status()
            return resp.json(), dict(resp.headers)
        except (requests.RequestException, ValueError) as exc:
            last_err = exc
            wait = min(30.0, 1.5 * (2 ** (attempt - 1)))
            print(f"[ERROR] {exc} — retrying in {wait:.1f}s (attempt {attempt}/{MAX_RETRIES})...", flush=True)
            time.sleep(wait)
    raise RuntimeError(f"Request failed after {MAX_RETRIES} attempts: {url} | params={params} | err={last_err}")


def allocate_quotas(total: int, weights: list[int]) -> list[int]:
    """Largest-remainder proportional integer allocation summing exactly to `total`."""
    weight_sum = sum(weights)
    raw = [total * w / weight_sum for w in weights]
    floors = [int(x) for x in raw]
    remainder = total - sum(floors)
    order = sorted(range(len(weights)), key=lambda i: raw[i] - floors[i], reverse=True)
    for i in order[:remainder]:
        floors[i] += 1
    return floors


def fetch_window(
    session: requests.Session,
    start_iso: str,
    end_iso: str,
    target_count: int,
) -> list[dict[str, Any]]:
    """Fetch up to `target_count` records inside [start_iso, end_iso) with deterministic pagination."""
    rows: list[dict[str, Any]] = []
    offset = 0
    where_clause = f"created_date >= '{start_iso}' AND created_date < '{end_iso}'"
    select_clause = ",".join(SELECTED_COLUMNS)

    while len(rows) < target_count:
        batch_limit = min(PAGE_SIZE, target_count - len(rows))
        params = {
            "$select": select_clause,
            "$where": where_clause,
            "$order": "created_date ASC, unique_key ASC",
            "$limit": batch_limit,
            "$offset": offset,
        }
        data, _ = request_json(session, BASE_URL, params=params)
        if not data:
            break
        rows.extend(data)
        if len(data) < batch_limit:
            break
        offset += len(data)
        time.sleep(REQUEST_DELAY_SEC)
    return rows


def main() -> None:
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    session = make_session()
    started_at = datetime.now(timezone.utc)

    print("1) Fetching dataset metadata from NYC Open Data...", flush=True)
    meta, _ = request_json(session, METADATA_URL)
    api_columns = {c["fieldName"]: c for c in meta.get("columns", [])}
    missing_cols = [c for c in SELECTED_COLUMNS if c not in api_columns]
    if missing_cols:
        raise ValueError(f"Requested columns missing from API metadata: {missing_cols}")

    col_meta_summary = [
        {
            "field_name": c,
            "display_name": api_columns[c].get("name"),
            "api_data_type": api_columns[c].get("dataTypeName"),
            "description": (api_columns[c].get("description") or "").strip(),
        }
        for c in SELECTED_COLUMNS
    ]
    print(f"   Verified {len(SELECTED_COLUMNS)}/{len(SELECTED_COLUMNS)} API field names.", flush=True)

    print("2) Fetching 2024 monthly record counts for proportional stratification...", flush=True)
    monthly_counts_raw, _ = request_json(
        session,
        BASE_URL,
        params={
            "$select": "date_trunc_ym(created_date) AS month, count(*) AS cnt",
            "$where": "created_date >= '2024-01-01T00:00:00.000' AND created_date < '2025-01-01T00:00:00.000'",
            "$group": "month",
            "$order": "month ASC",
        },
    )
    monthly_totals = {int(r["month"][5:7]): int(r["cnt"]) for r in monthly_counts_raw}
    if sorted(monthly_totals.keys()) != list(range(1, 13)):
        raise RuntimeError(f"Expected 12 months in 2024, got: {sorted(monthly_totals.keys())}")

    month_weights = [monthly_totals[m] for m in range(1, 13)]
    month_quotas = allocate_quotas(TARGET_TOTAL_RECORDS, month_weights)
    print(f"   Total 2024 records in API: {sum(month_weights):,}", flush=True)
    print(f"   Target stratified sample:  {sum(month_quotas):,}", flush=True)

    print("3) Downloading records across 12 months × 10 time-distributed windows...", flush=True)
    all_rows: list[dict[str, Any]] = []
    window_log: list[dict[str, Any]] = []
    total_requests = 0

    for month_idx in range(1, 13):
        quota = month_quotas[month_idx - 1]
        days_in_month = calendar.monthrange(2024, month_idx)[1]
        window_quotas = allocate_quotas(quota, [1] * WINDOWS_PER_MONTH)
        next_year, next_month = (2025, 1) if month_idx == 12 else (2024, month_idx + 1)
        month_end_iso = f"{next_year:04d}-{next_month:02d}-01T00:00:00.000"

        month_fetched = 0
        # Spread start days evenly across the month (1..days_in_month)
        step = days_in_month / WINDOWS_PER_MONTH
        for w in range(WINDOWS_PER_MONTH):
            w_quota = window_quotas[w]
            day = min(days_in_month, max(1, int(round(1 + w * step + ((month_idx - 1) % 2) * 0.5))))
            hour = WINDOW_HOURS[(w + month_idx - 1) % len(WINDOW_HOURS)]
            start_iso = f"2024-{month_idx:02d}-{day:02d}T{hour:02d}:00:00.000"

            rows = fetch_window(session, start_iso, month_end_iso, w_quota)
            total_requests += max(1, (len(rows) + PAGE_SIZE - 1) // PAGE_SIZE)

            # Fallback if near month-end returned fewer rows than quota
            if len(rows) < w_quota:
                deficit = w_quota - len(rows)
                fb_start = f"2024-{month_idx:02d}-01T{(hour + 1) % 24:02d}:00:00.000"
                extra = fetch_window(session, fb_start, month_end_iso, deficit)
                total_requests += max(1, (len(extra) + PAGE_SIZE - 1) // PAGE_SIZE)
                rows.extend(extra)

            all_rows.extend(rows)
            month_fetched += len(rows)
            window_log.append(
                {
                    "month": f"2024-{month_idx:02d}",
                    "window": w + 1,
                    "start_iso": start_iso,
                    "quota": w_quota,
                    "fetched": len(rows),
                }
            )
            time.sleep(REQUEST_DELAY_SEC)

        print(
            f"   2024-{month_idx:02d}: fetched {month_fetched:,} / quota {quota:,} "
            f"(API month total: {monthly_totals[month_idx]:,})",
            flush=True,
        )

    raw_downloaded_count = len(all_rows)
    print(f"4) Raw downloaded records: {raw_downloaded_count:,} across ~{total_requests} API calls.", flush=True)

    # Build DataFrame preserving exact string representation initially to audit invalid values accurately
    df = pd.DataFrame(all_rows)
    for col in SELECTED_COLUMNS:
        if col not in df.columns:
            df[col] = pd.NA
    df = df[SELECTED_COLUMNS].copy()

    # Track empty/missing strings cleanly before casting
    raw_non_null_created = df["created_date"].notna() & (df["created_date"].astype(str).str.strip() != "")
    raw_non_null_closed = df["closed_date"].notna() & (df["closed_date"].astype(str).str.strip() != "")
    raw_non_null_lat = df["latitude"].notna() & (df["latitude"].astype(str).str.strip() != "")
    raw_non_null_lon = df["longitude"].notna() & (df["longitude"].astype(str).str.strip() != "")

    # Check exact duplicate rows & duplicate unique_key
    exact_duplicate_rows_before = int(df.duplicated().sum())
    df["unique_key"] = df["unique_key"].astype("string").str.strip()
    duplicate_unique_keys_removed = int(df.duplicated(subset=["unique_key"], keep="first").sum())
    df = df.drop_duplicates(subset=["unique_key"], keep="first").copy()

    # Audit string-to-datetime conversion on deduplicated frame
    dedup_raw_created_present = df["created_date"].notna() & (df["created_date"].astype(str).str.strip() != "")
    dedup_raw_closed_present = df["closed_date"].notna() & (df["closed_date"].astype(str).str.strip() != "")
    dedup_raw_lat_present = df["latitude"].notna() & (df["latitude"].astype(str).str.strip() != "")
    dedup_raw_lon_present = df["longitude"].notna() & (df["longitude"].astype(str).str.strip() != "")

    df["created_date"] = pd.to_datetime(df["created_date"], errors="coerce")
    df["closed_date"] = pd.to_datetime(df["closed_date"], errors="coerce")

    invalid_created_dates = int((dedup_raw_created_present & df["created_date"].isna()).sum())
    invalid_closed_dates = int((dedup_raw_closed_present & df["closed_date"].isna()).sum())

    # Numeric coordinate conversion (no fabrication / imputation)
    df["latitude"] = pd.to_numeric(df["latitude"], errors="coerce")
    df["longitude"] = pd.to_numeric(df["longitude"], errors="coerce")
    invalid_latitude = int((dedup_raw_lat_present & df["latitude"].isna()).sum())
    invalid_longitude = int((dedup_raw_lon_present & df["longitude"].isna()).sum())

    # Logical date checks
    created_outside_2024 = int(
        (df["created_date"].notna() & ((df["created_date"] < "2024-01-01") | (df["created_date"] >= "2025-01-01"))).sum()
    )
    closed_before_created = int(
        (df["created_date"].notna() & df["closed_date"].notna() & (df["closed_date"] < df["created_date"])).sum()
    )
    closed_in_future = int(
        (df["closed_date"].notna() & (df["closed_date"] > pd.Timestamp(started_at.replace(tzinfo=None)))).sum()
    )

    # Sort deterministically by created_date, unique_key
    df = df.sort_values(["created_date", "unique_key"], kind="mergesort").reset_index(drop=True)

    # Save CSV (preserve missing values as empty strings, no invented fills)
    csv_path = OUTPUT_DIR / "citycare_311.csv"
    df.to_csv(csv_path, index=False, encoding="utf-8", date_format="%Y-%m-%d %H:%M:%S")
    csv_size_mb = csv_path.stat().st_size / (1024 * 1024)

    # Compute quality stats
    final_records = len(df)
    num_columns = df.shape[1]
    missing_values = {col: int(df[col].isna().sum()) for col in df.columns}
    missing_pct = {col: round(100.0 * missing_values[col] / final_records, 3) if final_records else 0.0 for col in df.columns}

    # Check empty/whitespace strings inside text columns (for extra transparency)
    blank_strings = {}
    for col in ["agency", "agency_name", "complaint_type", "descriptor", "status", "borough", "incident_zip"]:
        s = df[col]
        blank_strings[col] = int((s.notna() & (s.astype(str).str.strip() == "")).sum())

    # Date ranges
    created_min = df["created_date"].min()
    created_max = df["created_date"].max()
    closed_min = df["closed_date"].min()
    closed_max = df["closed_date"].max()

    # Open vs Closed breakdown
    status_counts = {str(k): int(v) for k, v in df["status"].fillna("<MISSING>").value_counts().items()}
    is_closed_status = df["status"].astype("string").str.strip().str.lower().eq("closed").fillna(False)
    closed_status_count = int(is_closed_status.sum())
    non_closed_status_count = int((~is_closed_status).sum())
    has_closed_date_count = int(df["closed_date"].notna().sum())
    missing_closed_date_count = int(df["closed_date"].isna().sum())
    closed_status_missing_date = int((is_closed_status & df["closed_date"].isna()).sum())
    non_closed_status_has_date = int((~is_closed_status & df["closed_date"].notna()).sum())

    # Monthly distribution
    monthly_sample_counts = (
        df["created_date"].dt.to_period("M").astype(str).value_counts().sort_index().to_dict()
    )
    monthly_sample_counts = {str(k): int(v) for k, v in monthly_sample_counts.items()}

    # Borough distribution
    borough_counts = {str(k): int(v) for k, v in df["borough"].fillna("<MISSING>").value_counts().items()}

    # Agency distribution
    agency_counts = {str(k): int(v) for k, v in df["agency"].fillna("<MISSING>").value_counts().items()}

    # Complaint category distribution (all unique categories + top 25 summary)
    complaint_vc = df["complaint_type"].fillna("<MISSING>").value_counts()
    unique_complaint_types = int(df["complaint_type"].nunique(dropna=True))
    complaint_distribution = {str(k): int(v) for k, v in complaint_vc.items()}

    # Unique days covered
    unique_days_covered = int(df["created_date"].dt.date.nunique())
    unique_hours_covered = int(df["created_date"].dt.hour.nunique())

    # NYC coordinate bounds check (approximate bounding box)
    lat_lon_present = df["latitude"].notna() & df["longitude"].notna()
    nyc_bbox_outliers = int(
        (
            lat_lon_present
            & (
                (df["latitude"] < 40.4)
                | (df["latitude"] > 41.0)
                | (df["longitude"] < -74.3)
                | (df["longitude"] > -73.6)
            )
        ).sum()
    )

    finished_at = datetime.now(timezone.utc)

    # Write data_quality_report.txt
    report_lines = [
        "CityCare – NYC 311 Service Requests (2024) Data Quality Report",
        "=" * 70,
        f"Generated (UTC):              {finished_at.strftime('%Y-%m-%d %H:%M:%S UTC')}",
        f"Source API Endpoint:          {BASE_URL}",
        f"Source Metadata Endpoint:     {METADATA_URL}",
        f"Source Dataset Name:          {meta.get('name')}",
        f"Source Total 2024 Records:    {sum(month_weights):,}",
        f"Output CSV File:              {csv_path}",
        f"Output CSV Size:              {csv_size_mb:.2f} MB",
        "",
        "1. RECORD & COLUMN COUNTS",
        "-" * 70,
        f"Raw downloaded records:       {raw_downloaded_count:,}",
        f"Final unique records:         {final_records:,}",
        f"Number of columns:            {num_columns}",
        f"Columns:                      {', '.join(df.columns)}",
        "",
        "Note on API field mapping:",
        "  - complaint_type -> Display name: 'Problem (formerly Complaint Type)'",
        "  - descriptor     -> Display name: 'Problem Detail (formerly Descriptor)'",
        "  - status         -> Included alongside the 11 listed fields so open vs closed",
        "                      request states are explicitly preserved.",
        "",
        "2. DUPLICATE CHECK",
        "-" * 70,
        f"Exact duplicate rows before dedup:         {exact_duplicate_rows_before:,}",
        f"Duplicate unique_key rows removed:         {duplicate_unique_keys_removed:,}",
        f"Duplicate unique_key rows remaining:       {int(df.duplicated(subset=['unique_key']).sum()):,}",
        "",
        "3. MISSING VALUES PER COLUMN",
        "-" * 70,
        f"{'Column':22s} | {'Missing':>8s} | {'Percent':>8s} | {'Blank Strings':>13s}",
        f"{'-'*22}-+-{'-'*8}-+-{'-'*8}-+-{'-'*13}",
    ]
    for col in df.columns:
        bs = str(blank_strings.get(col, 0)) if col in blank_strings else "n/a"
        report_lines.append(
            f"{col:22s} | {missing_values[col]:8,d} | {missing_pct[col]:7.3f}% | {bs:>13s}"
        )

    report_lines.extend(
        [
            "",
            "4. DATE RANGE & VALIDITY CHECKS",
            "-" * 70,
            f"created_date min:             {created_min}",
            f"created_date max:             {created_max}",
            f"closed_date min:              {closed_min}",
            f"closed_date max:              {closed_max}",
            f"Invalid created_date strings: {invalid_created_dates:,}",
            f"Invalid closed_date strings:  {invalid_closed_dates:,}",
            f"created_date outside 2024:    {created_outside_2024:,}",
            f"closed_date < created_date:   {closed_before_created:,}",
            f"closed_date in future:        {closed_in_future:,}",
            f"Unique calendar days covered: {unique_days_covered} (out of 366 in 2024)",
            f"Unique hours of day covered:  {unique_hours_covered} (out of 24)",
            "",
            "5. COORDINATE VALIDITY CHECKS",
            "-" * 70,
            f"Invalid latitude strings:     {invalid_latitude:,}",
            f"Invalid longitude strings:    {invalid_longitude:,}",
            f"Rows outside NYC approx bbox: {nyc_bbox_outliers:,} (lat 40.4..41.0, lon -74.3..-73.6)",
            "",
            "6. OPEN VS CLOSED SERVICE REQUESTS",
            "-" * 70,
            f"Status == 'Closed':           {closed_status_count:,} ({100*closed_status_count/final_records:.2f}%)",
            f"Non-Closed (open/active/etc): {non_closed_status_count:,} ({100*non_closed_status_count/final_records:.2f}%)",
            f"Rows with closed_date filled: {has_closed_date_count:,} ({100*has_closed_date_count/final_records:.2f}%)",
            f"Rows with closed_date null:   {missing_closed_date_count:,} ({100*missing_closed_date_count/final_records:.2f}%)",
            f"Closed status w/ null date:   {closed_status_missing_date:,}",
            f"Non-closed w/ closed_date:    {non_closed_status_has_date:,}",
            "",
            "Detailed status breakdown:",
        ]
    )
    for st, cnt in status_counts.items():
        report_lines.append(f"  {st:25s}: {cnt:7,d} ({100*cnt/final_records:6.3f}%)")

    report_lines.extend(
        [
            "",
            "7. MONTHLY SAMPLE DISTRIBUTION (2024)",
            "-" * 70,
            f"{'Month':10s} | {'Sample':>8s} | {'Sample %':>8s} | {'API Total':>10s} | {'API %':>7s}",
            f"{'-'*10}-+-{'-'*8}-+-{'-'*8}-+-{'-'*10}-+-{'-'*7}",
        ]
    )
    total_api_2024 = sum(month_weights)
    for m in range(1, 13):
        key = f"2024-{m:02d}"
        s_cnt = monthly_sample_counts.get(key, 0)
        a_cnt = monthly_totals[m]
        report_lines.append(
            f"{key:10s} | {s_cnt:8,d} | {100*s_cnt/final_records:7.2f}% | {a_cnt:10,d} | {100*a_cnt/total_api_2024:6.2f}%"
        )

    report_lines.extend(
        [
            "",
            "8. BOROUGH DISTRIBUTION",
            "-" * 70,
        ]
    )
    for b, cnt in borough_counts.items():
        report_lines.append(f"  {b:25s}: {cnt:7,d} ({100*cnt/final_records:6.2f}%)")

    report_lines.extend(
        [
            "",
            "9. AGENCY DISTRIBUTION",
            "-" * 70,
        ]
    )
    for ag, cnt in agency_counts.items():
        report_lines.append(f"  {ag:25s}: {cnt:7,d} ({100*cnt/final_records:6.2f}%)")

    report_lines.extend(
        [
            "",
            f"10. COMPLAINT CATEGORY DISTRIBUTION (complaint_type — {unique_complaint_types} unique categories)",
            "-" * 70,
            "All categories sorted by frequency:",
        ]
    )
    for cat, cnt in complaint_distribution.items():
        report_lines.append(f"  {cat:50s}: {cnt:7,d} ({100*cnt/final_records:6.3f}%)")

    report_lines.extend(
        [
            "",
            "11. INTEGRITY NOTES",
            "-" * 70,
            "- No missing values or target fields were fabricated or imputed.",
            "- Both closed and non-closed (open/in-progress/pending/assigned/started) requests are preserved.",
            "- Records were sampled proportionally by month across Jan–Dec 2024 across 10",
            "  evenly spaced day windows per month with rotated hours of day.",
            "- Invalid/anomalous records (if any above) are flagged for team review rather than",
            "  silently altered.",
        ]
    )

    report_path = OUTPUT_DIR / "data_quality_report.txt"
    report_path.write_text("\n".join(report_lines) + "\n", encoding="utf-8")

    # Write dataset_info.json
    dataset_info = {
        "project": "CityCare - Urban Infrastructure and Maintenance Prediction",
        "owner": "Member 1 - Maintenance Demand Prediction (shared dataset for all 3 members)",
        "source": {
            "name": meta.get("name"),
            "dataset_id": meta.get("id"),
            "api_endpoint": BASE_URL,
            "metadata_endpoint": METADATA_URL,
            "api_rows_updated_at_epoch": meta.get("rowsUpdatedAt"),
            "total_2024_records_in_api": total_api_2024,
        },
        "download": {
            "started_at_utc": started_at.isoformat(),
            "finished_at_utc": finished_at.isoformat(),
            "duration_seconds": round((finished_at - started_at).total_seconds(), 2),
            "target_sample_size": TARGET_TOTAL_RECORDS,
            "raw_downloaded_records": raw_downloaded_count,
            "final_records": final_records,
            "exact_duplicate_rows_before_dedup": exact_duplicate_rows_before,
            "duplicate_unique_keys_removed": duplicate_unique_keys_removed,
            "approx_api_requests": total_requests,
            "sampling_strategy": {
                "date_filter": "2024-01-01T00:00:00.000 <= created_date < 2025-01-01T00:00:00.000",
                "monthly_allocation": "Proportional to actual 2024 monthly API volumes",
                "windows_per_month": WINDOWS_PER_MONTH,
                "rotated_hours_of_day": WINDOW_HOURS,
                "page_size": PAGE_SIZE,
                "order": "created_date ASC, unique_key ASC",
            },
        },
        "schema": {
            "num_columns": num_columns,
            "selected_columns": SELECTED_COLUMNS,
            "columns_metadata": col_meta_summary,
            "field_notes": {
                "complaint_type": "Actual API field name for display column 'Problem (formerly Complaint Type)'",
                "descriptor": "Actual API field name for display column 'Problem Detail (formerly Descriptor)'",
                "status": "Included alongside the 11 listed fields to explicitly distinguish Closed vs Open/In Progress/Pending/Assigned/Started requests",
            },
        },
        "quality_summary": {
            "missing_values": missing_values,
            "missing_percent": missing_pct,
            "invalid_created_dates": invalid_created_dates,
            "invalid_closed_dates": invalid_closed_dates,
            "created_date_outside_2024": created_outside_2024,
            "closed_date_before_created_date": closed_before_created,
            "closed_date_in_future": closed_in_future,
            "invalid_latitude": invalid_latitude,
            "invalid_longitude": invalid_longitude,
            "nyc_bbox_outliers": nyc_bbox_outliers,
            "date_range": {
                "created_date_min": str(created_min) if pd.notna(created_min) else None,
                "created_date_max": str(created_max) if pd.notna(created_max) else None,
                "closed_date_min": str(closed_min) if pd.notna(closed_min) else None,
                "closed_date_max": str(closed_max) if pd.notna(closed_max) else None,
                "unique_days_covered": unique_days_covered,
                "unique_hours_covered": unique_hours_covered,
            },
            "open_vs_closed": {
                "status_closed": closed_status_count,
                "status_non_closed": non_closed_status_count,
                "closed_date_present": has_closed_date_count,
                "closed_date_missing": missing_closed_date_count,
                "closed_status_missing_closed_date": closed_status_missing_date,
                "non_closed_status_with_closed_date": non_closed_status_has_date,
                "status_counts": status_counts,
            },
            "monthly_distribution": monthly_sample_counts,
            "borough_distribution": borough_counts,
            "agency_distribution": agency_counts,
            "unique_complaint_types": unique_complaint_types,
            "top_15_complaint_types": dict(list(complaint_distribution.items())[:15]),
        },
        "output_files": {
            "csv_path": str(csv_path),
            "csv_size_bytes": csv_path.stat().st_size,
            "csv_size_mb": round(csv_size_mb, 3),
            "report_path": str(report_path),
            "info_path": str(OUTPUT_DIR / "dataset_info.json"),
        },
        "window_log": window_log,
    }

    info_path = OUTPUT_DIR / "dataset_info.json"
    info_path.write_text(json.dumps(dataset_info, indent=2), encoding="utf-8")

    print(f"5) Done! Wrote:\n   - {csv_path} ({csv_size_mb:.2f} MB)\n   - {report_path}\n   - {info_path}", flush=True)


if __name__ == "__main__":
    main()
