# CityCare Common Dataset (`citycare_311.csv`)

Shared NYC 311 sample dataset prepared for all three CityCare team members (starting with Member 1 – Maintenance Demand Prediction).

## Source & Metadata

- **Dataset Source:** NYC Open Data
- **Dataset Title:** *311 Service Requests from 2020 to Present*
- **Dataset ID:** `erm2-nwe9`
- **API Source (Data):** `https://data.cityofnewyork.us/resource/erm2-nwe9.json`
- **API Source (Metadata):** `https://data.cityofnewyork.us/api/views/erm2-nwe9.json`
- **Download Script:** [`../scripts/download_citycare_311.py`](../scripts/download_citycare_311.py) *(public unauthenticated Socrata API; no API keys, tokens, or credentials used)*

## Sampling Summary

- **Sampling Period:** January 2024 to December 2024 (`2024-01-01T00:00:00.000` <= `created_date` < `2025-01-01T00:00:00.000`)
- **Observed `created_date` Range:** `2024-01-01 00:00:00` to `2024-12-29 00:51:39`
- **Observed `closed_date` Range:** `2024-01-01 00:12:34` to `2026-12-16 21:01:40`
- **Number of Records:** **50,000** unique requests (sampled from **3,457,597** total 2024 records in the API)
- **Number of Columns:** **12**
- **Sampling Strategy:**
  - Monthly quotas proportional to actual 2024 monthly API volumes (preserving seasonal demand patterns across all 12 months).
  - Each month is split into **10 evenly spaced day windows** with rotated hours of day (`00, 03, 06, 08, 10, 12, 15, 17, 20, 22`), covering **120 unique calendar days** and **20 hours of the day**.
  - Ordered deterministically by `created_date ASC, unique_key ASC` with pagination, retry/backoff handling for HTTP `429`/5xx responses.
- **Duplicates:** `0` exact duplicate rows and `0` duplicate `unique_key` values.
- **Open vs. Closed Requests:** Both closed and non-closed requests are preserved:
  - `status == "Closed"`: **49,489** (`98.98%`)
  - Non-closed (`In Progress`: 319, `Open`: 97, `Pending`: 54, `Assigned`: 35, `Started`: 3, `Unspecified`: 3): **511** (`1.02%`)

## Selected Columns

| Column | API Display Name | Type (Parsed) | Description |
|---|---|---|---|
| `unique_key` | Unique Key | `string` | Unique identifier assigned to each 311 service request. |
| `created_date` | Created Date | `datetime` | Date and time when the service request was created. |
| `closed_date` | Closed Date | `datetime` | Date and time when the request was closed by the responding agency (null when not recorded). |
| `agency` | Agency | `string` | Acronym of the responding NYC government agency (e.g., `NYPD`, `HPD`, `DSNY`, `DOT`, `DEP`). |
| `agency_name` | Agency Name | `string` | Full name of the responding NYC government agency. |
| `complaint_type` | Problem (formerly Complaint Type) | `string` | Primary complaint or service request category (161 unique values in this sample). |
| `descriptor` | Problem Detail (formerly Descriptor) | `string` | More specific sub-category or detail for the complaint. |
| `status` | Status | `string` | Current request lifecycle status (e.g., `Closed`, `In Progress`, `Open`, `Pending`, `Assigned`, `Started`, `Unspecified`). Included alongside the core 11 fields so open vs. closed states are explicit. |
| `borough` | Borough | `string` | NYC borough where the incident occurred (`BROOKLYN`, `QUEENS`, `BRONX`, `MANHATTAN`, `STATEN ISLAND`, or `Unspecified`). |
| `incident_zip` | Incident Zip | `string` | ZIP code of the reported incident (stored as string to preserve formatting). |
| `latitude` | Latitude | `float64` | WGS84 latitude of the incident location. |
| `longitude` | Longitude | `float64` | WGS84 longitude of the incident location. |

## Known Data-Quality Issues

No missing values or target fields were fabricated or imputed. All anomalies below are documented from [`data_quality_report.txt`](data_quality_report.txt) and left intact so each team member can handle them explicitly for their task:

1. **Missing values:**
   - `closed_date`: **897** (`1.794%`)
   - `latitude` / `longitude`: **764** (`1.528%`) each
   - `descriptor`: **610** (`1.220%`)
   - `incident_zip`: **532** (`1.064%`)
   - All other 7 columns have `0` missing values (`0.000%`) and `0` blank strings.
2. **Negative resolution durations (`closed_date < created_date`):** **17 rows** contain upstream timestamps where `closed_date` precedes `created_date`. Filter or handle these before computing resolution times.
3. **Status vs. `closed_date` mismatches:**
   - **435 rows** have `status == "Closed"` with a null `closed_date`.
   - **49 rows** have a non-closed status with a non-null `closed_date`.
4. **Case variants in `complaint_type`:** Several categories appear in both uppercase and title case (e.g., `PLUMBING` vs. `Plumbing`, `ELEVATOR` vs. `Elevator`, `ELECTRIC` vs. `Electrical`). Normalize casing when grouping or encoding categories.
5. **Midnight-truncated `created_date` values:** Certain agencies (for example, `DOHMH` `Food Poisoning` requests) record `created_date` at exact `00:00:00`, reflecting date-only upstream reporting rather than midnight demand spikes.
6. **Unspecified boroughs:** **45 rows** (`0.09%`) have `borough == "Unspecified"`.

*Zero invalid date strings, zero invalid latitude/longitude strings, zero `created_date` rows outside 2024, and zero coordinates outside the approximate NYC bounding box (`lat 40.4..41.0`, `lon -74.3..-73.6`).*

## Companion Files

- `citycare_311.csv` — Main shared dataset (50,000 × 12, UTF-8 CSV, 8.67 MB).
- `data_quality_report.txt` — Detailed text audit including full monthly, borough, agency, and complaint category distributions.
- `dataset_info.json` — Machine-readable metadata, schema details, sampling window log, and summary statistics.

## Loading Example (Pandas)

```python
import pandas as pd

df = pd.read_csv(
    "dataset/citycare_311.csv",
    dtype={"unique_key": "string", "incident_zip": "string"},
    parse_dates=["created_date", "closed_date"],
)
```
