# AMFI Distributor Scraper — Async Production Pipeline (End-to-End)

## 0. Objective
Design and implement a **high-throughput, API-first, async pipeline** to extract all Mutual Fund Distributor (MFD) records from AMFI by PIN code, store raw Excel files, and build a consolidated dataset.

Key properties:
- Async (httpx + asyncio)
- High concurrency (40–60 safe default)
- Idempotent (skip existing files)
- Retry + basic resilience
- Raw → Processed → Master dataset

---

## 1. Confirmed API

### 1.1 Excel (full dataset per PIN)
GET `/api/distributor-agent?strOpt=ALL&excel=true&pinCode={PIN}`

### 1.2 JSON (optional, paginated)
GET `/api/distributor-agent?strOpt=ALL&pinCode={PIN}&page={p}&pageSize={n}`

Notes:
- No auth/CSRF required
- Standard headers are sufficient
- Excel endpoint returns full dataset per PIN (preferred)

---

## 2. System Architecture

```
PIN Source → Async Queue → HTTP Fetch (httpx) → Raw Store (xlsx)
            → Parse (pandas) → Normalize → Dedupe → Master (parquet)
```

---

## 3. Repository Structure

```
amfi-mfd-scraper/
  ├── src/
  │   ├── config.py
  │   ├── async_download.py
  │   ├── async_runner.py
  │   ├── merge.py
  │   └── utils.py
  ├── data/
  │   ├── raw/
  │   └── master.parquet
  ├── pins.csv
  ├── requirements.txt
  └── README.md
```

---

## 4. Configuration (`src/config.py`)

```python
BASE_URL = "https://www.amfiindia.com/api/distributor-agent"

HEADERS = {
    "User-Agent": "Mozilla/5.0",
    "Referer": "https://www.amfiindia.com/locate-distributor",
}

# Async controls
SEM_LIMIT = 50          # concurrency (40–60 recommended)
TIMEOUT = 30           # seconds
RETRIES = 3
MIN_BYTES_VALID = 1500 # filter empty responses
SLEEP_RETRY = 1        # seconds between retries
```

---

## 5. Async Downloader (`src/async_download.py`)

```python
import os
import asyncio
import httpx
from config import BASE_URL, HEADERS, MIN_BYTES_VALID, RETRIES, SLEEP_RETRY

RAW_DIR = "data/raw"
os.makedirs(RAW_DIR, exist_ok=True)


def _outfile(pin: str) -> str:
    return os.path.join(RAW_DIR, f"{pin}.xlsx")


async def fetch_pin(client: httpx.AsyncClient, sem: asyncio.Semaphore, pin: str):
    path = _outfile(pin)

    # Idempotency: skip if exists
    if os.path.exists(path):
        return path

    params = {"strOpt": "ALL", "excel": "true", "pinCode": pin}

    async with sem:
        for attempt in range(RETRIES):
            try:
                r = await client.get(BASE_URL, params=params)

                if r.status_code == 200 and len(r.content) >= MIN_BYTES_VALID:
                    with open(path, "wb") as f:
                        f.write(r.content)
                    print(f"Saved {pin}")
                    return path
                else:
                    # Empty or unexpected
                    if attempt == RETRIES - 1:
                        print(f"Empty/Failed {pin}")
                        return None

            except Exception as e:
                if attempt == RETRIES - 1:
                    print(f"Error {pin}: {e}")
                    return None
                await asyncio.sleep(SLEEP_RETRY)
```

---

## 6. Async Runner (`src/async_runner.py`)

```python
import asyncio
import httpx
from config import HEADERS, SEM_LIMIT, TIMEOUT
from async_download import fetch_pin


def load_pins(path: str):
    with open(path) as f:
        return [line.strip() for line in f if line.strip()]


async def run(pins: list[str]):
    sem = asyncio.Semaphore(SEM_LIMIT)

    async with httpx.AsyncClient(headers=HEADERS, timeout=TIMEOUT) as client:
        tasks = [fetch_pin(client, sem, pin) for pin in pins]
        results = await asyncio.gather(*tasks)

    return results


if __name__ == "__main__":
    pins = load_pins("pins.csv")  # one PIN per line
    asyncio.run(run(pins))
```

---

## 7. Merge & Build Master (`src/merge.py`)

```python
import os
import pandas as pd

RAW_DIR = "data/raw"
OUT = "data/master.parquet"


def build_master():
    files = [f for f in os.listdir(RAW_DIR) if f.endswith(".xlsx")]

    dfs = []
    for f in files:
        p = os.path.join(RAW_DIR, f)
        try:
            df = pd.read_excel(p)
            df.columns = [c.strip() for c in df.columns]
            df["source_pin"] = f.replace(".xlsx", "")
            dfs.append(df)
        except Exception as e:
            print(f"Parse failed {f}: {e}")

    if not dfs:
        print("No data")
        return None

    df = pd.concat(dfs, ignore_index=True)

    # Deduplicate (defensive)
    keys = [k for k in ["ARN", "EUIN"] if k in df.columns]
    if keys:
        df = df.drop_duplicates(subset=keys)

    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    df.to_parquet(OUT, index=False)

    print(f"Master saved → {OUT}")
    return OUT


if __name__ == "__main__":
    build_master()
```

---

## 8. Requirements (`requirements.txt`)

```
httpx
pandas
openpyxl
pyarrow
```

---

## 9. PIN Source

Create `pins.csv` (one PIN per line):

```
400001
400002
400003
```

Later, replace with full India PIN list.

---

## 10. Execution

### Step 1 — Download
```bash
python src/async_runner.py
```

### Step 2 — Merge
```bash
python src/merge.py
```

---

## 11. Performance Tuning

| Parameter | Recommendation |
|----------|----------------|
| SEM_LIMIT | 40–60 |
| TIMEOUT | 30s |
| RETRIES | 3 |

Notes:
- Increase concurrency gradually
- Watch for HTTP 429 / throttling

---

## 12. Failure Handling

- Retries (3 attempts)
- Skip empty responses
- Log parse failures
- Idempotent (skip existing files)

---

## 13. Data Outputs

```
data/
  ├── raw/
  │     ├── 400001.xlsx
  │     ├── 400002.xlsx
  └── master.parquet
```

---

## 14. Expected Performance

| Mode | Time (All India) |
|------|------------------|
| Selenium | 8–12 hours |
| Threads | 30–60 min |
| Async | 2–10 min |

---

## 15. Future Extensions (Deferred)

- PIN auto-discovery
- Incremental updates (delta runs)
- Dashboard (Streamlit)
- Geo enrichment (PIN → state/district)

---

## 16. Summary

You now have:
- Direct API extraction (no browser)
- Async high-throughput pipeline
- Deterministic, repeatable execution
- Clean data outputs ready for analysis

---

**End of Document**

