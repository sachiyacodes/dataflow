# DataFlow: monthly e-commerce data pipeline (Postgres 16 + dbt)

DataFlow loads monthly files of online shop orders, checks them, sets bad rows aside with a reason, and builds tables ready for analysis. It is a small, working example of a pipeline that can be rerun safely, accepts late updates, and accounts for every input row.

> **Main lesson:** *Real data exposed bugs that my synthetic tests missed.* The full story is in [docs/case-study-dataflow.md](docs/case-study-dataflow.md).

```text
orders.csv, order_items.csv        check columns         raw tables          dbt (Postgres)
status_events.json            -->  and every row   -->   + quarantine  -->   or SQL (SQLite)
fx_rates.csv                                             (with reason)              |
                                                                                    v
                                        dim_customer, dim_product, dim_seller, fct_order_items
```

There are two ways to run it:

| | Data | Database |
|---|---|---|
| **Demo** (quick start) | Synthetic, made by the code | SQLite file |
| **Full run** | Real Olist orders that you download | Postgres 16 + dbt |

**The dashboard, the Docker Compose app and the Airflow DAG use the synthetic SQLite demo only.** They never show the real Olist data. The Compose file also starts Postgres, but the app does not use it.

## Quick start: synthetic demo

You need Git and Python 3.12. No account or database is needed.

Windows (PowerShell):

```powershell
git clone https://github.com/sachiyacodes/dataflow.git
cd dataflow
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[dev]"
.\.venv\Scripts\python.exe -m dataflow.cli demo
.\.venv\Scripts\python.exe -m streamlit run app/dashboard.py
```

Mac or Linux:

```bash
git clone https://github.com/sachiyacodes/dataflow.git
cd dataflow
python3.12 -m venv .venv
.venv/bin/python -m pip install -e ".[dev]"
.venv/bin/python -m dataflow.cli demo
.venv/bin/python -m streamlit run app/dashboard.py
```

The demo loads three months (540 orders) and writes the final table to `exports/`. The dashboard opens at http://localhost:8501.

## Get the real data

The Olist files are not in this repository.

1. Download the [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) from Kaggle (a free account may be needed).
2. Unzip these seven files into `data/raw/`:
   - `olist_orders_dataset.csv`
   - `olist_order_items_dataset.csv`
   - `olist_customers_dataset.csv`
   - `olist_sellers_dataset.csv`
   - `olist_products_dataset.csv`
   - `olist_order_payments_dataset.csv`
   - `olist_order_reviews_dataset.csv`

The data has its own licence, CC BY-NC-SA 4.0, as recorded in [docs/pass-conditions.md](docs/pass-conditions.md). It does not allow commercial use.

## Full run: Postgres and dbt

You need the real data and Docker. Do the quick start first, then start Postgres. The user, password and database name are the local defaults in `compose.yaml`.

Windows (PowerShell):

```powershell
docker compose up -d postgres
.\.venv\Scripts\python.exe -m pip install -e ".[dev,postgres,dbt]"
$env:DATABASE_URL = "postgresql://dataflow:dataflow_local@127.0.0.1:5432/dataflow"
.\.venv\Scripts\python.exe scripts/run_real_olist_pg.py
```

Mac or Linux:

```bash
docker compose up -d postgres
.venv/bin/python -m pip install -e ".[dev,postgres,dbt]"
export DATABASE_URL=postgresql://dataflow:dataflow_local@127.0.0.1:5432/dataflow
.venv/bin/python scripts/run_real_olist_pg.py
```

The script loads all 25 months, runs `dbt build`, then does both again to prove that a rerun changes nothing.

- **It needs empty `raw` and `marts` schemas.** If either exists, it stops and changes nothing. Add `--reset` to permanently delete both and start again.
- **dbt reads its own settings**, not `DATABASE_URL`. For another database, also set `POSTGRES_HOST`, `POSTGRES_USER`, `POSTGRES_PASSWORD` and `POSTGRES_DB` to match. The port must be 5432.
- To run only dbt after a load, run `dbt build --profiles-dir .` inside the `dbt` folder.

To load the real data without Postgres, run `scripts/run_real_olist.py`. It uses SQLite and replaces `data/warehouse/olist_real_v2.db` on each run.

## Results on the real data

| | In the CSV files | Loaded | Held in quarantine |
|---|---:|---:|---:|
| Orders | 99,441 | 98,832 | 609 |
| Order items | 112,650 | 112,643 | 7 |

The money totals match the source files with a difference of 0.00 BRL. `dbt build` reports `PASS=21, ERROR=0` (4 tables and 17 tests), and a second run gives the same totals.

## How changes are handled

- **Late status events:** every valid event is stored, and the one with the latest event time sets the order status, even over the status in `orders.csv`. Replaying an old month cannot undo a newer event or move the month marker back.
- **Stored events do not change.** To correct one, send a new event with a new `event_id` and a later time.
- **Bad rows:** orders, items and events that fail a check go to a quarantine table with a reason. The row is removed from quarantine when a corrected version loads.
- **A bad update to a loaded record** is written to the log, and the loaded version stays.

## Limits

- **USD amounts are not real for the Olist data.** The adapter uses a fixed rate of 5.0 BRL per USD for every date, so `price_usd` is only `price_brl / 5`. Use the BRL columns.
- The 609 held orders have the status `unavailable`, which the rules do not accept.
- Late events, crashes and broken files were tested with synthetic cases, because the Olist files contain none.
- The Airflow DAG is a simple example that runs the demo loader. It is not a deployed schedule.

## Check the code

Use `.\.venv\Scripts\python.exe` in place of `.venv/bin/python` on Windows.

```bash
.venv/bin/python -m ruff check src tests app airflow scripts
.venv/bin/python -m pytest -q
```

The Postgres tests are skipped unless `DATABASE_URL` is set. **They delete the `raw` schema in that database**, so use an empty test database.

## Licence

The code is under the [MIT licence](LICENSE). The Olist data is not covered by it and keeps its own terms (see above).
