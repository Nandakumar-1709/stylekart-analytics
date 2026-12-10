# StyleKart: messy e-commerce data generator

StyleKart is a fictional Indian fashion e-commerce company. This script plays the role of its source systems (app database, product catalog, order service, payment gateways, reverse logistics). It drops their exports into a landing folder, the way data reaches a real lakehouse.

## What you get (scale 1.0)

| Folder | Format | Source system | History records |
|---|---|---|---|
| `customers/` | CSV | CRM / app user database | ~40k |
| `products/` | CSV | Product catalog | ~4.5k |
| `orders/` | JSON lines (nested address + items array) | Order service events | ~240k events (~120k orders) |
| `payments/` | JSON lines | Razorpay / PayU / Cashfree webhooks + COD remittance | ~123k |
| `returns/` | CSV | Reverse logistics | ~79k events |

The data covers 1 Jan 2025 to 30 Nov 2026 and is about 210 MB on disk. It includes growth over time, sale-day spikes (June, festive Oct/Nov, December), weekend and payday bumps, peak hours, and city tiers. It also has real cause-and-effect patterns you can find and model, such as what drives returns, RTO and payment failures.

## Run it in Databricks (Free Edition)

1. In a SQL cell or the SQL editor:
   ```sql
   CREATE SCHEMA IF NOT EXISTS workspace.stylekart;
   CREATE VOLUME IF NOT EXISTS workspace.stylekart.raw;
   ```
2. Upload `stylekart_generator.py` to your workspace folder (Workspace → your user folder → Import).
3. In a Python notebook (serverless):
   ```python
   import subprocess, sys
   script = "/Workspace/Users/<your-email>/stylekart_generator.py"
   out = "/Volumes/workspace/stylekart/raw"

   # Backfill: run once (~1 minute)
   subprocess.run([sys.executable, script, "--mode", "history", "--out", out], check=True)
   ```
4. Later, to simulate new data arriving in real time (one business day per batch):
   ```python
   subprocess.run([sys.executable, script, "--mode", "stream", "--out", out,
                   "--batches", "3", "--interval", "30"], check=True)
   ```
   Each batch adds new files to the same folders. Your Auto Loader job should pick up only those new files. That's the incremental-load behaviour you'll demonstrate.

## Run it locally (for exploring with Pandas)

```bash
pip install pandas numpy
python stylekart_generator.py --mode history --out ./raw --scale 0.2
```
`--scale 0.2` gives about 24k orders, which is quicker for practice. Use the same scale in both modes.

## Rules of the game
- Treat the landing folder as **read-only**: never edit raw files. All fixing happens in Silver.
- Profile the data first and write down every problem you find. Only then open `DATA_ISSUES_ANSWER_KEY.md` to see what you missed.
- To start over, delete the `raw` folder (and your Bronze tables and Auto Loader checkpoints) and rerun history.
