# Add TikTok codes to order CSVs

From the repository root:

```powershell
.\venv\Scripts\python.exe scripts/tiktok_orders_codes/add_codes.py path/to/Orders.csv
```

You can also pass a folder of CSV reports. The script reads `DATABASE_URL` from
the environment or the repository's `.env`, exports all outlets with nonempty
`outlet_code_tiktok_webshop` to `outlet_tiktok_codes.csv` in this folder, and
writes updated reports to `output/`. Override these locations with `--list` and
`--output-dir`.

It matches each order's **Redemption location** against outlet names in the
database (Gojek, Grab, webshop, Qpon), ignoring case and extra spaces. Only
unique exact name matches are filled. Existing codes are kept; ambiguous or
unmatched locations remain blank and are counted in the output.

For each unresolved location, `output/matching_review.csv` lists the report
name, row count, status, and possible outlet matches. Suggestions are **not**
applied automatically: check `outlet_tiktok_codes.csv` and enter the chosen
`outlet_code_tiktok_webshop` in the `manual_tiktok_code` column. Then rerun:

```powershell
.\venv\Scripts\python.exe scripts/tiktok_orders_codes/add_codes.py scripts/tiktok_orders_codes --manual-matches scripts/tiktok_orders_codes/output/matching_review.csv
```

Only codes present in the database are accepted. Manually assigned codes take
precedence over automatic matches, but never replace a nonempty existing code.
When using the review CSV as input, the script keeps your edits and writes
remaining unresolved locations to `output/remaining_matching_review.csv`.
The database and original input reports are never modified.
