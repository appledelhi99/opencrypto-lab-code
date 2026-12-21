# opencrypto-lab-code

Pinned Java 21 source for the OpenCrypto Intelligence Research Lab. Research and paper trading only: no real orders, no exchange accounts, no keys, no journal data.

Scheduled runs download each file from a fixed commit and check its SHA-256 against the project's configuration before running it:

    https://raw.githubusercontent.com/appledelhi99/opencrypto-lab-code/<commit>/v0.2/<file>

Rules: never edit a published file; a code change goes into a new version folder with new hashes. `SHA256SUMS` lists the hashes of every file.

| Folder | File | Role |
|---|---|---|
| v0.2 | HourlyCheck.java | hourly BTC-filter check, universe survey, blocked-breakout watchlist rows, run metrics, push text |
| v0.2 | LiveScanner.java | full hourly scan for the paper strategies A, B, C (unchanged since v0.1) |
| v0.2 | JournalReport.java | daily and weekly journal metrics |
| v0.2 | OpportunityResearch.java | research only: blocked-breakout tracking, rescan check, volume bands |

Run: `LC_ALL=C.UTF-8 java FILE.java ...` (single-file programs, plain JDK, no libraries). Market data: Binance public market-data API (data-api.binance.vision) only.
