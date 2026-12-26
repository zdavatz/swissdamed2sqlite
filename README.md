# swissdamed2sqlite

Download swissdamed UDI (Unique Device Identification) data, actors, and mandates from [swissdamed.ch](https://swissdamed.ch) and export as CSV and/or SQLite.

Available as a **cross-platform GUI app** (Windows, macOS, Linux) and as a CLI tool.

## Download

Pre-built binaries for all platforms are available on the [GitHub Releases](https://github.com/zdavatz/swissdamed2sqlite/releases) page:

- **macOS** — Universal DMG (Apple Silicon + Intel), notarized, also on the [Mac App Store](https://apps.apple.com/app/swissdamed2sqlite/id6762261366)
- **Windows** — Portable ZIP and MSIX installer, also on the [Microsoft Store](https://apps.microsoft.com/detail/9MVMQ21R4MKC)
- **Linux** — tar.gz and AppImage

## GUI

Launch the app without any arguments to open the GUI:

```bash
swissdamed2sqlite
```

![macOS Screenshot](screenshots/macos/screenshot_2560x1600.png)
![Windows Screenshot](screenshots/windows/screenshot_1366x768.png)

The GUI provides:
- **Download Products (CSV + SQLite)** — downloads all UDI products and saves to `~/swissdamed2sqlite/csv/` and `~/swissdamed2sqlite/db/`
- **Lookup SRNs for CHRN** — enter a CHRN (e.g. `CHRN-AR-20000807`) to find all associated SRNs
- **MiGeL Matching (SQLite)** — matches UDI devices against MiGeL codes
- **Open Output/CSV/DB Folder** — quick access to output directories

On Windows, the release build runs without a console window (`windows_subsystem = "windows"`). CLI mode re-attaches the parent console automatically.

All output files are saved to `~/swissdamed2sqlite/` (HOMEDIR) with `csv/` and `db/` subdirectories.

## Installation (from source)

Requires Rust toolchain. Then:

```bash
cp config.sample.toml config.toml   # create local config (gitignored)
cargo build --release
```

The binary will be at `target/release/swissdamed2sqlite`.

## Configuration

Sensitive settings (Google Drive credentials, scp target) live in `config.toml`, which is gitignored. Copy the sample and fill in your values:

```bash
cp config.sample.toml config.toml
```

```toml
# Remote scp target for --deploy
scp = "user@host:/path/to/remote/"

# Google Drive folder ID for --gdrive
gdrive_folder = "1AbC...xyz"

# Path to .p12 service account key file
gdrive_key = "/path/to/service-account.p12"

# Google service account email
gdrive_email = "my-sa@my-project.iam.gserviceaccount.com"
```

CLI arguments always take precedence over `config.toml` values. If a required setting is absent from both, the app will show an error dialog and exit.

### Where credentials live

Credential files belong in **`~/.config/swissdamed2sqlite/`** (create it with `chmod 700`, and `chmod 600` each file):

| File | Used by |
|------|---------|
| `linkedin_credentials.json` | `--linkedin` |
| `linkedin_token.json` | `--linkedin` (refreshed and written back automatically) |
| `twitter_credentials.json` | `--twitter` |
| `*.p12` service-account key | `--gdrive`, `--mailto` (point `gdrive_key` at it) |

The lookup order is `$SWISSDAMED_CREDENTIALS_DIR` → `~/.config/swissdamed2sqlite` → current directory → `$HOME` (see `src/credentials.rs`). The last two are legacy fallbacks so setups that share the LinkedIn files with `li_push_rs` keep working; new installs should use the protected directory. Set `SWISSDAMED_CREDENTIALS_DIR` to override the location in CI, a container, or a mounted vault.

These files are plaintext — the restrictive permissions keep them out of sight, they are not encryption.

## CLI Usage

```bash
# Download and export both CSV and SQLite (default)
swissdamed2sqlite --csv --sqlite

# Export only CSV or only SQLite
swissdamed2sqlite --csv
swissdamed2sqlite --sqlite

# Load from a local JSON file instead of downloading
swissdamed2sqlite -f data.json --csv --sqlite

# The product list is downloaded with 16 parallel threads (the API allows at most 50 items per page)
swissdamed2sqlite --csv --sqlite --list-threads 8

# Reuse the list saved by the previous run (at most 12 h old) instead of downloading it again
swissdamed2sqlite --migel --skip-details --reuse-list
swissdamed2sqlite --details-update --reuse-list

# Export SQLite and deploy to remote server via scp
swissdamed2sqlite --sqlite --deploy

# Deploy to a custom scp target
swissdamed2sqlite --sqlite --deploy --scp user@host:/path/to/swissdamed.db

# Download actors
swissdamed2sqlite --actors
swissdamed2sqlite --actors --csv       # CSV only

# Download mandates
swissdamed2sqlite --mandates
swissdamed2sqlite --mandates --sqlite  # SQLite only

# Download both actors and mandates
swissdamed2sqlite --actors --mandates

# Join AR actors with their mandates
swissdamed2sqlite --ar-mandates

# CH-REP only companies (only AR/IM roles, no MF/PR under same UID)
swissdamed2sqlite --ch-rep

# CH-REP companies ranked by number of mandates
swissdamed2sqlite --ch-rep-mandates

# AR-only CH-REPs ranked by mandate count (~1,109 true CH-REPs)
swissdamed2sqlite --ch-rep-mandates --ar-only

# Look up all SRNs for a given CHRN
swissdamed2sqlite --lookup-chrn CHRN-AR-20000807

# Rank companies by number of UDI products (descending)
swissdamed2sqlite --company-ranking
swissdamed2sqlite --company-ranking --mailto recipient@example.com --gdrive-sub user@domain.com

# Export unique SRNs with manufacturer and mandate holder info
swissdamed2sqlite --unique-srns
swissdamed2sqlite --unique-srns --mailto recipient@example.com --gdrive-sub user@domain.com

# MiGeL matching — map UDI devices to MiGeL codes
swissdamed2sqlite --migel
swissdamed2sqlite --migel --deploy

# Re-render the MiGeL stats PNG from existing DBs (no download)
swissdamed2sqlite --migel-stats

# List MiGeL positions by number prefix (no download)
swissdamed2sqlite --migel-positions 05.02 22.07

# Look up GTINs / UDI-DIs: full basic UDI-DI + UDI-DI detail record, triage, MiGeL match (no download)
swissdamed2sqlite --gtin 5900516699673 07640127798065
swissdamed2sqlite --gtin 5900516699673 --gtin-json   # one JSON array instead of text

# Publish the MiGeL stats PNG to LinkedIn / X-Twitter
swissdamed2sqlite --migel --linkedin --twitter
swissdamed2sqlite --migel-stats --linkedin --twitter

# Prepend custom context to the LinkedIn / X caption (e.g. today's additions)
SWISSDAMED_CAPTION_EXTRA="+81 today, +3 MiGeL matches: embecta pen needles" \
  swissdamed2sqlite --migel-stats --linkedin --twitter

# Enrich devices with per-device details (EMDN, MDR/IVD characteristics) → db/udi_details.db (one file, updated in place)
swissdamed2sqlite --details --details-limit 0 --details-threads 32   # full rebuild
swissdamed2sqlite --details-update                                    # incremental (new/changed only)

# Classify each device public vs professional (triage — decision-support, no download)
swissdamed2sqlite --triage

# Render a one-page A4 status PDF (+ nomenclature legend with clickable source links)
swissdamed2sqlite --status-pdf

# Scrape shop.sigvaris.com → build GTIN→MiGeL override DB (consumed by --migel)
swissdamed2sqlite --sigvaris-shop

# Diff two CSV files (output to diff/ folder)
swissdamed2sqlite --diff csv/swissdamed_24.02.2026.csv csv/swissdamed_25.02.2026.csv

# Upload CSV to Google Drive (requires .p12 service account key + domain-wide delegation)
swissdamed2sqlite --csv --gdrive --gdrive-sub user@domain.com

# Send CSV as email attachment via Gmail API (with custom subject)
swissdamed2sqlite --lookup-chrn CHRN-AR-20000807 --mailto recipient@example.com --gdrive-sub user@domain.com
swissdamed2sqlite --company-ranking --mailto "a@example.com,b@example.com" --mail-subject "Custom Subject" --gdrive-sub user@domain.com

# Join a partner's GTIN list against every source we hold → one spreadsheet
swissdamed2sqlite --gtin-report partner_list.xlsx --out report.xlsx \
  --eudamed-db ~/.software/eudamed/csv/eudamed_25.08.2026.db \
  --firstbase-csv ~/rust2xml/downloads/firstbase.csv \
  --trustbox-xlsx trustbox.xlsx

# Read from Google Drive / Gmail (service account; --gdrive-sub for a Workspace mailbox)
swissdamed2sqlite --gmail-search 'from:partner@example.com has:attachment' --gdrive-sub user@domain.com
swissdamed2sqlite --gmail-attachments 19a2f4fad057d4f0 --out ./inbox --gdrive-sub user@domain.com
swissdamed2sqlite --gdrive-download 1AbC...xyz --out partner_list.xlsx

# Read a whole thread as text, then answer it with a draft (gmail.compose scope)
swissdamed2sqlite --gmail-read 19a2f4fad057d4f0 --gdrive-sub user@domain.com
swissdamed2sqlite --gmail-draft reply.txt --reply-to 19a2f4fad057d4f0 \
  --cc colleague@example.com --gdrive-sub user@domain.com          # threaded reply; --to/--subject derived
swissdamed2sqlite --gmail-draft reply.txt --update-draft r4134… --reply-to 19a2f4fad057d4f0 --gdrive-sub user@domain.com

# Combine: lookup + upload to Drive + email
swissdamed2sqlite --lookup-chrn CHRN-AR-20000807 --gdrive --mailto recipient@example.com --gdrive-sub user@domain.com
```

### GTIN report (`--gtin-report`)

Answers the question a distributor asks: *here are our GTINs — which do you know, and what can you tell us?*

Takes an `.xlsx` with GTINs in column A (an optional partner product-id in column B) and joins it against swissdamed, MiGeL, the EUDAMED mirror, GS1 Firstbase and GS1 Trustbox. swissdamed is preferred over EUDAMED for shared fields (it is the Swiss-market record); the GS1 catalogues fill gaps the registries do not cover. GTINs are normalised so EAN-13 and GTIN-14 spellings of one article match.

swissdamed and MiGeL are picked up automatically from the newest local DBs; the other three are optional — a missing source narrows the report rather than failing it.

The output has three sheets and **opens on the hits**: only a small share of a retail catalogue is a registered medical device, so the full list starts on mostly-empty rows and reads as "nothing was done". Partner columns are grey in the header, ours green.

| Sheet | Content |
|-------|---------|
| `Treffer (N)` | only GTINs we found something for — start here |
| `Info ywesee` | what was added, which sources were used, why rows are empty |
| `GTIN Liste` | every GTIN of the input, in the original order |

Output files are date-stamped and organized into subdirectories:
- UDI: `csv/swissdamed_25.02.2026.csv` / `db/swissdamed_25.02.2026.db`
- UDI packaging levels: `csv/swissdamed_packages_25.02.2026.csv` / table `swissdamed_packages` in the same `db/swissdamed_25.02.2026.db` (one row per package level: `udiDiCode` of the base unit, `packageUdiDiCode`, `parentPackageUdiDiCode`, `level`, `numberOfItems`, `totalNumberOfDevices`, …)
- Actors: `csv/actors_25.02.2026.csv` / `db/actors_25.02.2026.db`
- Mandates: `csv/mandates_25.02.2026.csv` / `db/mandates_25.02.2026.db`
- AR Mandates: `csv/ar_mandates_25.02.2026.csv` / `db/ar_mandates_25.02.2026.db`
- CH-REP: `csv/ch_rep_25.02.2026.csv` / `db/ch_rep_25.02.2026.db`
- CH-REP Mandates: `csv/ch_rep_mandates_25.02.2026.csv` / `db/ch_rep_mandates_25.02.2026.db`
- CH-REP Mandates (AR-only): `csv/ch_rep_mandates_ar_only_25.02.2026.csv` / `db/ch_rep_mandates_ar_only_25.02.2026.db`
- Lookup CHRN: `csv/CHRN-AR-20000807_14h30.28.03.2026.csv`
- Company Ranking: `csv/company_ranking_03.04.2026.csv`
- Unique SRNs: `csv/unique_srns_03.04.2026.csv` (date-stamped), `csv/srn_unique.csv` (latest, checked into repo)

## Output Format

- **CSV** — UTF-8 with BOM for Excel compatibility
- **SQLite** — single table per dataset (all TEXT columns). UDI table indexed on `udiDiCode` and `tradeName_*` columns

The nested `udiDis` array from the UDI API is flattened: each UDI DI entry becomes its own row with a `udiDiCode` column and per-language `tradeName_{lang}` columns.

- **Actors** — flat export from `swissdamed.ch/public/act/actors` (table: `actors`)
- **Mandates** — flat export from `swissdamed.ch/public/act/mandates` (table: `mandates`)
- **AR Mandates** — joins AR-type actors with their mandates into a single table (`ar_mandates`) with `actor_`/`mandate_` prefixed columns. Fetches full mandate details (SRN, mandateType, validFrom/validTo, full address) via the `/public/act/mandates/{id}` detail endpoint
- **CH-REP** — filters actors to companies that only have AR and/or IM roles (no MF or PR under the same `companyUid`). Useful for identifying CH-REP only companies
- **CH-REP Mandates** — ranks CH-REP companies by number of mandates (SRNs). Columns: rank, companyName, companyUid, city, country, mandate_count. Use `--ar-only` to restrict to companies with AR role (true CH-REPs, ~1,109) vs all AR/IM (~2,271)
- **Diff** — compares two CSVs by `udiDiCode`, outputs to `diff/diff_swissdamed_DD.MM.YYYY_DD.MM.YYYY.csv` with a `diff_status` column (`added`, `removed`, `changed_old`, `changed_new`)
- **Company Ranking** — ranks all UDI companies by number of unique products (udiDiCode), outputs CSV with rank, companyName, produkte columns
- **Unique SRNs** — exports all unique SRNs with manufacturer info (name, type, country) and mandate holder info (CHRN, name, UID). Columns: srn, manufacturer, mandateType, manufacturer_country, mandate_holder_chrn, mandate_holder_name, mandate_holder_uid. Invalid SRNs are validated by `src/error_report.rs` and written to an HTML error report (`html/srn_error_report_HHhMM.dd.mm.yyyy.html`)
- **Lookup CHRN** — finds all SRNs for a given CHRN (e.g. `CHRN-AR-20000807`). Downloads actors, matches by `chrn` field, fetches mandate details (which contain SRN), outputs timestamped CSV
- **Google Drive** — uploads CSV to Google Drive using a service account .p12 key with domain-wide delegation (`--gdrive --gdrive-sub user@domain.com`)
- **Email** — sends CSV as attachment via Gmail API using the same service account delegation (`--mailto recipient@example.com --gdrive-sub user@domain.com`). Non-ASCII subject lines (umlauts etc.) are RFC 2047 encoded.
- **MiGeL** — matches UDI devices against MiGeL (Mittel- und Gegenständeliste) codes (~184,700 of ~1,764,000 rows, category-level precision ~99.9%; the MiGeL edition in force is picked from the BAG page on every run, currently per 01.07.2026 (the pre-published 01.01.2027 edition takes over on 01.01.2027)) in three layers:
  0. **EMDN limb-prosthesis layer** — udiDis whose EMDN code is `Y0618` / `Y0624` (upper / lower limb prostheses, read from the newest `udi_details_*.db`) go straight to `24.03.01.00.1` *Prothesen der Extremitäten*; ~14,600 rows (Ottobock, Alps South, Steeper, …). In the daily `--migel` run the details update now runs before the PNG / LinkedIn step, and the layer is re-applied to same-day filings.
  0b. **Detail rules** (`src/detail_rules.txt`) — for registrants whose list rows do not name the product (DJO): the `additionalDescription` of the details DB decides the position, or marks the row as a spare part that never matches. ~4,000 rows.
  1. **GTIN overrides** from `db/sigvaris_shop_*.db` (built by `--sigvaris-shop`) take precedence. Each variant is mapped to its exact MiGeL code (or explicit skip for Stützstrumpf / Anti-Thrombose / Reisestrumpf / Klasse 1, per BAG Kap. 17). ~7,900 SIGVARIS rows mapped this way.
  2. **Heuristic Aho-Corasick** matcher for remaining manufacturers — curated **forced-match pins** for brand/category-exclusive tokens (O2 regulators, crutches, contact lenses, home ventilators, CPAP, spirometers, insulin patch pumps, ready-made therapy shoes), a **hard metadata gate** (IVD and Class III devices never reach text matching), IDF-weighted multi-language scoring with deterministic tie-breaking, English-to-German medical term translation (~85 terms with context-aware combinations like "ortho"+"rehab"→"spezialschuhe"), German compound-word decomposition (e.g. `Ellenbogenschiene`→Ellenbogen-Orthese), and region-gated enrichment for compression garments, ostomy, urinary drainage, incontinence, diabetes supplies and wound dressings. Precision is enforced by per-code negative keywords, universal exclusions, generic-token stop-words, and a pure-non-MiGeL **company exclusion** list (~109 entries: radiation-therapy, dental, sleep-lab, surgical-instrument, lab-venipuncture and hospital-IV makers whose entire output would otherwise be false positives). Adds ~7,800 matches.
  Output: `db/swissdamed_migel.db` (fixed name, overwritten each run — no longer one dated file per day). Auto-generates a stats PNG (rendered natively in Rust via [plotters](https://crates.io/crates/plotters)) after each run; use `--migel-stats` to re-render from existing DBs without downloading. A golden-set regression test (`cargo test`, ~700 curated rows against a pinned MiGeL XLSX, edition per 01.07.2026) guards every matcher rule change.
- **SIGVARIS shop scrape** — fetches all variants of all products from `shop.sigvaris.com` (Shopify endpoints), derives MiGeL codes from `product_type` + Kompressionsklasse, writes to `db/sigvaris_shop_DD.MM.YYYY.db` (table `sigvaris_shop_variants`). Used as override source by `--migel`. Run periodically (~7 min, ~12-18k variants).
- **Details / Triage** — `--details` (full) / `--details-update` (incremental) enrich each device with EMDN nomenclature (a structured "Zweckbestimmung" proxy), the additional description, and the MDR/IVD yes-no characteristics (table `udi_details`, incl. verbatim `rawJson`). `--triage` then classifies each device as **public / professional / review** — a decision-support triage answering both "who is it intended for" (strict, from IVD self-testing, MiGeL/KLV Art. 20 lay-use, or explicit lay text) and "may it be sold to a consumer" (MepV default: yes unless restricted). NOT a compliance determination — verify each product's IFU + MepV Abgabe rules before listing. Current split (599,806 rows, 13.11.2026 corpus): professional 61.2% · public 35.3% · review 3.5%.
- **Status PDF** — `--status-pdf` renders a one-page A4 triage status sheet plus a nomenclature-legend page (EMDN / MDR / IVDR / MiGeL / KLV Art. 20 / MepV, with clickable source links), natively in Rust via [genpdf](https://crates.io/crates/genpdf) (DejaVu Sans embedded, single-binary preserved). Reads the live distribution from the latest `db/udi_details_*.db` and writes `pdf/swissdamed_triage_status_DD.MM.YYYY.pdf`. No download.

### MiGeL Matching Results

![MiGeL Matching Stats](png/swissdamed_migel_stats_07h12.26.12.2026.png)

### Triage Status Sheet

Public-vs-professional / shop-sellability status of the swissdamed corpus — see the latest sheet: [**swissdamed_triage_status_26.12.2026.pdf**](pdf/swissdamed_triage_status_26.12.2026.pdf) (`--status-pdf`, two pages: status + nomenclature legend with source links). All figures are pulled live from the newest `udi_details_*.db`; each distribution share also shows its change in percentage points (`±X.XX Pp.`, two decimals, rendered smaller) versus the previous day's DB.

## Dependencies

- [reqwest](https://crates.io/crates/reqwest) — HTTP client (blocking, JSON, cookies)
- [serde](https://crates.io/crates/serde) / [serde_json](https://crates.io/crates/serde_json) — JSON parsing
- [csv](https://crates.io/crates/csv) — CSV output
- [rusqlite](https://crates.io/crates/rusqlite) — SQLite (bundled)
- [calamine](https://crates.io/crates/calamine) — XLSX parsing (MiGeL)
- [rayon](https://crates.io/crates/rayon) — Parallel matching
- [clap](https://crates.io/crates/clap) — CLI argument parsing
- [chrono](https://crates.io/crates/chrono) — Date/time formatting
- [aho-corasick](https://crates.io/crates/aho-corasick) — Multi-pattern string matching
- [unicode-normalization](https://crates.io/crates/unicode-normalization) — Unicode NFC normalization
- [jsonwebtoken](https://crates.io/crates/jsonwebtoken) — JWT signing for Google service account auth
- [base64](https://crates.io/crates/base64) — Base64 encoding for Gmail API
- [eframe](https://crates.io/crates/eframe) — Cross-platform GUI framework (egui + winit + wgpu)
- [image](https://crates.io/crates/image) — PNG icon loading for GUI
- [open](https://crates.io/crates/open) — Open files/URLs in system apps
- [plotters](https://crates.io/crates/plotters) — MiGeL stats PNG rendering

## App Store Compliance

The `winit` windowing library is patched locally (`winit-patched/`) to remove the private macOS API call `_CGSSetWindowBackgroundBlurRadius`, which would cause App Store rejection. The patch is applied via `[patch.crates-io]` in `Cargo.toml`.

## License

GPL-3.0 — see [LICENSE](LICENSE).
