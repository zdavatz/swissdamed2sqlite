//! `--details` mode: enrich UDI devices with their per-device detail record.
//!
//! The public list endpoint (`POST /public/udi/basic-udis`, used by the main
//! download) returns only a slim summary. The full regulated attribute set —
//! EMDN nomenclature (the structured "Zweckbestimmung"), the free-text
//! additional description, and the MDR/IVD yes/no characteristics — lives behind
//! a separate per-device endpoint:
//!
//! ```text
//! GET https://swissdamed.ch/public/udi/udi-dis/{udiDiId}/details
//! ```
//!
//! where `{udiDiId}` is the UUID `id` of a nested `udiDis[]` entry (NOT the
//! `udiDiCode`/GTIN). It is public but sits behind a load-balancer sticky-session
//! cookie (`sm-cookie-be`): the first request answers `302` + Set-Cookie and
//! redirects to the same URL, which then serves `200`. The shared
//! [`crate::download::http_client`] already enables a cookie store and follows
//! redirects, so a plain `GET` transparently handles that handshake.

use serde_json::Value;
use std::thread;
use std::time::Duration;

use crate::download::http_client;
use crate::export;

const LIST_URL: &str = "https://swissdamed.ch/public/udi/basic-udis";

/// Identity of one marketed device (a `udiDis[]` entry) taken from the list.
struct UdiRef {
    udi_di_id: String,
    udi_di_code: String,
    basic_udi_di_code: String,
    company_name: String,
    device_name: String,
    device_type: String,
    risk_class: String,
    market_status: String,
    /// `udiDis[].lastModifiedAt` — the change key for incremental updates.
    last_modified_at: String,
}

/// Flatten already-downloaded basic-UDI list values into one [`UdiRef`] per
/// `udiDis[]` entry. Used by the `--migel` daily hook, which reuses the UDI
/// download instead of paging the list a second time.
fn refs_from_values(values: &[Value]) -> Vec<UdiRef> {
    let mut refs = Vec::new();
    for rec in values {
        let basic_udi_di_code = s(rec, "basicUdiDiCode");
        let company_name = s(rec, "companyName");
        let device_name = s(rec, "deviceName");
        let device_type = s(rec, "deviceType");
        let risk_class = s(rec, "riskClass");
        if let Some(udis) = rec.get("udiDis").and_then(|v| v.as_array()) {
            for u in udis {
                let id = s(u, "id");
                if id.is_empty() {
                    continue;
                }
                refs.push(UdiRef {
                    udi_di_id: id,
                    udi_di_code: s(u, "udiDiCode"),
                    basic_udi_di_code: basic_udi_di_code.clone(),
                    company_name: company_name.clone(),
                    device_name: device_name.clone(),
                    device_type: device_type.clone(),
                    risk_class: risk_class.clone(),
                    market_status: s(u, "marketStatus"),
                    last_modified_at: s(u, "lastModifiedAt"),
                });
            }
        }
    }
    refs
}

fn s(v: &Value, key: &str) -> String {
    v.get(key).and_then(|x| x.as_str()).unwrap_or("").to_string()
}

/// A boolean field rendered as "true"/"false", or "" when absent.
fn b(v: &Value, key: &str) -> String {
    match v.get(key) {
        Some(Value::Bool(x)) => x.to_string(),
        _ => String::new(),
    }
}

/// Page through the basic-UDI list, flattening to one [`UdiRef`] per `udiDis[]`
/// entry, stopping once `limit` refs are collected (`limit == 0` → all).
fn collect_udi_refs(
    client: &reqwest::blocking::Client,
    page_size: u32,
    limit: u32,
) -> Result<Vec<UdiRef>, Box<dyn std::error::Error>> {
    let mut refs: Vec<UdiRef> = Vec::new();
    let mut page: u32 = 0;

    loop {
        let url = format!("{}?page={}&size={}", LIST_URL, page, page_size);
        eprintln!("[details] Listing basic-UDIs page {} ...", page);
        let resp = client
            .post(&url)
            .header("Accept", "application/json, text/plain, */*")
            .header("Content-Type", "application/json")
            .body("{}")
            .send()?;
        if !resp.status().is_success() {
            return Err(format!("HTTP {} listing page {}", resp.status(), page).into());
        }
        let body: Value = resp.json()?;
        let values = body
            .get("values")
            .and_then(|v| v.as_array())
            .ok_or("Response missing 'values' array")?;
        if values.is_empty() {
            break;
        }
        let count = values.len();

        for rec in values {
            let basic_udi_di_code = s(rec, "basicUdiDiCode");
            let company_name = s(rec, "companyName");
            let device_name = s(rec, "deviceName");
            let device_type = s(rec, "deviceType");
            let risk_class = s(rec, "riskClass");
            if let Some(udis) = rec.get("udiDis").and_then(|v| v.as_array()) {
                for u in udis {
                    let id = s(u, "id");
                    if id.is_empty() {
                        continue;
                    }
                    refs.push(UdiRef {
                        udi_di_id: id,
                        udi_di_code: s(u, "udiDiCode"),
                        basic_udi_di_code: basic_udi_di_code.clone(),
                        company_name: company_name.clone(),
                        device_name: device_name.clone(),
                        device_type: device_type.clone(),
                        risk_class: risk_class.clone(),
                        market_status: s(u, "marketStatus"),
                        last_modified_at: s(u, "lastModifiedAt"),
                    });
                    if limit != 0 && refs.len() as u32 >= limit {
                        eprintln!("[details] Collected {} udiDi refs (limit reached).", refs.len());
                        return Ok(refs);
                    }
                }
            }
        }

        eprintln!("[details]   {} refs so far", refs.len());
        if (count as u32) < page_size {
            break;
        }
        page += 1;
    }

    eprintln!("[details] Collected {} udiDi refs total.", refs.len());
    Ok(refs)
}

/// Columns written to the `udi_details` table (all TEXT, per project convention).
const HEADERS: &[&str] = &[
    // identity (from the list)
    "udiDiCode",
    "udiDiId",
    "basicUdiDiCode",
    "companyName",
    "deviceName",
    "deviceType",
    "riskClass",
    "marketStatus",
    "lastModifiedAt",
    // intended-purpose signal (from /details)
    "emdnCode",
    "emdnTerm",
    "additionalDescription",
    "eudamedBasicUdiUri",
    // MDR characteristics
    "implantable",
    "reusable",
    "active",
    "sterile",
    "sterilization",
    "measuringFunction",
    "administeringMedicine",
    "latex",
    "animalTissuesCells",
    "humanTissuesCells",
    // IVD characteristics
    "selfTesting",
    "nearPatientTesting",
    "professionalTesting",
    "companionDiagnostics",
    "reagent",
    "instrument",
    "kit",
    "microbialSubstances",
    // full raw detail response — catch-all so no field is ever lost
    "rawJson",
    // triage classification (public vs professional) — decision-support only
    "intendedUser",
    "iuConfidence",
    "iuReason",
];

/// Join a `nomenclatureCodes` array into (codes, terms) with ";" separators.
fn emdn(udi_di: &Value) -> (String, String) {
    let mut codes = Vec::new();
    let mut terms = Vec::new();
    if let Some(arr) = udi_di.get("nomenclatureCodes").and_then(|v| v.as_array()) {
        for nc in arr {
            let c = s(nc, "code");
            let t = s(nc, "term");
            if !c.is_empty() {
                codes.push(c);
            }
            if !t.is_empty() {
                terms.push(t);
            }
        }
    }
    (codes.join("; "), terms.join("; "))
}

/// Pick the additional description text, preferring the EN entry.
fn additional_description(udi_di: &Value) -> String {
    let arr = match udi_di.get("additionalDescription").and_then(|v| v.as_array()) {
        Some(a) => a,
        None => return String::new(),
    };
    if let Some(en) = arr
        .iter()
        .find(|e| e.get("language").and_then(|l| l.as_str()) == Some("EN"))
    {
        return s(en, "textValue");
    }
    arr.first().map(|e| s(e, "textValue")).unwrap_or_default()
}

/// Build one output row from a list ref + its fetched detail record. `migel` maps
/// `udiDiCode → migel_code`; a hit is a KLV Art. 20 lay-use signal for the triage.
fn build_row(
    r: &UdiRef,
    detail: &Value,
    migel: &std::collections::HashMap<String, String>,
) -> Vec<String> {
    let (iu, iu_conf, iu_reason) =
        crate::triage::classify(detail, migel.get(&r.udi_di_code).map(|s| s.as_str()));
    let basic = detail.get("basicUdi").cloned().unwrap_or(Value::Null);
    let udi_di = detail.get("udiDi").cloned().unwrap_or(Value::Null);
    let (emdn_code, emdn_term) = emdn(&udi_di);
    let eudamed = basic
        .get("certificate")
        .map(|c| s(c, "eudamedBasicUdiUri"))
        .unwrap_or_default();
    // Prefer the detail's marketStatus, fall back to the list's.
    let market_status = {
        let d = s(&udi_di, "marketStatus");
        if d.is_empty() {
            r.market_status.clone()
        } else {
            d
        }
    };

    vec![
        r.udi_di_code.clone(),
        r.udi_di_id.clone(),
        r.basic_udi_di_code.clone(),
        r.company_name.clone(),
        r.device_name.clone(),
        r.device_type.clone(),
        r.risk_class.clone(),
        market_status,
        {
            let d = s(&udi_di, "lastModifiedAt");
            if d.is_empty() {
                r.last_modified_at.clone()
            } else {
                d
            }
        },
        emdn_code,
        emdn_term,
        additional_description(&udi_di),
        eudamed,
        b(&basic, "implantable"),
        b(&basic, "reusable"),
        b(&basic, "active"),
        b(&udi_di, "sterile"),
        b(&udi_di, "sterilization"),
        b(&basic, "measuringFunction"),
        b(&basic, "administeringMedicine"),
        b(&udi_di, "latex"),
        b(&basic, "animalTissuesCells"),
        b(&basic, "humanTissuesCells"),
        b(&basic, "selfTesting"),
        b(&basic, "nearPatientTesting"),
        b(&basic, "professionalTesting"),
        b(&basic, "companionDiagnostics"),
        b(&basic, "reagent"),
        b(&basic, "instrument"),
        b(&basic, "kit"),
        b(&basic, "microbialSubstances"),
        serde_json::to_string(detail).unwrap_or_default(),
        iu,
        iu_conf,
        iu_reason,
    ]
}

/// Fetch and parse one detail record, retrying transient failures. Returns the
/// built output row, or `None` if all attempts fail.
///
/// The `client` is per-worker-thread (see `map_init` below): its cookie store
/// keeps this thread's `sm-cookie-be` backend affinity and reuses the connection
/// across the many devices that thread handles.
fn fetch_one(
    client: &reqwest::blocking::Client,
    r: &UdiRef,
    migel: &std::collections::HashMap<String, String>,
) -> Option<Vec<String>> {
    let url = format!(
        "https://swissdamed.ch/public/udi/udi-dis/{}/details",
        r.udi_di_id
    );
    for attempt in 1..=3 {
        let outcome = client
            .get(&url)
            .header("Accept", "application/json, text/plain, */*")
            .send();
        match outcome {
            Ok(resp) if resp.status().is_success() => match resp.json::<Value>() {
                Ok(detail) => return Some(build_row(r, &detail, migel)),
                Err(_) if attempt < 3 => {}
                Err(e) => {
                    eprintln!("[details]   parse error for {}: {}", r.udi_di_id, e);
                    return None;
                }
            },
            Ok(resp) if attempt == 3 => {
                eprintln!("[details]   HTTP {} for {}", resp.status(), r.udi_di_id);
                return None;
            }
            Err(e) if attempt == 3 => {
                eprintln!("[details]   request error for {}: {}", r.udi_di_id, e);
                return None;
            }
            _ => {}
        }
        thread::sleep(Duration::from_millis(300 * attempt as u64));
    }
    None
}

/// Fetch `refs` in parallel via a rayon pool. Each worker gets its own reqwest
/// client (own cookie store / `sm-cookie-be` backend affinity), reused across
/// the devices it processes. Failed fetches are dropped (logged in `fetch_one`).
fn fetch_rows(
    refs: &[&UdiRef],
    threads: usize,
    migel: &std::collections::HashMap<String, String>,
) -> Vec<Vec<String>> {
    use rayon::prelude::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let total = refs.len();
    let done = AtomicUsize::new(0);
    let ok_count = AtomicUsize::new(0);
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(threads.max(1))
        .build()
        .ok();
    let work = || {
        refs.par_iter()
            .map_init(
                || http_client().expect("failed to build worker http client"),
                |worker_client, r| {
                    let row = fetch_one(worker_client, r, migel);
                    if row.is_some() {
                        ok_count.fetch_add(1, Ordering::Relaxed);
                    }
                    let n = done.fetch_add(1, Ordering::Relaxed) + 1;
                    if n % 500 == 0 || n == total {
                        eprintln!(
                            "[details]   {}/{} fetched (ok={})",
                            n,
                            total,
                            ok_count.load(Ordering::Relaxed)
                        );
                    }
                    row
                },
            )
            .flatten()
            .collect::<Vec<Vec<String>>>()
    };
    match &pool {
        Some(p) => p.install(work),
        None => work(),
    }
}

/// Entry point for `--details` (full/limited rebuild — overwrites the DB).
pub fn run(args: &crate::Args) -> Result<(), Box<dyn std::error::Error>> {
    let client = http_client()?;
    let refs = collect_udi_refs(&client, args.page_size, args.details_limit)?;
    let total = refs.len();
    if total == 0 {
        return Err("No udiDi references collected".into());
    }
    let threads = args.details_threads.max(1) as usize;
    let db_dir = crate::app_data_dir().join("db");
    let migel = crate::triage::load_migel_matches(&db_dir);
    eprintln!(
        "[details] Fetching {} detail records with {} threads ({} MiGeL lay-use matches loaded) ...",
        total,
        threads,
        migel.len()
    );

    let refptrs: Vec<&UdiRef> = refs.iter().collect();
    let rows = fetch_rows(&refptrs, threads, &migel);
    let ok = rows.len();
    let failed = total - ok;

    let headers: Vec<String> = HEADERS.iter().map(|h| h.to_string()).collect();
    let db_path = export::output_db_fixed("udi_details")?;
    export::write_sqlite_table(&headers, &rows, &db_path, "udi_details")?;
    eprintln!("[details] SQLite written: {} ({} rows)", db_path, rows.len());
    {
        let conn = rusqlite::Connection::open(&db_path)?;
        conn.execute_batch("DROP TABLE IF EXISTS udi_packages;")?;
        if let Some(n) = ensure_package_index(&conn)? {
            eprintln!("[details] built package UDI-DI index: {} package codes", n);
        }
    }
    prune_old_dbs(&db_dir);

    if args.csv {
        let csv_path = export::output_csv("udi_details")?;
        export::write_csv(&headers, &rows, &csv_path)?;
        eprintln!("[details] CSV written: {}", csv_path);
    }

    eprintln!(
        "[details] Done. {} detail records ({} ok, {} failed) of {} requested.",
        rows.len(),
        ok,
        failed,
        total
    );
    Ok(())
}

/// Find the newest `udi_details_DD.MM.YYYY.db` in the db dir, by the date in
/// the filename (mtime only breaks ties).
///
/// Not by mtime alone: this DB is carried forward from the previous day and
/// gets copied and restored, so a fresher mtime does not mean a later day —
/// and lexical order is worse still, `udi_details_01.09.2026.db` sorting
/// *before* `udi_details_28.08.2026.db`.
pub fn find_latest_db(db_dir: &std::path::Path) -> Option<std::path::PathBuf> {
    let fixed = db_dir.join(DETAILS_DB_FILE);
    if fixed.exists() {
        return Some(fixed);
    }
    crate::export::find_latest_dated_db(db_dir, "udi_details_")
}

/// The single details DB (20.11.2026, maintainer decision): `db/udi_details.db`,
/// updated in place every day instead of a new ~3 GB dated copy per day.
/// Legacy dated `udi_details_DD.MM.YYYY.db` files are only read as a fallback
/// (and once, to seed this file).
pub const DETAILS_DB_FILE: &str = "udi_details.db";

/// EMDN prefixes for limb prostheses (Y0618 upper, Y0624 lower extremity).
/// Routed to MiGeL `24.03.01.00.1` *Prothesen der Extremitäten, inkl.
/// Prothesenzubehör* (SVOT / OSM tariff) — maintainer decision 10.11.2026.
pub const LIMB_PROSTHESIS_EMDN_PREFIXES: &[&str] = &["Y0618", "Y0624"];
pub const LIMB_PROSTHESIS_MIGEL_CODE: &str = "24.03.01.00.1";

/// udiDiCodes whose EMDN code starts with one of `prefixes`, read from the
/// newest `udi_details_*.db`. The list endpoint the matcher runs on carries no
/// EMDN, so this is the only way to route by nomenclature. Best-effort: an
/// empty set when no details DB exists (rows filed today are only seen from
/// the next run on, once the incremental update has fetched their details).
/// Implantable rows are skipped (23.12.2026): an osseointegrated limb fixture
/// (Permedica OPL) or a cosmetic calf implant (Eurosilicone) carries a
/// limb-prosthesis EMDN but is surgery, not an orthopaedic-technician's prosthesis.
/// Össur model BU00067 is skipped too (29.12.2026): the Rebound ACL / PCL knee braces,
/// the ACL ones filed under the transtibial-prosthesis EMDN Y062409.
pub fn load_udis_with_emdn_prefix(
    db_dir: &std::path::Path,
    prefixes: &[&str],
) -> std::collections::HashSet<String> {
    let mut out = std::collections::HashSet::new();
    let Some(path) = find_latest_db(db_dir) else {
        return out;
    };
    let Ok(conn) = rusqlite::Connection::open_with_flags(
        &path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    ) else {
        return out;
    };
    for pre in prefixes {
        let Ok(mut stmt) =
            conn.prepare(
            "SELECT udiDiCode FROM udi_details WHERE emdnCode LIKE ?1 || '%' \
             AND COALESCE(implantable, '') <> 'true' \
             AND NOT (companyName = 'Össur Iceland ehf.' \
                      AND COALESCE(json_extract(rawJson, '$.basicUdi.modelName'), '') = 'BU00067')",
        )
        else {
            continue;
        };
        let codes: Vec<String> = match stmt.query_map([pre], |r| r.get::<_, String>(0)) {
            Ok(rows) => rows.flatten().collect(),
            Err(_) => continue,
        };
        out.extend(codes);
    }
    out
}

/// Ensure the `udi_details` table exists and has every column in `HEADERS`
/// (migrates older DBs via `ALTER TABLE ADD COLUMN`).
fn ensure_schema(conn: &rusqlite::Connection) -> Result<(), Box<dyn std::error::Error>> {
    let quote = |s: &str| format!("\"{}\"", s.replace('"', "\"\""));
    let table_exists: bool = conn
        .query_row(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='udi_details'",
            [],
            |_| Ok(true),
        )
        .unwrap_or(false);
    if !table_exists {
        let cols: Vec<String> = HEADERS.iter().map(|h| format!("{} TEXT", quote(h))).collect();
        conn.execute(
            &format!("CREATE TABLE udi_details ({})", cols.join(", ")),
            [],
        )?;
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_udiDiCode ON udi_details(\"udiDiCode\")",
            [],
        )?;
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_udiDiId ON udi_details(\"udiDiId\")",
            [],
        )?;
        return Ok(());
    }
    let existing: std::collections::HashSet<String> = conn
        .prepare("PRAGMA table_info(udi_details)")?
        .query_map([], |r| r.get::<_, String>(1))?
        .filter_map(|r| r.ok())
        .collect();
    for h in HEADERS {
        if !existing.contains(*h) {
            conn.execute(
                &format!("ALTER TABLE udi_details ADD COLUMN {} TEXT", quote(h)),
                [],
            )?;
        }
    }
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_udiDiId ON udi_details(\"udiDiId\")",
        [],
    )?;
    Ok(())
}

/// How many legacy dated `udi_details_*.db` files to keep (maintainer decision
/// 20.11.2026). No new dated files are written since the switch to the single
/// `udi_details.db`; the newest three stay as fallback copies.
pub const KEEP_DETAILS_DBS: usize = 3;

/// Delete older dated details DBs after a successful write. Non-fatal: a
/// failed deletion is logged, never fails the run.
fn prune_old_dbs(db_dir: &std::path::Path) {
    match export::prune_dated_dbs(db_dir, "udi_details_", KEEP_DETAILS_DBS) {
        Ok(deleted) if !deleted.is_empty() => eprintln!(
            "[details] pruned {} old details DB(s), keeping the newest {}",
            deleted.len(),
            KEEP_DETAILS_DBS
        ),
        Ok(_) => {}
        Err(e) => eprintln!("[details] warning: could not prune old details DBs: {e}"),
    }
}

/// Package UDI-DI index (20.11.2026): one row per package `diCode` found
/// anywhere in a base unit's `udiDi.packages` tree (nested `children` = outer
/// levels; level 1 = directly around the base unit). Lets `--gtin` resolve a
/// package code with an index hit instead of a ~8 s `rawJson LIKE` scan.
const PACKAGE_INDEX_SELECT: &str = "SELECT j.value, d.udiDiCode, d.udiDiId, \
     CAST((length(j.fullkey) - length(replace(j.fullkey, 'children', ''))) / 8 + 1 AS TEXT) \
     FROM udi_details d, json_tree(d.rawJson, '$.udiDi.packages') j \
     WHERE j.key = 'diCode' AND j.type = 'text'";

/// Create `udi_packages` if missing and fill it from the whole corpus (one-time,
/// ~10–30 s on 660k rows). Returns `Some(rows)` when it built the table, `None`
/// when it already existed (then the incremental update keeps it current).
pub fn ensure_package_index(
    conn: &rusqlite::Connection,
) -> Result<Option<usize>, Box<dyn std::error::Error>> {
    let exists: bool = conn
        .query_row(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='udi_packages'",
            [],
            |_| Ok(true),
        )
        .unwrap_or(false);
    if exists {
        return Ok(None);
    }
    conn.execute_batch(
        "CREATE TABLE udi_packages (packageUdiDiCode TEXT, udiDiCode TEXT, udiDiId TEXT, level TEXT);",
    )?;
    let n = conn.execute(
        &format!(
            "INSERT INTO udi_packages {} AND d.rawJson LIKE '%\"packages\":[{{%'",
            PACKAGE_INDEX_SELECT
        ),
        [],
    )?;
    conn.execute_batch(
        "CREATE INDEX IF NOT EXISTS idx_pkg_code ON udi_packages(packageUdiDiCode);
         CREATE INDEX IF NOT EXISTS idx_pkg_udi ON udi_packages(udiDiId);",
    )?;
    Ok(Some(n))
}

/// Incrementally update the `udi_details` DB from an already-downloaded basic-UDI
/// list. Fetches details only for NEW or CHANGED udiDis (change key:
/// `lastModifiedAt`), replaces changed rows, and removes delisted ones. Carries
/// the latest existing DB forward into today's date-stamped file. Reuses the
/// caller's UDI download (no extra list request).
pub fn update_details(
    values: &[Value],
    threads: u32,
) -> Result<(), Box<dyn std::error::Error>> {
    use std::collections::{HashMap, HashSet};

    let db_dir = crate::app_data_dir().join("db");
    std::fs::create_dir_all(&db_dir)?;
    let today_path = db_dir.join(DETAILS_DB_FILE).to_string_lossy().to_string();

    // One-time migration: seed the single DB from the newest legacy dated file.
    // From then on it is updated in place (SQLite transactions keep a failed
    // run from leaving it half-written).
    if !std::path::Path::new(&today_path).exists() {
        if let Some(src) = crate::export::find_latest_dated_db(&db_dir, "udi_details_") {
            std::fs::copy(&src, &today_path)?;
            eprintln!(
                "[details] Seeded {} from {} (single details DB, updated in place from now on)",
                today_path,
                src.display()
            );
        }
    }

    let refs = refs_from_values(values);
    eprintln!("[details] {} udiDi refs in current list", refs.len());

    let mut conn = rusqlite::Connection::open(&today_path)?;
    ensure_schema(&conn)?;
    if let Some(n) = ensure_package_index(&conn)? {
        eprintln!("[details] built package UDI-DI index: {} package codes", n);
    }

    // One-time backfill: fill lastModifiedAt for legacy rows from rawJson so
    // change-detection works for the whole corpus, not just newly-added rows.
    let backfilled = conn.execute(
        "UPDATE udi_details SET lastModifiedAt = json_extract(rawJson, '$.udiDi.lastModifiedAt') \
         WHERE (lastModifiedAt IS NULL OR lastModifiedAt = '') AND rawJson IS NOT NULL",
        [],
    )?;
    if backfilled > 0 {
        eprintln!("[details] backfilled lastModifiedAt for {} legacy rows", backfilled);
    }

    // Existing state: udiDiId -> lastModifiedAt.
    let existing: HashMap<String, String> = {
        let mut stmt = conn.prepare("SELECT udiDiId, IFNULL(lastModifiedAt,'') FROM udi_details")?;
        let it = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?;
        it.filter_map(|r| r.ok()).collect()
    };
    let current_ids: HashSet<&str> = refs.iter().map(|r| r.udi_di_id.as_str()).collect();

    // New = unknown id; Changed = known id whose stored lastModifiedAt differs
    // (only when we actually have a stored timestamp).
    let to_fetch: Vec<&UdiRef> = refs
        .iter()
        .filter(|r| match existing.get(&r.udi_di_id) {
            None => true,
            Some(lmt) => !lmt.is_empty() && *lmt != r.last_modified_at,
        })
        .collect();
    let delisted: Vec<String> = existing
        .keys()
        .filter(|id| !current_ids.contains(id.as_str()))
        .cloned()
        .collect();

    // `existing` holds only ids we already have, so the NEW ones must not be
    // subtracted from it (they were never in there) while the delisted ones
    // must be — subtracting `to_fetch` wholesale did both wrong.
    let changed = to_fetch
        .iter()
        .filter(|r| existing.contains_key(&r.udi_di_id))
        .count();
    let unchanged = existing
        .len()
        .saturating_sub(delisted.len())
        .saturating_sub(changed);
    eprintln!(
        "[details] incremental: {} to fetch ({} new, {} changed), {} delisted, {} unchanged",
        to_fetch.len(),
        to_fetch.len() - changed,
        changed,
        delisted.len(),
        unchanged
    );

    // Fetch the delta. MiGeL matches (KLV Art. 20 lay-use) feed the triage; the
    // daily --migel hook has already written today's MiGeL DB by this point.
    let migel = crate::triage::load_migel_matches(&db_dir);
    let rows = if to_fetch.is_empty() {
        Vec::new()
    } else {
        fetch_rows(&to_fetch, threads.max(1) as usize, &migel)
    };
    // udiDiId is column index 1 in HEADERS order.
    let fetched_ids: HashSet<String> = rows.iter().map(|r| r[1].clone()).collect();

    // Apply: delete rows we can replace (successfully fetched) + delisted, then insert.
    let quote = |s: &str| format!("\"{}\"", s.replace('"', "\"\""));
    let cols_sql = HEADERS.iter().map(|h| quote(h)).collect::<Vec<_>>().join(", ");
    let ph = vec!["?"; HEADERS.len()].join(", ");
    let insert_sql = format!("INSERT INTO udi_details ({}) VALUES ({})", cols_sql, ph);

    let tx = conn.transaction()?;
    {
        let mut del = tx.prepare("DELETE FROM udi_details WHERE udiDiId = ?")?;
        let mut del_pkg = tx.prepare("DELETE FROM udi_packages WHERE udiDiId = ?")?;
        for id in fetched_ids.iter().chain(delisted.iter()) {
            del.execute([id])?;
            del_pkg.execute([id])?;
        }
        let mut ins = tx.prepare(&insert_sql)?;
        let mut ins_pkg = tx.prepare(&format!(
            "INSERT INTO udi_packages {} AND d.udiDiId = ?1",
            PACKAGE_INDEX_SELECT
        ))?;
        for row in &rows {
            let params: Vec<&dyn rusqlite::types::ToSql> =
                row.iter().map(|s| s as &dyn rusqlite::types::ToSql).collect();
            ins.execute(params.as_slice())?;
            ins_pkg.execute([&row[1]])?;
        }
    }
    tx.commit()?;

    let final_count: i64 =
        conn.query_row("SELECT COUNT(*) FROM udi_details", [], |r| r.get(0))?;
    eprintln!(
        "[details] update done: +{} inserted, -{} delisted → {} rows in {}",
        rows.len(),
        delisted.len(),
        final_count,
        today_path
    );
    drop(conn);
    prune_old_dbs(&db_dir);
    Ok(())
}

/// Standalone `--details-update`: download the list and run an incremental update.
pub fn run_update(args: &crate::Args) -> Result<(), Box<dyn std::error::Error>> {
    let values = crate::download::udi_list(args)?;
    update_details(&values, args.details_threads)
}
