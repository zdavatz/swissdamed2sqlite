use serde_json::Value;
use std::collections::BTreeMap;
use std::fs;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::Duration;

const BROWSER_USER_AGENT: &str =
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/140.0.0.0 Safari/537.36";

/// Create a reqwest blocking client with cookie store and browser-like User-Agent.
pub fn http_client() -> Result<reqwest::blocking::Client, Box<dyn std::error::Error>> {
    Ok(reqwest::blocking::Client::builder()
        .cookie_store(true)
        .user_agent(BROWSER_USER_AGENT)
        .build()?)
}

/// Parallel list-download workers unless `--list-threads` says otherwise.
pub const DEFAULT_LIST_THREADS: usize = 16;

/// Attempts per list page before the whole download is given up. A missing page
/// would look like 50 delisted products, so there is no "skip and carry on".
const PAGE_ATTEMPTS: u32 = 8;

/// Per list page. The client default of 30 s is too short for deep pages, which
/// the server answers ever more slowly under parallel load.
const PAGE_TIMEOUT: Duration = Duration::from_secs(120);

/// `--reuse-list` refuses a saved list older than this: `update_details` treats
/// everything missing from the list as delisted.
const MAX_LIST_AGE: Duration = Duration::from_secs(12 * 3600);

pub fn download_all_pages(page_size: u32) -> Result<Vec<Value>, Box<dyn std::error::Error>> {
    download_udi_list(page_size, DEFAULT_LIST_THREADS)
}

fn download_udi_list(
    page_size: u32,
    threads: usize,
) -> Result<Vec<Value>, Box<dyn std::error::Error>> {
    download_pages(
        "https://swissdamed.ch/public/udi/basic-udis",
        "UDI",
        page_size,
        threads,
    )
}

pub fn download_all_pages_from(
    base_url: &str,
    label: &str,
    page_size: u32,
) -> Result<Vec<Value>, Box<dyn std::error::Error>> {
    download_pages(base_url, label, page_size, DEFAULT_LIST_THREADS)
}

/// The UDI list for a CLI run: `--file`, else with `--reuse-list` the list the
/// previous run saved, else a fresh download (which is then saved for reuse).
pub fn udi_list(args: &crate::Args) -> Result<Vec<Value>, Box<dyn std::error::Error>> {
    if let Some(ref path) = args.file {
        eprintln!("Loading from file: {}", path.display());
        return load_json_file(path);
    }
    let path = crate::app_data_dir().join("cache").join("basic_udis.json");
    if args.reuse_list {
        return load_saved_list(&path, MAX_LIST_AGE);
    }
    let values = download_udi_list(args.page_size, args.list_threads as usize)?;
    // The saved copy is a convenience, so failing to write it is not fatal.
    if let Err(e) = save_list(&path, &values) {
        eprintln!("Warning: could not save the UDI list to {}: {}", path.display(), e);
    }
    Ok(values)
}

/// Written to a temporary file first, so an interrupted run never leaves a
/// truncated list behind.
fn save_list(path: &Path, values: &[Value]) -> Result<(), Box<dyn std::error::Error>> {
    if let Some(dir) = path.parent() {
        fs::create_dir_all(dir)?;
    }
    let tmp = path.with_extension("json.tmp");
    let mut out = BufWriter::new(fs::File::create(&tmp)?);
    serde_json::to_writer(&mut out, values)?;
    out.flush()?;
    drop(out);
    fs::rename(&tmp, path)?;
    eprintln!("UDI list saved: {} ({} items)", path.display(), values.len());
    Ok(())
}

fn load_saved_list(
    path: &Path,
    max_age: Duration,
) -> Result<Vec<Value>, Box<dyn std::error::Error>> {
    let meta = fs::metadata(path).map_err(|e| {
        format!("--reuse-list: no saved list at {} ({}), run once without it", path.display(), e)
    })?;
    // A modification time in the future counts as fresh.
    let age = meta.modified()?.elapsed().unwrap_or_default();
    if age > max_age {
        return Err(format!(
            "--reuse-list: the saved list is {} h old (limit {} h), run once without it",
            age.as_secs() / 3600,
            max_age.as_secs() / 3600
        )
        .into());
    }
    let values: Vec<Value> = serde_json::from_slice(&fs::read(path)?)?;
    eprintln!(
        "Reusing the saved UDI list: {} items, {} min old",
        values.len(),
        age.as_secs() / 60
    );
    Ok(values)
}

fn download_pages(
    base_url: &str,
    label: &str,
    page_size: u32,
    threads: usize,
) -> Result<Vec<Value>, Box<dyn std::error::Error>> {
    let threads = threads.max(1);
    eprintln!("[{}] Downloading with {} threads ...", label, threads);
    // One client per worker: each keeps its own load-balancer session cookie.
    let clients = (0..threads)
        .map(|_| http_client())
        .collect::<Result<Vec<_>, _>>()?;
    let items = AtomicUsize::new(0);
    let pages = AtomicUsize::new(0);
    let all = collect_pages(&clients, page_size as usize, |client, page| {
        let values = fetch_page(client, base_url, label, page, page_size)?;
        let total = items.fetch_add(values.len(), Ordering::Relaxed) + values.len();
        let n = pages.fetch_add(1, Ordering::Relaxed) + 1;
        if n % 100 == 0 {
            eprintln!("[{}]   {} pages, {} items so far", label, n, total);
        }
        Ok(values)
    })?;
    eprintln!("[{}] Download complete: {} items total.", label, all.len());
    Ok(all)
}

/// Fetch pages 0, 1, 2, … with one thread per worker until a page comes back
/// short, and return the items in page order. The API caps its `total` field at
/// 501, so the short page is the only end marker; pages past the end come back
/// empty. Any failed page fails the whole download.
fn collect_pages<W: Sync>(
    workers: &[W],
    page_size: usize,
    fetch: impl Fn(&W, u32) -> Result<Vec<Value>, String> + Sync,
) -> Result<Vec<Value>, String> {
    let next = AtomicU32::new(0);
    let last = AtomicU32::new(u32::MAX);
    let failed: Mutex<Option<String>> = Mutex::new(None);
    let done: Mutex<BTreeMap<u32, Vec<Value>>> = Mutex::new(BTreeMap::new());

    std::thread::scope(|s| {
        for worker in workers {
            let (next, last, failed, done, fetch) = (&next, &last, &failed, &done, &fetch);
            s.spawn(move || loop {
                let page = next.fetch_add(1, Ordering::SeqCst);
                if page > last.load(Ordering::SeqCst) || failed.lock().unwrap().is_some() {
                    break;
                }
                match fetch(worker, page) {
                    Ok(values) => {
                        if values.len() < page_size {
                            last.fetch_min(page, Ordering::SeqCst);
                        }
                        done.lock().unwrap().insert(page, values);
                    }
                    Err(e) => {
                        failed.lock().unwrap().get_or_insert(e);
                        break;
                    }
                }
            });
        }
    });

    if let Some(e) = failed.into_inner().unwrap() {
        return Err(e);
    }
    let last = last.into_inner();
    let mut all = Vec::new();
    for (page, values) in done.into_inner().unwrap() {
        if page > last && !values.is_empty() {
            return Err(format!(
                "page {} came back short although page {} still has items",
                last, page
            ));
        }
        all.extend(values);
    }
    Ok(all)
}

/// One list page, retried on network errors, 429 and 5xx.
fn fetch_page(
    client: &reqwest::blocking::Client,
    base_url: &str,
    label: &str,
    page: u32,
    page_size: u32,
) -> Result<Vec<Value>, String> {
    let url = format!("{}?page={}&size={}", base_url, page, page_size);
    let mut attempt = 1;
    loop {
        let (error, retry) = match request_page(client, &url) {
            Ok(values) => return Ok(values),
            Err(e) => e,
        };
        if !retry || attempt == PAGE_ATTEMPTS {
            return Err(format!("{} (page {}, attempt {})", error, page, attempt));
        }
        eprintln!("[{}]   page {}: {}, retrying", label, page, error);
        std::thread::sleep(Duration::from_secs((1u64 << attempt).min(30)));
        attempt += 1;
    }
}

/// The error side carries whether a retry makes sense.
fn request_page(
    client: &reqwest::blocking::Client,
    url: &str,
) -> Result<Vec<Value>, (String, bool)> {
    let resp = client
        .post(url)
        .timeout(PAGE_TIMEOUT)
        .header("Accept", "application/json, text/plain, */*")
        .header("Content-Type", "application/json")
        .body("{}")
        .send()
        .map_err(|e| {
            let kind = if e.is_timeout() { "timeout" } else { "request error" };
            (format!("{}: {}", kind, e), true)
        })?;
    let status = resp.status();
    if !status.is_success() {
        let retry = status.is_server_error() || status.as_u16() == 429;
        return Err((format!("HTTP error: {}", status), retry));
    }
    let mut body: Value = resp
        .json()
        .map_err(|e| (format!("unreadable response: {}", e), true))?;
    match body.get_mut("values").map(Value::take) {
        Some(Value::Array(values)) => Ok(values),
        _ => Err(("Response missing 'values' array".to_string(), false)),
    }
}

pub fn load_json_file(path: &PathBuf) -> Result<Vec<Value>, Box<dyn std::error::Error>> {
    let content = fs::read_to_string(path)?;
    let parsed: Value = serde_json::from_str(&content)?;

    if let Some(arr) = parsed.get("values").and_then(|v| v.as_array()) {
        Ok(arr.clone())
    } else if let Some(arr) = parsed.as_array() {
        Ok(arr.clone())
    } else {
        Err("JSON must contain a 'values' array or be a top-level array".into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Serves `total` numbered items in pages of 10; early pages answer slowest,
    /// so they finish out of order.
    fn serve(total: usize) -> impl Fn(&(), u32) -> Result<Vec<Value>, String> {
        move |_, page| {
            std::thread::sleep(Duration::from_millis(8u64.saturating_sub(page as u64)));
            let start = page as usize * 10;
            Ok((start..total.min(start + 10)).map(Value::from).collect())
        }
    }

    #[test]
    fn pages_are_complete_and_in_order() {
        // empty list, short only page, exact multiple of the page size, short last page
        for total in [0, 3, 50, 57] {
            for threads in [1, 8] {
                let got = collect_pages(&vec![(); threads], 10, serve(total)).unwrap();
                let want: Vec<Value> = (0..total).map(Value::from).collect();
                assert_eq!(got, want, "total {total}, {threads} threads");
            }
        }
    }

    #[test]
    fn a_failed_page_fails_the_download() {
        let ok = serve(200);
        let res = collect_pages(&[(); 4], 10, |w, p| {
            if p == 7 { Err("boom".to_string()) } else { ok(w, p) }
        });
        assert_eq!(res.unwrap_err(), "boom");
    }

    #[test]
    fn a_short_page_in_the_middle_is_an_error() {
        let ok = serve(200);
        // page 2 answers last, so later full pages have arrived by then
        let res = collect_pages(&[(); 4], 10, |w, p| {
            if p == 2 {
                std::thread::sleep(Duration::from_millis(60));
                return Ok(vec![Value::from(1)]);
            }
            ok(w, p)
        });
        assert!(res.unwrap_err().contains("page 2 came back short"));
    }

    #[test]
    fn saved_list_round_trips_and_expires() {
        let dir = std::env::temp_dir().join(format!("swissdamed_list_{}", std::process::id()));
        let path = dir.join("cache").join("basic_udis.json");
        assert!(load_saved_list(&path, MAX_LIST_AGE).is_err());
        let values = vec![serde_json::json!({"id": "a", "n": "Käthe"})];
        save_list(&path, &values).unwrap();
        assert_eq!(load_saved_list(&path, MAX_LIST_AGE).unwrap(), values);
        std::thread::sleep(Duration::from_millis(20));
        assert!(load_saved_list(&path, Duration::from_millis(1)).is_err());
        fs::remove_dir_all(&dir).unwrap();
    }
}
