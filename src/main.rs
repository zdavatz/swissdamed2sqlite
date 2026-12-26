#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

pub mod credentials;
pub mod data;
pub mod details;
pub mod diff;
pub mod download;
mod detail_rules;
mod error_report;
pub mod export;
pub mod gdrive;
pub mod gtin_lookup;
pub mod gtin_report;
mod gui;
pub mod linkedin;
pub mod migel;
pub mod migel_source;
mod migel_stats;
pub mod reports;
pub mod sigvaris_shop;
pub mod status_pdf;
pub mod triage;
pub mod twitter;

use clap::Parser;
use std::fs;
use std::path::PathBuf;
use std::process::Command;

const APP_DIR_NAME: &str = "swissdamed2sqlite";

/// Return the application data directory (`~/swissdamed2sqlite/`).
/// Under macOS App Sandbox, uses the container directory.
/// On Windows uses `%USERPROFILE%\swissdamed2sqlite\`.
/// Falls back to the current working directory.
pub fn app_data_dir() -> PathBuf {
    // macOS sandbox
    if let Ok(container) = std::env::var("APP_SANDBOX_CONTAINER_ID") {
        if !container.is_empty() {
            if let Some(home) = std::env::var_os("HOME") {
                let dir = PathBuf::from(home).join(APP_DIR_NAME);
                let _ = fs::create_dir_all(&dir);
                return dir;
            }
        }
    }

    #[cfg(target_os = "windows")]
    let home = std::env::var_os("USERPROFILE");
    #[cfg(not(target_os = "windows"))]
    let home = std::env::var_os("HOME");

    if let Some(home) = home {
        let dir = PathBuf::from(home).join(APP_DIR_NAME);
        let _ = fs::create_dir_all(&dir);
        return dir;
    }

    std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."))
}

/// Configuration loaded from config.toml in the app data directory.
/// CLI arguments take precedence; config file provides fallback defaults.
#[derive(serde::Deserialize, Default)]
pub struct Config {
    pub scp: Option<String>,
    pub gdrive_folder: Option<String>,
    pub gdrive_key: Option<String>,
    pub gdrive_email: Option<String>,
}

impl Config {
    /// Load config from `<app_data_dir>/config.toml`, returning default if file doesn't exist.
    pub fn load() -> Config {
        let path = app_data_dir().join("config.toml");
        match fs::read_to_string(&path) {
            Ok(contents) => toml::from_str(&contents).unwrap_or_else(|e| {
                eprintln!("Warning: failed to parse {}: {}", path.display(), e);
                Config::default()
            }),
            Err(_) => Config::default(),
        }
    }
}

/// Resolve a setting: CLI arg takes precedence, then config file.
/// Returns an error message if neither provides a value.
pub fn resolve_setting(
    cli: &Option<String>,
    config: &Option<String>,
    name: &str,
) -> Result<String, Box<dyn std::error::Error>> {
    cli.clone()
        .filter(|s| !s.is_empty())
        .or_else(|| config.clone().filter(|s| !s.is_empty()))
        .ok_or_else(|| {
            format!(
                "Missing required setting: --{name}. \
                 Provide it via CLI argument or set it in {}.",
                app_data_dir().join("config.toml").display()
            )
            .into()
        })
}

/// Download Swiss DAMED UDI data and convert to CSV or SQLite
#[derive(Parser, Debug)]
#[command(name = "swissdamed2sqlite", version, about)]
pub struct Args {
    /// Output as CSV file
    #[arg(long)]
    pub csv: bool,

    /// Output as SQLite database
    #[arg(long)]
    pub sqlite: bool,

    /// Use an existing JSON file instead of downloading
    #[arg(long, short = 'f')]
    pub file: Option<PathBuf>,

    /// Page size for API requests (default: 50)
    #[arg(long, default_value_t = 50)]
    pub page_size: u32,

    /// Number of parallel worker threads for downloading the product list
    #[arg(long, default_value_t = 16)]
    pub list_threads: u32,

    /// Reuse the product list saved by the previous run (at most 12 h old) instead
    /// of downloading it again, e.g. for a verification run
    #[arg(long, conflicts_with = "file")]
    pub reuse_list: bool,

    /// Deploy SQLite DB to remote server via scp
    #[arg(long)]
    pub deploy: bool,

    /// Remote scp target
    #[arg(long)]
    pub scp: Option<String>,

    /// Diff two CSV files and output changes to diff/ folder
    #[arg(long, num_args = 2, value_names = ["OLD_CSV", "NEW_CSV"])]
    pub diff: Option<Vec<PathBuf>>,

    /// Match UDI entries against MiGel codes and output matched results
    #[arg(long)]
    pub migel: bool,

    /// Render the MiGeL stats PNG from the latest existing migel SQLite DB
    #[arg(long)]
    pub migel_stats: bool,

    /// List MiGeL positions whose number starts with one of the given prefixes
    /// (e.g. `--migel-positions 05.02 22.07`). Reads `--migel-xlsx`, else the
    /// last downloaded `migel.xlsx` in cwd, else the pinned test fixture.
    #[arg(long, num_args = 1.., value_name = "PREFIX")]
    pub migel_positions: Option<Vec<String>>,

    /// MiGeL XLSX to read for --migel-positions.
    #[arg(long)]
    pub migel_xlsx: Option<PathBuf>,

    /// Download actors data
    #[arg(long)]
    pub actors: bool,

    /// Download mandates data
    #[arg(long)]
    pub mandates: bool,

    /// Show all mandates for actors of type AR (joined output)
    #[arg(long)]
    pub ar_mandates: bool,

    /// CH-REP only: companies with only AR/IM roles (no MF or PR under same UID)
    #[arg(long)]
    pub ch_rep: bool,

    /// CH-REP companies ranked by number of mandates
    #[arg(long)]
    pub ch_rep_mandates: bool,

    /// Restrict --ch-rep-mandates to AR role only (true CH-REPs)
    #[arg(long)]
    pub ar_only: bool,

    /// Look up all SRNs for a given CHRN (e.g. CHRN-AR-20000807)
    #[arg(long)]
    pub lookup_chrn: Option<String>,

    /// Upload CSV files to Google Drive
    #[arg(long)]
    pub gdrive: bool,

    /// Google Drive folder ID
    #[arg(long)]
    pub gdrive_folder: Option<String>,

    /// Path to .p12 service account key
    #[arg(long)]
    pub gdrive_key: Option<String>,

    /// Service account email
    #[arg(long)]
    pub gdrive_email: Option<String>,

    /// Google Workspace user to impersonate for Drive upload (required with --gdrive)
    #[arg(long)]
    pub gdrive_sub: Option<String>,

    /// Send CSV as email attachment to this address (comma-separated for multiple)
    #[arg(long)]
    pub mailto: Option<String>,

    /// Custom email subject line (default: "swissdamed2sqlite: <filename>")
    #[arg(long)]
    pub mail_subject: Option<String>,

    /// Rank companies by number of UDI products (descending)
    #[arg(long)]
    pub company_ranking: bool,

    /// Export unique SRNs with manufacturer and mandate holder info
    #[arg(long)]
    pub unique_srns: bool,

    /// Scrape the SIGVARIS shop and build a GTIN→MiGeL override SQLite DB
    #[arg(long)]
    pub sigvaris_shop: bool,

    /// After generating the MiGeL stats PNG, publish it to LinkedIn
    #[arg(long)]
    pub linkedin: bool,

    /// After generating the MiGeL stats PNG, publish it to X / Twitter
    #[arg(long)]
    pub twitter: bool,

    /// Delete a previously published LinkedIn post. Accepts a bare post URN
    /// (urn:li:share:… / urn:li:ugcPost:…) or a full feed URL. Runs standalone
    /// (no download/match) and exits.
    #[arg(long, value_name = "URN_OR_URL")]
    pub linkedin_delete: Option<String>,

    /// Publish a PDF to LinkedIn as a document post. Needs --linkedin-text
    /// (file with the post text) and optionally --linkedin-title. Standalone.
    #[arg(long, value_name = "PDF")]
    pub linkedin_pdf: Option<PathBuf>,

    /// Text file holding the commentary for --linkedin-pdf
    #[arg(long, value_name = "TXT")]
    pub linkedin_text: Option<PathBuf>,

    /// Document title for --linkedin-pdf (default: PDF file stem)
    #[arg(long)]
    pub linkedin_title: Option<String>,

    /// Fetch per-device detail records (EMDN nomenclature = "Zweckbestimmung",
    /// additional description, and MDR/IVD yes/no characteristics) via the
    /// /public/udi/udi-dis/{id}/details endpoint and write them to SQLite.
    #[arg(long)]
    pub details: bool,

    /// Max number of udiDi detail records to fetch for --details (0 = all).
    #[arg(long, default_value_t = 500)]
    pub details_limit: u32,

    /// Number of parallel worker threads for --details fetching.
    #[arg(long, default_value_t = 32)]
    pub details_threads: u32,

    /// Classify products in the latest udi_details DB as public vs professional
    /// (triage — decision-support only, NOT a compliance determination). No download.
    #[arg(long)]
    pub triage: bool,

    /// Incrementally update the udi_details DB: fetch details only for new/changed
    /// udiDis (downloads the list, appends to the latest DB).
    #[arg(long)]
    pub details_update: bool,

    /// Skip the incremental details update that --migel runs by default.
    #[arg(long)]
    pub skip_details: bool,

    /// Render a one-page A4 status PDF (+ nomenclature legend with source links)
    /// from the latest udi_details DB. No download.
    #[arg(long)]
    pub status_pdf: bool,

    /// Download a file from Google Drive by its file ID (raw bytes; native
    /// Google Docs/Sheets have none and are rejected with an explanation).
    /// Writes to --out or the file's own name in the current directory.
    #[arg(long, value_name = "FILE_ID")]
    pub gdrive_download: Option<String>,

    /// Search the mailbox named by --gdrive-sub with a Gmail query,
    /// e.g. 'from:someone@example.com has:attachment'.
    #[arg(long, value_name = "QUERY")]
    pub gmail_search: Option<String>,

    /// Save every attachment of one Gmail message (id from --gmail-search)
    /// into --out or the current directory.
    #[arg(long, value_name = "MESSAGE_ID")]
    pub gmail_attachments: Option<String>,

    /// Print the whole thread of one Gmail message (id from --gmail-search)
    /// as plain text: headers and body of every message.
    #[arg(long, value_name = "MESSAGE_ID")]
    pub gmail_read: Option<String>,

    /// Create a draft in the mailbox named by --gdrive-sub. The body is read
    /// from this file (UTF-8 plain text). Combine with --to, --subject and/or
    /// --reply-to.
    #[arg(long, value_name = "BODY_FILE")]
    pub gmail_draft: Option<PathBuf>,

    /// Recipient for --gmail-draft (defaults to the sender of --reply-to).
    #[arg(long, value_name = "EMAIL")]
    pub to: Option<String>,

    /// Subject for --gmail-draft (defaults to "AW: <subject>" of --reply-to).
    #[arg(long, value_name = "TEXT")]
    pub subject: Option<String>,

    /// Gmail message id the draft answers; threads the draft into that conversation.
    #[arg(long, value_name = "MESSAGE_ID")]
    pub reply_to: Option<String>,

    /// Cc header for --gmail-draft (comma-separated addresses).
    #[arg(long, value_name = "EMAILS")]
    pub cc: Option<String>,

    /// Replace the content of an existing draft instead of creating a new one.
    #[arg(long, value_name = "DRAFT_ID")]
    pub update_draft: Option<String>,

    /// Join a partner's GTIN list (xlsx, GTIN in column A) against every source
    /// we hold and write one spreadsheet. Sources default to the newest local
    /// DBs; override any of them with the --*-db / --*-csv flags below.
    #[arg(long, value_name = "XLSX")]
    pub gtin_report: Option<PathBuf>,

    /// Look up one or more GTINs / UDI-DIs in the local DBs and print the full
    /// basic UDI-DI and UDI-DI detail record, triage and MiGeL match. EAN-13 and
    /// GTIN-14 spellings both work; package UDI-DIs resolve to their base unit.
    #[arg(long, num_args = 1.., value_name = "GTIN")]
    pub gtin: Option<Vec<String>>,

    /// With --gtin: print one JSON array (raw detail JSON + triage + MiGeL row) instead of text.
    #[arg(long)]
    pub gtin_json: bool,

    /// EUDAMED mirror DB for --gtin-report (from `eudamed2firstbase mirror`).
    #[arg(long, value_name = "DB")]
    pub eudamed_db: Option<PathBuf>,

    /// GS1 Switzerland firstbase.csv for --gtin-report.
    #[arg(long, value_name = "CSV")]
    pub firstbase_csv: Option<PathBuf>,

    /// GS1 GDSN Trustbox export (xlsx) for --gtin-report.
    #[arg(long, value_name = "XLSX")]
    pub trustbox_xlsx: Option<PathBuf>,

    /// Output path (--gdrive-download, --gtin-report) or directory (--gmail-attachments).
    #[arg(long, value_name = "PATH")]
    pub out: Option<PathBuf>,
}

// --- Main ---

/// Show an error dialog using a minimal eframe window (GUI mode)
/// or just print to stderr (CLI mode).
fn show_error_dialog(message: &str, is_gui_mode: bool) {
    eprintln!("Error: {}", message);
    if is_gui_mode {
        gui::run_error_dialog(message);
    }
}

fn main() {
    let is_gui_mode = std::env::args().skip(1).next().is_none();
    if let Err(e) = run() {
        show_error_dialog(&e.to_string(), is_gui_mode);
        std::process::exit(1);
    }
}

fn run() -> Result<(), Box<dyn std::error::Error>> {
    // No arguments → launch GUI
    let cli_args: Vec<String> = std::env::args().skip(1).collect();
    if cli_args.is_empty() {
        gui::run_gui().map_err(|e| format!("GUI error: {}", e))?;
        return Ok(());
    }

    // Re-attach console for CLI mode (windows_subsystem = "windows" hides it)
    #[cfg(windows)]
    {
        extern "system" {
            fn AttachConsole(dwProcessId: u32) -> i32;
        }
        const ATTACH_PARENT_PROCESS: u32 = 0xFFFFFFFF;
        unsafe {
            AttachConsole(ATTACH_PARENT_PROCESS);
        }
    }

    let args = Args::parse();

    // Handle --diff mode
    if let Some(ref diff_files) = args.diff {
        return diff::diff_csv_files(&diff_files[0], &diff_files[1]);
    }

    // Handle --migel mode
    if args.migel {
        return reports::run_migel(&args);
    }

    // Handle --sigvaris-shop mode (scrape shop.sigvaris.com, build override DB)
    if args.sigvaris_shop {
        return sigvaris_shop::run();
    }

    // Handle --details mode (per-device detail enrichment → SQLite)
    if args.details {
        return details::run(&args);
    }

    // Handle --triage mode (classify public vs professional in latest details DB)
    if args.triage {
        return triage::run();
    }

    // Handle --details-update mode (incremental details update)
    if args.details_update {
        return details::run_update(&args);
    }

    // Handle --status-pdf mode (render one-page status PDF from latest details DB)
    if args.status_pdf {
        return status_pdf::run();
    }

    // Single-GTIN lookup. Standalone: reads local DBs only, no download.
    if let Some(ref codes) = args.gtin {
        return gtin_lookup::run(codes, &app_data_dir().join("db"), args.gtin_json);
    }

    // Join a partner's GTIN list against our sources. Standalone: reads local
    // DBs only, no download.
    if let Some(ref list) = args.gtin_report {
        let db_dir = app_data_dir().join("db");
        let out = args
            .out
            .clone()
            .unwrap_or_else(|| app_data_dir().join("csv").join("gtin_report.xlsx"));
        if let Some(parent) = out.parent() {
            fs::create_dir_all(parent).ok();
        }
        let sources = gtin_report::Sources {
            swissdamed_db: details::find_latest_db(&db_dir),
            migel_db: Some(db_dir.join("swissdamed_migel.db")).filter(|p| p.exists()),
            eudamed_db: args.eudamed_db.clone().filter(|p| p.exists()),
            firstbase_csv: args.firstbase_csv.clone().filter(|p| p.exists()),
            trustbox_xlsx: args.trustbox_xlsx.clone().filter(|p| p.exists()),
        };
        gtin_report::run(list, &out, &sources)?;
        return Ok(());
    }

    // Google Drive / Gmail read modes. Standalone: no swissdamed download,
    // no report — they exist to pull a partner's file or mail into the pipeline.
    if let Some(ref file_id) = args.gdrive_download {
        let out = args
            .out
            .clone()
            .unwrap_or_else(|| PathBuf::from(format!("{file_id}.download")));
        gdrive::drive_download(&args, file_id, &out)?;
        return Ok(());
    }

    if let Some(ref query) = args.gmail_search {
        let hits = gdrive::gmail_search(&args, query, 25)?;
        if hits.is_empty() {
            eprintln!("[gmail] no messages match {query:?}");
        }
        for m in hits {
            println!("{}  {}  | {} | {}", m.id, m.date, m.from, m.subject);
        }
        return Ok(());
    }

    if let Some(ref msg_id) = args.gmail_attachments {
        let dir = args.out.clone().unwrap_or_else(|| PathBuf::from("."));
        gdrive::gmail_attachments(&args, msg_id, &dir)?;
        return Ok(());
    }

    if let Some(ref msg_id) = args.gmail_read {
        gdrive::gmail_read(&args, msg_id)?;
        return Ok(());
    }

    if let Some(ref body_file) = args.gmail_draft {
        let body = fs::read_to_string(body_file)?;
        gdrive::gmail_draft(
            &args,
            args.to.as_deref(),
            args.subject.as_deref(),
            &body,
            args.reply_to.as_deref(),
            args.cc.as_deref(),
            args.update_draft.as_deref(),
        )?;
        return Ok(());
    }

    // Handle --linkedin-pdf mode (publish a PDF document post, standalone)
    if let Some(ref pdf) = args.linkedin_pdf {
        let txt = args
            .linkedin_text
            .as_ref()
            .ok_or("--linkedin-pdf needs --linkedin-text <file>")?;
        let text = std::fs::read_to_string(txt)?;
        let title = args.linkedin_title.clone().unwrap_or_else(|| {
            pdf.file_stem().map(|s| s.to_string_lossy().into_owned()).unwrap_or_default()
        });
        let url = linkedin::publish_document(pdf, &title, text.trim())?;
        println!("{}", url);
        return Ok(());
    }

    // Handle --linkedin-delete mode (delete a post, no download/render)
    if let Some(ref post_ref) = args.linkedin_delete {
        linkedin::delete_post(post_ref)?;
        return Ok(());
    }

    // Handle --migel-positions (list MiGeL positions by prefix, no download)
    if let Some(ref prefixes) = args.migel_positions {
        let xlsx = args.migel_xlsx.clone().unwrap_or_else(|| {
            let live = PathBuf::from("migel.xlsx");
            if live.exists() {
                live
            } else {
                PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/migel.xlsx"))
            }
        });
        eprintln!("Reading {}", xlsx.display());
        for item in migel::parse_migel_items(&xlsx.to_string_lossy())? {
            if prefixes.iter().any(|p| item.position_nr.starts_with(p.as_str())) {
                println!("{} | {}", item.position_nr, item.bezeichnung);
            }
        }
        return Ok(());
    }

    // Handle --migel-stats mode (render PNG from existing DBs, no download)
    if args.migel_stats {
        let db_dir = app_data_dir().join("db");
        let (migel_db, full_db) = migel_stats::find_latest_dbs(&db_dir);
        let migel_db = migel_db
            .ok_or_else(|| format!("No swissdamed_migel_*.db found in {}", db_dir.display()))?;
        eprintln!("Reading from {}", migel_db.display());
        let png_dir = app_data_dir().join("png");
        let png_path = migel_stats::generate(&migel_db, full_db.as_deref(), &png_dir)?;
        if args.linkedin {
            if let Err(e) = linkedin::publish_image(&png_path, &migel_db) {
                eprintln!("LinkedIn publish failed: {}", e);
            }
        }
        if args.twitter {
            if let Err(e) = twitter::publish_image(&png_path, &migel_db) {
                eprintln!("Twitter publish failed: {}", e);
            }
        }
        return Ok(());
    }

    // Handle --company-ranking mode
    if args.company_ranking {
        return reports::run_company_ranking(&args);
    }

    // Handle --unique-srns mode
    if args.unique_srns {
        return reports::run_unique_srns(&args);
    }

    // Handle --ch-rep mode
    if args.ch_rep {
        return reports::run_ch_rep(&args);
    }

    // Handle --lookup-chrn mode
    if let Some(ref chrn) = args.lookup_chrn {
        return reports::run_lookup_chrn(chrn, &args);
    }

    // Handle --ch-rep-mandates mode
    if args.ch_rep_mandates {
        return reports::run_ch_rep_mandates(&args);
    }

    // Handle --ar-mandates mode
    if args.ar_mandates {
        return reports::run_ar_mandates(&args);
    }

    // Handle --actors and --mandates
    if args.actors || args.mandates {
        let (do_csv, do_sqlite) = if !args.csv && !args.sqlite {
            (true, true)
        } else {
            (args.csv, args.sqlite)
        };

        if args.actors {
            reports::download_and_export(
                "https://swissdamed.ch/public/act/actors",
                "actors",
                50,
                do_csv,
                do_sqlite,
                &args,
            )?;
        }

        if args.mandates {
            reports::download_and_export(
                "https://swissdamed.ch/public/act/mandates",
                "mandates",
                50,
                do_csv,
                do_sqlite,
                &args,
            )?;
        }

        return Ok(());
    }

    // Default: download UDI products
    let (do_csv, do_sqlite) = if !args.csv && !args.sqlite {
        (true, true)
    } else if args.deploy && !args.sqlite {
        (args.csv, true)
    } else {
        (args.csv, args.sqlite)
    };

    let values = download::udi_list(&args)?;

    if values.is_empty() {
        eprintln!("No data found.");
        return Ok(());
    }

    let (headers, trade_name_langs) = data::collect_headers(&values);
    let rows = data::build_rows(&values, &headers, &trade_name_langs);

    eprintln!(
        "Processed {} items, generated {} rows with {} columns.",
        values.len(),
        rows.len(),
        headers.len()
    );

    // Packaging hierarchy: one row per package level (packageUdiDis + children),
    // written as a second table / CSV next to the base-unit UDI-DIs.
    let pkg_headers: Vec<String> = data::PACKAGE_HEADERS
        .iter()
        .map(|h| h.to_string())
        .collect();
    let pkg_rows = data::build_package_rows(&values);
    eprintln!("Package levels: {} rows.", pkg_rows.len());

    if do_csv {
        let filename = export::output_csv("swissdamed")?;
        export::write_csv(&headers, &rows, &filename)?;
        eprintln!("CSV written: {}", filename);
        let pkg_filename = export::output_csv("swissdamed_packages")?;
        export::write_csv(&pkg_headers, &pkg_rows, &pkg_filename)?;
        eprintln!("CSV written: {}", pkg_filename);
        if args.gdrive {
            gdrive::gdrive_upload_csv(&args, &filename)?;
        }
        if let Some(ref to) = args.mailto {
            gdrive::send_email_with_attachment(&args, &filename, to)?;
        }
    }

    if do_sqlite {
        let filename = export::output_db("swissdamed")?;
        export::write_sqlite(&headers, &rows, &filename)?;
        export::append_sqlite_table(&pkg_headers, &pkg_rows, &filename, "swissdamed_packages")?;
        eprintln!("SQLite written: {}", filename);

        if args.deploy {
            let config = Config::load();
            let scp_target = resolve_setting(&args.scp, &config.scp, "scp")?;
            eprintln!("Deploying {} to {} ...", filename, scp_target);
            let status = Command::new("scp")
                .arg(&filename)
                .arg(&scp_target)
                .status()?;

            if status.success() {
                eprintln!("Deploy successful.");
            } else {
                eprintln!("Deploy failed with exit code: {}", status);
                return Err("scp failed".into());
            }
        }
    }

    Ok(())
}
