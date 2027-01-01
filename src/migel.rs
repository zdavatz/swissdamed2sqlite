use aho_corasick::{AhoCorasick, Input, StartKind};
use calamine::{open_workbook, Reader, Xlsx};
use std::collections::{HashMap, HashSet};
use std::error::Error;
use unicode_normalization::UnicodeNormalization;

pub struct MigelItem {
    pub position_nr: String,
    pub bezeichnung: String,
    pub limitation: String,
    /// DE first-line keywords (used for primary scoring)
    pub keywords_de: Vec<String>,
    /// FR first-line keywords (used for primary scoring)
    pub keywords_fr: Vec<String>,
    /// IT first-line keywords (used for primary scoring)
    pub keywords_it: Vec<String>,
    /// DE bonus keywords from additional lines (>= 8 chars, counted toward match count)
    pub secondary_de: Vec<String>,
    /// FR bonus keywords from additional lines
    pub secondary_fr: Vec<String>,
    /// IT bonus keywords from additional lines
    pub secondary_it: Vec<String>,
    /// DE category hierarchy keywords (from parent categories in XLSX)
    pub category_de: Vec<String>,
    /// Union of all keywords (used for candidate index)
    pub all_keywords: Vec<String>,
    /// Parsed physical dimensions of this position (for size-aware routing).
    pub dims: Dims,
}

/// Parsed physical-dimension signature of a MiGeL position or a product, used by
/// the size-aware routing refiner. Many MiGeL positions are siblings that differ
/// ONLY by a dimension (dressing size "AxB cm", plaster/bandage width "Breite N
/// cm", syringe volume "bis 10 ml" / "20-60 ml", honey weight "N g"). The
/// heuristic matcher is dimension-blind and — because such siblings share every
/// keyword — deterministically lands on the lowest position_nr (usually the
/// smallest size). `head` groups siblings; the typed key vectors let the refiner
/// move an already-chosen match to the correctly-sized sibling within its group.
#[derive(Default, Clone)]
pub struct Dims {
    /// Bezeichnung with all dimension tokens stripped (sub-group key). Clinical
    /// qualifiers (steril, sanfthaftend, kohäsiv, ...) are KEPT so genuinely
    /// distinct product variants never collapse into one routing group.
    pub head: String,
    /// Area sizes as sorted "AxB" (cm), e.g. "5x5", "10x20".
    pub area: Vec<String>,
    /// Width values in cm (canonical), e.g. "1.25", "2.5".
    pub width: Vec<String>,
    /// Point volumes in ml.
    pub volume: Vec<f64>,
    /// Weights in grams (canonical).
    pub weight: Vec<String>,
    /// Volume range [lo, hi] in ml (lo=0 for "bis N", hi=+inf for "ab N").
    pub vrange: Option<(f64, f64)>,
}

const STOP_WORDS: &[&str] = &[
    // German articles, prepositions, conjunctions
    "der",
    "die",
    "das",
    "den",
    "dem",
    "des",
    "ein",
    "eine",
    "eines",
    "einem",
    "einen",
    "einer",
    "fuer",
    "mit",
    "von",
    "und",
    "oder",
    "bei",
    "auf",
    "nach",
    "ueber",
    "unter",
    "aus",
    "bis",
    "pro",
    "als",
    "inkl",
    "exkl",
    "max",
    "min",
    "per",
    "zur",
    "zum",
    "ins",
    "vom",
    "ohne",
    "auch",
    "sich",
    "noch",
    "wenn",
    "muss",
    "darf",
    "resp",
    "bzw",
    // German generic terms (too common in both MiGeL and products)
    "kauf",
    "miete",
    "tag",
    "jahr",
    "monate",
    "stueck",
    "set",
    "alle",
    "nur",
    "wird",
    "ist",
    "kann",
    "sind",
    "werden",
    "wurde",
    "hat",
    "haben",
    "steril",
    "unsteril",
    "sterile",
    "non", // too common across all medical products
    "diverse",
    "divers",
    "diversi", // MiGeL catch-all qualifier
    "gross",
    "klein",
    "lang",
    "kurz", // size/length descriptors
    "position",
    "definierte",
    "einstellbare", // MiGeL qualifiers
    "laenge",
    "breite",
    "hoehe",
    "durchmesser", // dimensions
    "links",
    "rechts", // left/right
    // French
    "les",
    "des",
    "pour",
    "avec",
    "par",
    "une",
    "dans",
    "sur",
    "qui",
    "que",
    "achat",
    "location",
    "piece",
    "sans",
    "usage",
    "unique",
    "jetable",
    "securite",
    "securise",
    // Generic French company-name tokens: companyName is appended into the
    // product text as "brand", so these would otherwise act as MiGeL keywords
    // (e.g. "fabrication"+"medicaux" from a manufacturer name matching
    // 17.02 "Serienfertigung"/"Med."). All real matches go via other keywords.
    "fabrication",
    "medicaux",
    "paramedicaux",
    "produits",
    "conception",
    "largeur",
    "longueur",
    "hauteur",
    "diametre", // dimensions — match across all products
    "gauche",
    "droite",
    "droit", // left/right — match across all products
    // Italian
    "acquisto",
    "noleggio",
    "pezzo",
    "senza",
    "monouso",
    "perdere",
    "sicurezza",
    "larghezza",
    "lunghezza",
    "altezza",
    "diametro", // dimensions
    "sinistra",
    "destra", // left/right
    // English
    "the",
    "for",
    "and",
    "with",
    "per",
    // Generic medical/product terms that match too broadly at word level
    "material",
    "produkt",
    "products",
    "product",
    "medical",
    "device",
    "system",
    "systeme",
    "systems",
    "geraet",
    "geraete",
    "appareil",
    // Cross-type medical terms (used for both screws/stockings/catheters/etc.)
    "compression",
    "compressione",
    "kompression",
    "verlaengerung",
    "extension",
    "estensione",
    "prolongation",
    "silikon",
    "silicone",
    // Generic surgical instrument terms (match across many unrelated instrument types)
    "ecarteur",
    "divaricatore",
    "retraktor",
    // Shape/form descriptors (match across unrelated product types)
    "tubolare",
    "tubulaire",
    "tubular",
    // Generic anatomical terms (match across surgical vs. orthopedic/support devices)
    "addominale",
    "abdominale",
    "abdominal",
    "cervicale",
    "cervical",
    "zervikal",
    // Generic functional terms (match across surgical/orthopedic devices)
    "sostegno",
    "soutien",
    "support",
    "stuetze",
    // Generic material/property terms (match across bandages, gauze, tape, etc.)
    "elastique",
    "elastico",
    "elastic", // FR/IT/EN "elastic" — too generic cross-language
    // NOTE: "elastisch" (DE) intentionally NOT stop-worded — needed for "Tape elastisch" matching
    "stumpf",
    "mousse", // "blunt" — matches across cannulas, retractors, screws
    // Generic body part / anatomy terms (too broad when used alone)
    "smussa",
    "smusso", // IT "blunt" — matches across cannulas, screws, retractors
    // Generic device type terms (too many subtypes to match reliably)
    "aiguille", // FR "needle" — matches all needle/cannula products
    "seringue", // FR "syringe" — matches all syringe types
    "siringa",  // IT "syringe" — matches all syringe types
];

/// Companies whose entire matched output is false positives (verified per company:
/// zero correct matches, pure non-MiGeL product lines). Shared by src/reports.rs
/// (CLI) and src/gui.rs (GUI) — single source of truth, exact-string matching on
/// `companyName`.
pub const EXCLUDED_COMPANIES: &[&str] = &[
    // 01.01.2027, each judged on its whole catalogue.
    "Omnia S.r.l",                      // dental-surgery drapes, hose sets, gowns
    "Harvard Dental International GmbH", // dental cements ("Ortho" -> 23.21.01)
    "IZI Medical Products",             // biopsy and localisation needles
    "TeDan Surgical Innovations, Inc.", // surgical retractors ("cervical" -> 22.12.01)
    "Helmut Schwarz GmbH",              // medicine and feeding cups
    "Eyelike GmbH",                     // lens care solutions only (the Soleko precedent)
    // 28.12.2026: reusable surgical instruments, bone plates and spinal cages ("cervical" -> 22.12.01).
    "Medicon Eg",
    // 28.12.2026: MR8 neurosurgery drill bits ("Transnasal Tool" -> 03.01.01).
    "Medtronic Powered Surgical Solutions",
    // 28.12.2026: lens-care solutions, enzymatic detergents and eye drops only, no lenses.
    "DISOP S.A.",
    "Varian Medical Systems Inc",
    "Varian Medical Systems Inc.",
    "Sunstar Europe SA",
    // Diacor = patient-transfer furniture; SOMNOmedics = sleep-lab PSG sensors;
    // Accuratus = reusable surgical instruments; ATMOS = suction/ENT hardware;
    // CONCEPTION ET FABRICATION = dental products; iNOsystems = nitric-oxide
    // delivery hardware.
    "Diacor Inc",
    // Etac Immedia A/S = patient-transfer/positioning aids (slide sheets, transfer
    // boards, turning mattresses, hoist slings, positioning wedges) — same class as
    // Diacor. Re-verified 13.07.2026 after the company grew from 3 to 339 corpus rows:
    // un-excluded, it draws 37 matches and *all 37 are FPs* — 35 to 03.07.09.20
    // "Transfer-Set" (an *insulin-pump* set) via the bare "transfer" homonym, 2 to
    // 23.10.01 "Rumpf-Orthesen" via "Sling" (a hoist sling). Its 2 "Underpad absorbing"
    // rows match nothing even un-excluded, so the exclusion costs zero recall.
    "Etac Immedia A/S",
    // Ropox A/S = height-adjustable bathroom/care furniture + hoists (toilet support
    // arms, changing beds, bathtubs, shower beds, toilet lifters, walking trainers).
    // Not Pflichtleistung. Its 5 matches were all "Domino Sling" — the sling for its
    // "All-in-One Hoist" — mis-routed to 23.10.01 "Rumpf-Orthesen" (added 13.07.2026).
    // NB: no generic "sling" negative keyword — the genuine arm-sling -> 05.10
    // Armtraggurten recall rule depends on that token; fix by company scope instead.
    "Ropox A/S",
    // CDM Center of Excellence Ltd. = disposable PPE + dental consumables (bouffant
    // caps, face shields, isolation gowns, shoe covers, mouth mirrors, protective
    // sleeves, G30 irrigation needles). Nothing on MiGeL. Its matches were "shoes
    // cover" -> 26.01.04.01 "Spezialschuhe für Orthesen" and generic dental irrigation
    // syringes -> 03.07.10.01 "Spritze Luer/Luer-Lock" (added 13.07.2026).
    "CDM Center of Excellence Ltd.",
    "SOMNOmedics AG",
    "Accuratus AG",
    "ATMOS MedizinTechnik GmbH & Co. KG",
    "CONCEPTION ET FABRICATION DE PRODUITS MEDICAUX ET PARAMEDICAUX",
    "iNOsystems SA",
    "Episurf Operations AB",
    // Synthes GmbH = surgical implants/instruments only (same class as Aesculap /
    // Silony / Accuratus). Its "Vertebral Body Retainer Distractor / Cervical Cages"
    // — an implantable spinal cage — was mis-routing to 22.12.01 "Cervikalstütze" on
    // the "cervical" homonym; a neck collar it is not (added 13.07.2026).
    "Synthes GmbH",
    "Aesculap AG",
    "Maquet Cardiopulmonary GmbH",
    "Philips Medizin Systeme Böblingen GmbH",
    "Invivo Corporation",
    "Invivo, a division of Philips Medical Systems",
    "Philips Healthcare (Suzhou) Co., Ltd.",
    "Philips Medical Systems DMC GmbH",
    "BEE Medic GmbH",
    "Medacta International SA",
    "Baitella AG",
    "Philips Medical Systems Nederland B.V.",
    // --- Jul 2026 audit additions (each verified 100% FP output, zero cross-
    // company collateral): ---
    "Dr. Jean Bausch GmbH & Co. KG", // dental articulating papers ('transfer' homonym); NOT Bausch & Lomb
    "Angelini Pharma Inc.", // ThermaCare heat wraps — proven code-hopper (23.03→23.10/23.04)
    "RFSU AB",              // contraceptive condoms ≠ 15.16 Urinal-Kondome
    "Braebon",              // sleep-lab sensors → 21.07.02 magnet
    "Lifemotion Medical Technology Co., Ltd.", // sleep-lab sensors → 21.07.02 magnet
    "Itamar Medical Ltd.",  // sleep-lab PAT sensors → 21.07.02 magnet
    "Maquet Critical Care AB", // ECMO/ICU sensors → 21.07.02 magnet
    "Becton Dickinson Infusion Therapy Systems Inc.", // IV cannulas; 'Infusion' in company name itself triggers
    "MANI, INC.",            // vitrectomy trocars — hop chain 03.07→99.30.06
    "Steeper Group Ltd",     // custom cosmetic prostheses = SVOT/OSM tariff, not keyword-assignable
    "Oertli-Instrumente AG", // phaco/vitrectomy consoles
    "Alpha-Bio Tec Ltd",     // dental abutments ('shoulder'/'transfer' homonyms)
    "Fesia Technology S.L.", // FES neurorehab garments — no MiGeL position
    "SAM Medical Products",  // emergency-trauma pelvic binders/splints
    "Dongguan Jiuhui Industrial Limited [EN]", // factory insoles — 26.01.01 requires individual fabrication
    "Cordis US Corp.",                         // vascular closure — hop 15.11→15.13 foreclosed
    "Hilotherm GmbH",                          // cold-therapy cuff holders
    "medK GmbH", // cath-lab inflation devices (hemostasis band ≠ 17.15 Kompressionsbandage)
    "Silony Medical GmbH", // spinal-surgery instruments ('VERTICALE Cervical' homonym)
    "BionIT Labs S.r.l.", // myoelectric prosthesis parts ('wrist' homonym)
    "Malsch GmbH", // mechanical hospital/care beds ('Mechanisch' → 14.03.15 In-/Exsufflator)
    "ZimVie US Corp LLC", // dental/spine implants ('Transfer Screws' → 03.07.09.20 Transfer-Set)
    "Gauthier Biomedical, Inc.", // surgical instruments ('Cervical'/'Lumbar' probes → ch.22 orthoses)
    "Ultradent Products, Inc.", // dental ('Valo' curing light → 23.21.01 Hand-Orthese)
    "Braemer Manufacturing LLC", // cardiac Holter monitors (ePatch ECG Recorder → 21.07.02 CGM-Sensoren magnet)
    "ANEUVO", // non-invasive nerve-stimulation system (ExaStim → 17.30.15 Pelotte Schaumstoff)
    // --- 15.07.2026 additions (each verified 100% FP output over the whole
    // matched set, zero cross-company collateral, whole catalogue non-MiGeL): ---
    // Harsoria Healthcare = whole-catalogue hospital/invasive vascular & airway
    // disposables (IV cannulas, endotracheal tubes, hemodialysis catheter kits,
    // arterial-venous fistula needles, blood-collection needles, IV giving sets) —
    // same class as Becton Dickinson Infusion Therapy. Entirely new to the corpus
    // (0 -> 585 rows). Its 343 matches were all FPs: 332 "IV Cannula" -> 03.05.03
    // "Pen zur Injektion von Insulin, OHNE Kanüle" (the "ohne Kanüle" text leaks
    // "kanüle" as a positive keyword; 03.05.03 has zero genuine matches corpus-
    // wide), 8 IV giving sets -> 99.30.06.02, 3 nebulizer masks -> 14.01.30.10.
    // NB: no generic "kanüle" negative keyword — company scope avoids code-hopping
    // future cannula makers, matching the BD/Ropox precedent.
    "Harsoria Healthcare Pvt. Ltd.",
    // ARTIQO GmbH = hip-replacement surgical instruments/implants only (Hip Rasps,
    // ELEC Ceramic Femoral Heads, Reusable Surgical Instruments, Trial Components,
    // Hip Stems, Instrument Trays) — same class as Synthes/Aesculap. The CLASS_III
    // implants gate out; the 26 matches were "Hip Rasps"/"Trial Components"
    // (CLASS_I instruments) -> 23.10.01 "Rumpf-Orthesen diverse".
    "ARTIQO GmbH",
    // MEDICOM SAS = PPE + dental disposables (nitrile/latex/vinyl gloves, TIIR face
    // masks, shoe covers, face drapes, cotton rolls, isolation/surgical gowns) —
    // same class as CDM Center of Excellence. Its 15 matches were "Shoe covers" ->
    // 26.01.04.01 "Spezialschuhe für Orthesen" (disposable overshoes, not orthoses).
    "MEDICOM SAS",
    // Haag-Streit AG = ophthalmic diagnostic/surgical hardware (slit lamps, surgical
    // microscopes, headrests, beam splitters, gonioscopy/laser contact lenses). Its
    // 10 matches were "Laser Contact Lens" -> 25.01.01 "Brillen/Kontaktlinsen": a
    // clinician's laser-therapy contact glass, not a corrective vision aid.
    "Haag-Streit AG",
    // Thorasys Thoracic Medical Systems = tremoflo airway-oscillometry lung-function
    // diagnostics + calibration loads only. Its 3 matches were "tremoflo" ->
    // 21.07.02 "Sensoren" (the CGM-glucose-sensor magnet); an oscillometry unit it is.
    "Thorasys Thoracic Medical Systems Inc",
    // PK Benelux BV = OTC consumer-health / food supplements (D-Mannose, Obesimed,
    // Carb & Fat blocker, Fungal-Nail / athlete's-foot / hemorrhoid gels, nasal
    // spray) — nothing on MiGeL. Its 1 match was "Hypertonic Nasal and Sinus spray"
    // -> 35.05.09 "Hydrogel, steril" (a saline spray, not a wound hydrogel).
    "PK Benelux BV",
    // --- 16.07.2026 addition ---
    // Black Tie Medical / Tulip Medical Products = autologous fat-grafting kit maker
    // for aesthetic/plastic surgery (adipose harvesting kits, Tulip injectors,
    // Carraway harvesters, micro/nanofat kits, "SOFT BREAST MICROFAT" kits) — a
    // cosmetic-surgery instrument line, nothing on MiGeL. All 18 of its matches were
    // the documented "transfer" homonym -> 03.07.09.20 "Transfer-Set" (an INSULIN-
    // PUMP set) via "Soft Transfer Nano Fat Kit" / "Sizing Transfers" / DNTC-01.
    // Same failure mode as Etac, Diacor, ZimVie "Transfer Screws", Dr. Jean Bausch.
    "Black Tie Medical Inc. DBA Tulip Medical Products",
    // --- 17.07.2026 addition (golden-pin audit) ---
    // Medovate Limited = the SAFIRA "Safer Injection For Regional Anaesthesia"
    // system only (Driver, Foot Pedal, Syringe Luer, Syringe NRFit) — a clinician
    // regional-anaesthesia device, not a self-injection MiGeL syringe. Its match was
    // "SAFIRA Syringe Luer" -> 03.07.10.01 "Spritze Luer/Luer-Lock bis 10 ml" on the
    // bare "syringe/luer" tokens. Whole catalogue (5 rows) is the SAFIRA system.
    "Medovate Limited",
    // --- 20.07.2026 additions (17'329-row publication event) ---
    // ChM sp. z o.o = 20 rows, entire catalogue "PŁYTKI SZYJNE" / "CERVICAL
    // PLATES" — implanted anterior cervical fusion plates (CLASS_IIB). Matched
    // 22.12.01 "Cervikalstütze" purely on the "cervical" token: an osteosynthesis
    // plate screwed to the spine is the opposite of an external neck support.
    "ChM sp. z o.o",
    // Pall International Sàrl = 60 rows, entire catalogue is filtration media
    // (Breathing/Gas, Syringe, IV, Lipipor, Cord Blood, Smoke, Vent filters).
    // "SPRITZENFILTER"/"syringe filter" rode the bare Spritze tokens onto
    // 03.07.10.04 "Spritzen lichtgeschützt" and the gas-line filter onto
    // 03.07.01.01 "Infusionsschlauch mit ... Filter". Lab/clinical filtration
    // consumables, no self-application position anywhere in MiGeL.
    "Pall International Sàrl",
    // S.L.P. Ltd. = 19 rows, entire catalogue "Pressure Sampling Cannulas and
    // Transducer Protector" — invasive haemodynamic monitoring. Its "AC/DC
    // Pressure Sensor" rows hit 21.07.02 "Sensoren", the known CGM magnet;
    // only continuous glucose sensors are genuine there.
    "S.L.P. Ltd.",
    // --- 22.07.2026 additions (daily-diff FP sweep) ---
    // Shanghai MicroPort MedBot = 89 rows, entire catalogue is the Toumai
    // endoscopic surgical-robot system (3D endoscopes, trocars, needle drivers,
    // bipolar/Cadiere forceps, clip appliers, cold-light sources, sterile
    // drapes). The "Needle Driver" instruments hit 03.07.09.12 "Sicherheits-
    // Port-Kanüle" on the bare "needle" token — a robotic needle driver is not a
    // diabetes port cannula. Hospital surgical robotics, no self-application pos.
    "Shanghai MicroPort MedBot (Group) Co., Ltd.",
    // Luciole Medical = 9 rows, entire catalogue is the Rheo* cerebral/tissue
    // perfusion & oxygenation neuromonitoring platform (RheoPatch/RheoConnect/
    // RheoControl/RheoLity/RheoSens). "RheoPatch" hit 21.07.02 "Sensoren", the
    // known CGM magnet; only continuous glucose sensors are genuine there.
    "Luciole Medical AG",
    // --- 25.07.2026 additions (daily-diff FP sweep) ---
    // JenaValve = 13 rows, entire catalogue is the Trilogy transcatheter aortic
    // heart-valve system (Trilogy Heart Valve + Trilogy Delivery Catheter, all
    // MDD/CLASS_III implants). "Trilogy" collides with the Respironics home-
    // ventilator FORCED_MATCH pin (14.12.02) — which runs before the CLASS_III
    // metadata gate — so these valves force-matched a home ventilator. The
    // genuine Respironics/Philips "Trilogy" ventilators (104 rows each) keep
    // their pin; only JenaValve is excluded. Implants, no self-application pos.
    "JenaValve Technology Inc.",
    // Major Prodotti Dentari = 2 rows, both "HIGH PRECISION ALGINATE" — DENTAL
    // impression alginate, not the calcium-alginate WOUND dressings of MiGeL
    // 35.05.06. Whole catalogue is dental. (Same class of FP as the earlier
    // dental-alginate removals; dental ∉ MiGeL.)
    "Major Prodotti Dentari S.p.A.",
    // American Orthodontics = 2'356 rows, an orthodontics (dental braces/bands/
    // wires) catalogue. "Ortho Wax Bite" hit 23.21.01 "Hand-Orthesen"; dental
    // appliances are never MiGeL. Excluding the whole catalogue fences the other
    // 2'355 dental rows against future orthese-code drift.
    "American Orthodontics Corporation",
    // DePuy Ireland (Synthes GmbH) = 6 rows, all ATTUNE/SIGMA/VELYS knee-implant
    // surgical instruments (DRILL, Rasp, Impactor, Arrays). "knee"/"instrument"
    // hit 23.04.01 "Knie-Orthesen". Orthopedic surgical instruments/implants,
    // never self-applied MiGeL orthoses.
    "DePuy Ireland UC",
    // --- 29.07.2026 additions (daily-diff FP sweep) ---
    // United Orthopedic = 235 rows, all "United Hip and Knee Non-sterile Reusable
    // Instruments" (U2/UTF/U-Motion Hip Stems, knee instruments). Landed on
    // 23.10.01 "Rumpf-Orthesen diverse" (233) + 22.15.01 (2) — the modal orthese
    // fallback via the "Orthopedic" company token. Hip/knee implants + surgical
    // instruments are never self-applied MiGeL orthoses. Whole catalogue is FP.
    "United Orthopedic Corporation",
    // Etac A/S (Molift) = 193 rows, all Molift patient-LIFT slings (EvoSling/
    // RgoSling HighBack/MediumBack/LowBack Net Padded, modelName "Sling") + one
    // "Transfer-Set". 192 hit 23.10.01 "Rumpf-Orthesen" on the sling/back text.
    // Ceiling/mobile-hoist transfer slings are the sling analogue of the already-
    // excluded Diacor transfer furniture — patient-handling aids, never MiGeL.
    "Etac A/S (Molift)",
    // Masimo = 19 rows, all RD SET / RD Rainbow SpO2/SpHb adhesive PULSE-OXIMETRY
    // sensors (CLASS_IIB). Hit 21.07.02 "Sensoren" — the CGM-sensor magnet. Only
    // continuous/flash GLUCOSE sensors are MiGeL 21.07.02; optical monitoring
    // sensors are not. Joins the sleep-lab sensor exclusions (SOMNOmedics/Braebon/
    // Itamar) as a same-class "Sensoren" magnet. Whole catalogue is monitoring.
    "Masimo Corporation",
    // Dymicron = 12 rows, all "Triadyme-C Cervical Total Disc Replacement" — an
    // artificial cervical DISC IMPLANT (spinal arthroplasty), not a cervical
    // collar. Hit 22.12.01 "Cervikalstütze" on "cervical". Whole catalogue is the
    // Triadyme-C implant; implants are never MiGeL supports.
    "Dymicron EU GmbH",
    // Crystalvue = 2 rows, both "Non-contact Tonometer with pachymeter" (TonoVue-P,
    // eye-pressure diagnostic instrument). Hit 35.05.08 "Wunddistanzgitter" via the
    // "(non-)contact" token — a wound contact layer has nothing to do with a
    // tonometer. Ophthalmic diagnostic instruments are never MiGeL wound care.
    "Crystalvue Medical Corporation",
    // --- 31.07.2026 additions (daily-diff FP sweep) ---
    // Reintex = 3 rows, all "Einweg Patienten-Bettenset" (disposable patient bed
    // set). Hit 03.06.02.01 "Infusionspumpe, einweg ≤ 100 ml" on the shared
    // "einweg" (disposable) token — a disposable bedding kit is not a single-use
    // infusion pump. Whole catalogue is the disposable bed set.
    "Reintex GmbH",
    // --- 05.08.2026 additions (daily-diff FP sweep) ---
    // Medtronic Navigation = 12 rows, all "Spine Stabilization invasive/Non-invasive"
    // (surgical spine-navigation / stabilization systems, incl. CLASS_IIA invasive).
    // Hit 22.07.01 "Hand-Orthese zur Stabilisierung" on the "Stabilization" →
    // "Stabilisierung" token — a spine surgical-navigation system is not a hand
    // orthosis. Whole catalogue is surgical navigation, never MiGeL.
    "Medtronic Navigation Inc.",
    // SCHNELL Trainingsgeräte = 8 rows, gym/rehab training machines ("Bänke" =
    // benches, "DIAGNOS 4back", "TARGET Line"). Hit shoulder/trunk orthosis +
    // Leib-Rumpf-Bandage + Cervikalstütze codes on stray body-region tokens.
    // Training equipment is not a patient-worn MiGeL aid. Whole catalogue.
    "SCHNELL Trainingsgeräte GmbH",
    // LimaCorporate = 4 rows, surgical instruments for shoulder/elbow implants
    // ("ProMade … Trial Screw", "Drilling Guide"). Hit 23.25/23.23 shoulder/elbow
    // orthoses on the "Shoulder"/"Elbow" token — trial screws and drilling guides
    // are surgical instruments, never orthoses. Implant maker, whole catalogue.
    "LimaCorporate S.p.A.",
    // Bellman & Symfon = 3 rows, deaf/hard-of-hearing alerting accessories
    // ("Magnetic Switch", "Contact Mat", "External Microphone"). Hit 21.07.02
    // "Sensoren" (the CGM-glucose-sensor magnet) on the generic sensor/switch
    // wording. Assistive-listening alerting devices are not MiGeL. Whole catalogue.
    "Bellman & Symfon Group AB",
    // --- 07.08.2026 additions (daily-diff FP sweep) ---
    // Promedics = 3371 rows, ALL bare anatomical-category placeholders as deviceName
    // ("HAND THERAPY", "LOWER LIMB & HIP", "ANKLE/FOOTWEAR", "SPINAL & CERVICAL",
    // "UPPER LIMB") with zero product/trade names. 662 matched as keyword accidents
    // on a category word: "SPINAL & CERVICAL"→22.12.01 Cervikalstütze (165) and
    // "LOWER LIMB & HIP"→23.10.01 Rumpf-Orthese (497, a mis-route — lower limb is
    // not the trunk). No specific MiGeL position is assignable from a category
    // label, and only 2 of 5 categories matched (inconsistent). Precision-preserving
    // exclusion; revisit if Promedics ever registers product-level data.
    "Promedics Orthopaedics Ltd.",
    // SCHMITZ medical = 10 rows, all operating tables ("DIAMOND - operating table",
    // "OPX mobilis RC", "Extension Device"). Hit Transfer-Set / Aufziehkanüle /
    // Ellenbogen-Orthese / Rumpf-Orthese / Infusions-Set on stray tokens. OR tables
    // are hospital furniture, never MiGeL. Whole catalogue is operating tables.
    "SCHMITZ medical GmbH",
    // Edwards Lifesciences = 1 row, "HEMOSPHERE ADVANCED MONITOR PLATFORM" (ICU
    // hemodynamic monitoring platform) hit 21.01.04 Pulsoxymeter. A critical-care
    // hemodynamic monitor is not a MiGeL home pulse oximeter; Edwards is cardiac /
    // ICU only, never MiGeL. Whole catalogue.
    "Edwards Lifesciences Sàrl",
    // --- 10.08.2026 additions (daily-diff FP sweep) ---
    // Case Medical, Inc. = 6 rows, ALL the "GPS" (Guidance Positioning System)
    // computer-assisted-surgery line: "GPS Knee - TKA Pro", "GPS Shoulder -
    // Navigation"/"- Planning", "GPS Ankle - Navigation"/"- Case Manager",
    // "GPS Sterile Batteries". 5 matched as body-part keyword accidents
    // (knee/shoulder/ankle → 23.04/23.25/23.02 Orthesen). These are CLASS_IIA
    // surgical navigation/planning tools, not orthoses — same pattern as the
    // already-excluded Medtronic Navigation Inc. Whole catalogue is the GPS
    // surgical system; none are MiGeL. Precision-preserving exclusion.
    "Case Medical, Inc.",
    // --- 12.08.2026 additions (daily-diff FP sweep) ---
    // Blue Ortho SAS = 8 rows, ALL the "GPS" computer-assisted-surgery line
    // (GPS Ankle / Knee - TKA Pro / Shoulder / Sterile batteries / Station v2+v3
    // User Kit) — matched as body-part keyword accidents onto 23.02/23.04/23.25
    // Orthesen (batteries & station kits even landed on 23.21 Hand-Orthese).
    // Same pattern as the already-excluded Case Medical / Medtronic Navigation:
    // surgical navigation, never MiGeL. Whole catalogue is the GPS system.
    "Blue Ortho SAS",
    // Shenzhen Denco Medical Co. = 4 matched of 50, ALL "Dental Root Canal
    // Instruments Spreaders" (tradeName "S.S Finger Spreaders") → 23.20.01
    // Finger-Orthese on the bare "finger" token. Endodontic root-canal
    // instruments (files/reamers/broaches/spreaders) — pure dental, never MiGeL.
    "Shenzhen Denco Medical Co.",
    // Zimmer Inc = 2 rows, "HP EXODUS BLADES" / "QUICK CONNECT HANDLE" (Exodus
    // Revision Hip System) → 23.10.01 Rumpf-Orthese. Orthopedic hip-arthroplasty
    // surgical instruments — categorically non-MiGeL like the excluded Aesculap.
    // (US implant entity; other Zimmer Biomet entities matched by exact string.)
    "Zimmer Inc",
    // Cerdak (Pty) Ltd = 6 rows, ALL "Cerdak Ceramic Wound Dressing" (Basic /
    // Cavity / Cath / Aerocloth / Trachy) → 35.07.01 "Wundverband mit med. Honig".
    // Ceramic granule dressing carries NO honey; matched on generic "wound
    // dressing" and drifted to the honey position by IDF. No MiGeL position for
    // ceramic dressings exists, so the honey code is an unfixable wrong-code FP.
    "Cerdak (Pty) Ltd",
    // --- 16.08.2026 additions (daily-diff FP sweep) ---
    // Conmed Corporation = surgical/electrosurgery/arthroscopy maker (418 new rows
    // published 14.08.2026). 8 matched, ALL FPs: 6 "Orthopedic, Non-active,
    // Stabilization, Arm/Knee/Ankle/Hand" (the ASSISTARM surgical LIMB-POSITIONER
    // for arthroscopy) → 22.07.01 "Hand-Orthese zur Stabilisierung" on the
    // "Stabilization"→"Stabilisierung" token (same failure as Medtronic Navigation);
    // 1 "Orthopaedic Surgery Trocar" + 1 "Powered Surgical Instruments" (the HIP
    // PRESERVATION SYSTEM) → 23.10.01 "Rumpf-Orthesen diverse" modal fallback (same
    // as United Orthopedic). Surgical tools/positioners, never self-applied MiGeL
    // orthoses. Whole matched catalogue is FP; excluding fences the 418-row batch.
    "Conmed Corporation",
    // --- 18.08.2026 additions (daily-diff FP sweep) ---
    // Tornier SAS = shoulder-arthroplasty implant maker (44 rows, 13 matched, ALL
    // FP). Whole catalogue is "AEQUALIS REVERSED II INSTRUMENTATION" + "PYROCARBON
    // HUMERAL HEAD INSTRUMENTATION" — reusable non-sterile surgical tools (cutting
    // guides, reaming/drilling/impact instruments, forceps, K-wires) → 23.25.01
    // "Schulter-Orthesen diverse" modal fallback on "humeral"/"shoulder". Surgical
    // instrumentation, never a self-applied MiGeL shoulder orthosis.
    "Tornier SAS",
    // Howmedica Osteonics Corp. = Stryker's hip/knee implant division (6 rows, all
    // matched, ALL FP). "TF-025 - Hip - Neck Trial / Proximal Stems" are hip-
    // arthroplasty implant trial components and stems → 23.10.01 "Rumpf-Orthesen
    // diverse" modal fallback (same failure as United Orthopedic). Implants, not
    // orthoses.
    "Howmedica Osteonics Corp.",
    // Scanatron AG = OR surgical-lighting maker (18 rows, 4 matched, ALL FP). The
    // catalogue is "Operationsleuchte SOL" surgical lights + "Sterilhandgriff" —
    // the sterilizable HANDLE for those OR lamps → 15.13.06 "Handgriff für Katheter"
    // (Limitation: only for tetraplegia) on the bare "Handgriff" token. An OR-lamp
    // handle is not a catheter handle for tetraplegic self-catheterization.
    "Scanatron AG",
    // Jolife AB = maker of the LUCAS mechanical CPR machine (Stryker; 1 row, matched,
    // FP). "LUCAS 3 Chest Compression System" → 17.15.03 "Arm-Kompressionsbandage
    // nach Mass" on the bare "compression" token. An automated chest-compression CPR
    // device is not a self-applied arm compression bandage.
    "Jolife AB",
    // Advanced Vascular Dynamics = vascular-hemostasis maker (1 row, matched, FP).
    // "Zephyr Vascular Compression Device" is a post-catheterization puncture-site
    // compression clamp → 17.15.03 "Arm-Kompressionsbandage" on "compression". A
    // procedural hemostasis device is not a MiGeL compression garment.
    "Advanced Vascular Dynamics",
    // --- 19.08.2026 additions (daily-diff FP sweep) ---
    // estetic ceram ag = dental-ceramics maker (1,782 rows published 19.08, all
    // "Dentalkeramik"; 8 matched, ALL FP). Shade names "DC 12.5 Cervical Transpa
    // Yellow/Orange/Khaki/Salmon" hit 22.12.01 "Cervikalstütze" on the token
    // "Cervical" — but here "Cervical" denotes the cervical THIRD OF A TOOTH (the
    // gumline region of a crown), not a neck collar. Dental restorative ceramic is
    // never a MiGeL orthosis. Joins the dental-maker exclusions (Thommen, Huanghua,
    // Sunstar, Alpha-Bio, Dr. Jean Bausch).
    "estetic ceram ag",
    // Microaire Surgical Instruments LLC = surgical-instrument maker (liposuction /
    // aspiration / carpal-tunnel; 123 rows published 19.08, 1 matched, FP).
    // "SYRINGE ADAPTER TOOMEY TO LUER" (large-bore irrigation/aspiration adapter) hit
    // 03.07.10.01 "Spritze Luer/Luer-Lock bis 10 ml" — the DIABETES insulin-syringe
    // position (ch. 03.07). A surgical Toomey-to-Luer adapter is not a diabetes
    // syringe. Whole-catalogue surgical maker → joins Aesculap / MANI / Oertli.
    "Microaire Surgical Instruments LLC",
    // --- 25.08.2026 daily-diff FP sweep (all four match ONLY false positives) ---
    // ALTER ECO SANTE + Rolko = PATIENT-transfer aids, not the diabetes/infusion
    // "Transfer-Set" (03.07.09.20). "TRANSFERT ACTIF ASSIS DEBOUT" is a sit-to-stand
    // lift; Rolko's "EasyTransfer" is a Rutschbrett (slide board) for wheelchair
    // transfers. Same FP class as the already-excluded Diacor transfer furniture.
    "ALTER \u{c9}CO SANT\u{c9} SAS",
    "Rolko Kohlgr\u{fc}ber GmbH",
    // BANO Healthcare = dental/silver applicator sticks (EMDN Q0302 = dental).
    // "SILVERIN(R) STICKS 50% 115mm elastisch" rode the bare word "elastisch" onto
    // 05.20.04 "Tape elastisch". 4/4 rows FP.
    "BANO Healthcare GmbH",
    // Maquet (Suzhou) = the Chinese Maquet entity; the German/Swedish Maquet
    // entities are already excluded (ICU/ECMO hardware). "Infusion Transfer System"
    // (M-SHIFT, EMDN Z129007 = OR/ICU equipment) hit 99.30.06.02 "Infusions-Set".
    "Maquet (Suzhou) Co., Ltd",
    // --- 26.08.2026 daily-diff FP sweep: the two "Set" codes 99.30.06.02
    // ("Infusions-Set, steril") and 03.07.09.20 ("Transfer-Set") held 57 rows
    // between them and *every one* was a false positive — both codes are the
    // diabetes/home-infusion positions of ch. 03.07, and what they had caught was
    // hospital and laboratory administration hardware riding the bare "set" /
    // "infusion" / "transfer" tokens. The five makers below are whole-catalogue
    // clinical suppliers with nothing on MiGeL (EMDN terms verified per company),
    // so company scope is the right fence — same precedent as Becton Dickinson
    // Infusion Therapy and Harsoria. ---
    // Greiner Bio One = 247 rows, vacuum-blood-collection catalogue (VACUETTE /
    // EVOPROTECT SAFETY needles, holders, tourniquets, sample tubes). Its 21
    // matches were all "SAFETY Blood Collection/Infusion Set" — venipuncture for
    // the lab, not a home infusion set.
    "Greiner Bio One",
    // Anaesthetic Medical Systems = 20 rows, entire catalogue "INFUSION TUBING
    // ADAPTERS AND CONNECTORS" = anaesthesia breathing/infusion circuits. All 20
    // matched, on the bare product codes "A2-Set"/"A3L-Set"/"A22BL-Set" — the
    // names carry no distinguishing token, so only company scope can fence them.
    "Anaesthetic Medical Systems Ltd.",
    // Bayer Medical Care = 97 rows, the MEDRAD radiology line (contrast-media
    // injector syringes, heating systems, low-pressure extension lines). Its 8
    // matches split across both codes: "MEDRAD Intego PET Infusion System" (a
    // radiopharmaceutical injector) -> 99.30.06.02, "MR Transfer Set" / "Dual
    // Check Valve Transfer Set" -> 03.07.09.20. Cath-lab/MRI hardware.
    "Bayer Medical Care Inc.",
    // PROMECON = 17 rows, mechanical-infusion-pump accessories + equipment covers.
    // Its 3 matches were "Carrier Bag for Single-use Infusion Pumps" — a bag.
    "PROMECON GmbH",
    // CODAN Medizinische Geräte = 189 rows, hospital IV administration hardware
    // (extension lines, stopcocks, ramps, 0.2 µm withdrawal filters, infusion
    // controllers). Its 2 matches were "STERITEX(R) TRANSFER SET" — a pharmacy
    // compounding transfer spike, not the insulin-pump Transfer-Set of 03.07.09.20.
    "CODAN Medizinische Geräte GmbH",
    // --- 02.09.2026 daily-diff FP sweep ---
    // PETER BREHM = 393 rows, entire catalogue knee/hip endoprosthesis surgical
    // instrumentation (EMDN L0911/L0910/P0913 "ORTHOPAEDIC PROSTHESES INSTRUMENTS,
    // REUSABLE" and the single-use implant blades). All 27 matches were FPs and each
    // rode a different homonym out of the instrument tray: the rotational-alignment
    // "Schuh" -> 26.01.04.01 "Spezialschuhe für Orthesen" (8), "Erweiterungsfräser /
    // T-Handgriff / Spacer Handgriff" -> 15.13.06 "Handgriff für Katheter" (9),
    // "Boxpräparation" -> 03.07.09.09 (7), "Universaler Ausschläger Knie" ->
    // 23.04.01, "Montagehilfe Kopplungszapfen" -> 23.10.01, "Parallelkompressor
    // modular" -> 17.15.03. Too many independent homonyms to fence one by one, and
    // the maker is disqualified as a whole -> company scope, same class as
    // Aesculap / Synthes / ARTIQO / Microaire.
    "PETER BREHM GmbH",
    // --- 03.09.2026 daily-diff FP sweep ---
    // Promepla = 291 rows, OEM maker of clinical single-use kits (EMDN infusion /
    // irrigation kits, phaco sets, smoke evacuation, autotransfusion, IVF
    // embryo-transfer catheters). Matched 108/108, all FP, and refilled BOTH
    // ch. 03.07 "Set" positions for the third time: "Embryo Transfer Set" ->
    // 03.07.09.20 (21), "Infusion Lines" -> 99.30.06.02 (87). Same class as
    // Greiner / CODAN / AMS (26.08.2026).
    "Promepla Group s.a.r.l",
    // 163 rows, entire catalogue orthopaedic-prosthesis instrumentation
    // ("Slide Hammer for Cervical Spine" -> 22.12.01). Same class as PETER BREHM.
    "CENTINEL SPINE, LLC",
    // 2 rows, acupuncture stimulators / point locators -> 09.02.01.02 (TENS
    // electrodes). Not TENS.
    "Neurostimulation Medtech Pvt. Ltd.",
    // --- 04.09.2026 daily-diff FP sweep ---
    // ArcRoyal = OEM custom procedure trays (EMDN V0599, Halyard/Vingmed brands),
    // "General Surgery / Abdominal Surgery CPT" -> 05.11.10 via "abdominal". 5/5 FP.
    "ArcRoyal Unlimited Company",
    // Promedical AG = Swiss maker of hospital procedure sets ("OTR Pack", "Gripperset",
    // "Chemo-Set"). 32 matches on 19 codes, every one a set named after its target
    // organ riding the orthosis / catheter / dressing homonym: "Knie Arthroskopie
    // Set" -> 23.04.01, "Blasenkatheter-Set" -> 15.13.01, "Thorax Drainage Kit" ->
    // 01.03.01, "Injektionsset Nuklearmedizin" -> 03.07.09.11 ... The PETER BREHM
    // shape (one homonym per chapter) -> company scope.
    "Promedical AG",
    // --- 08.09.2026 daily-diff FP sweep (78 new matches, 78 false) ---
    // Ormco = orthodontics (6,361 rows, EMDN Q0104 brackets/bands/wires). "ULCUS"
    // in its bracket codes is "upper left cuspid", not an ulcer -> 17.05.01
    // Ulcus-Kompressionsstrumpf (29); "COMPRESSION SPRING" NiTi archwire springs ->
    // 17.15.03 (6); "Ortho Solo" bonding primer -> 26.01.01 (3). 38/38 FP.
    "Ormco Corporation",
    // Biomet UK = Oxford Partial Knee instrument tray (EMDN L0911 positioners /
    // instruments): "Tibia Templates / Trials / Rasp" -> 23.04.01 Knieorthese (28),
    // "Ankle Clamp" -> 05.02.10 (2). The PETER BREHM shape. 30/30 FP.
    "Biomet UK",
    // Klaus Schuler = EEG/EMG neurodiagnostic electrodes (EMDN N0101, 106 rows):
    // "Nervenreizelektrode" -> 09.02.03.02 (7), "Finger- und Zehenelektrode" ->
    // 23.20.01 Fingerorthese (3). 10/10 FP.
    "Klaus Schuler GmbH, Medizintechnik",
    // --- 11.09.2026 --- BQ Plus = hospital IV infusion sets with flow regulator
    // (EMDN A03010103, 2 rows); "Air Stop Infusion Set" -> 99.30.06.02. Same
    // class as CODAN / Greiner. 1/1 FP.
    "BQ Plus Medical Co., Ltd.",
    // --- 14.09.2026 --- Bonebridge AG = bone-fixation plates (EMDN P0912, Class
    // IIb implants, 4 rows): "Tibia Plate" -> 23.02.01 Sprunggelenks-Orthese,
    // "Clavicle Plate" -> 22.09.05 Schlüsselbeinbandage. 3/3 FP.
    "Bonebridge AG",
    // --- 16.09.2026 --- Produtos Médicos Hospitalares = hospital IV infusion
    // sets / extensions (EMDN A03010103 / A03020199, 21 rows); "2-way infusion
    // set" -> 99.30.06.02. CODAN / Greiner / BQ Plus class. 12/12 FP.
    "Produtos Médicos Hospitalares",
    // --- 17.09.2026 --- Swann-Morton = scalpels / surgical blades (EMDN V0101 /
    // V0103, 358 rows); "Cervical Biopsy Blades" -> 22.12.01 Cervikalstütze. 1/1 FP.
    "Swann-Morton Limited",
    // PRISMAN = dental consumables, instrument detergents and lubricants (EMDN
    // Q0199 / D08 / V07 / V9007, 40 rows). "Adhäsiv Liquid/Spray Alginat" is an
    // impression-tray adhesive that rode "alginat" onto 35.05.06.01 and, fenced
    // there, hopped to 35.06.06.20 — a chapter-wide "adhäsiv" negative would hit
    // genuine adhesive wound dressings, so company scope. 4/4 FP.
    "PRISMAN GmbH",
    // --- 22.09.2026 ---
    // CRYOPAL = cryogenic (liquid-nitrogen) storage dewars, canisters and their
    // software (EMDN V0499 / V92 / Z1215, 237 rows); "GT11 + 6 plastic canisters"
    // -> 99.31.05.01 Einweg-Pinzette Kunststoff via "plastic". 9/9 FP.
    "CRYOPAL",
    // Tri-Tech / Rescue Essentials / Hartwell = emergency immobilisers, scoop
    // stretchers, extrication boards (EMDN V0804 / V0805, 41 rows); "Head
    // Immobilizer" -> 22.07.03 Hand-Orthese zur Immobilisierung. SAM class. 2/2 FP.
    "Tri-Tech Forensics Inc., dba Rescue Essentials dba Hartwell Medical",
    // COSWELL = Isomax nasal / ophthalmic saline monodoses (EMDN Q030103, 5 rows);
    // "Soluzione fisiologica" -> 99.11.01 Spüllösung steril (wound irrigation). 1/1 FP.
    "COSWELL SpA",
    // --- 23.09.2026 ---
    // Portable Therapeutix = "Squid Active Cold Compression Device" (40 rows, EMDN
    // Z120607 pneumatic compression / physiotherapy equipment): a cryotherapy
    // pump with body-part wraps rode "compression" + region onto 17.15.03 /
    // 05.02.10 / 05.07.12 / 05.08.15. 40/40 FP.
    "Portable Therapeutix",
    // Alps South = prosthetic gel liners, prosthesis socks, microprocessor knees
    // (2,764 rows, EMDN Y0624 lower-extremity prostheses); "Above Knee
    // Transfemoral Gel Liner" -> 23.04.01 Knie-Orthese. Leg prostheses are
    // IV/SUVA, not MiGeL (ch. 24 = Brust-/Haar-Exoprothesen). 19/19 FP.
    "Alps South, LLC",
    // Summit Medical = orthopaedic bone-cement mixing kits (EMDN P099002, 42
    // rows); "Knee Nozzle" -> 23.04.01. 2/2 FP.
    "Summit Medical Ltd.",
    // --- 25.09.2026 --- ORTHOKEY = orthopaedic surgery instruments and
    // navigation (EMDN L0999 / Z1201, 16 rows); "Clamp Star 8-18 mm (Hip)"
    // -> 23.10.01 Rumpf-Orthesen via the bare "hip". 3/3 FP.
    "ORTHOKEY ITALIA SRL [IT]",
    // --- 28.09.2026 --- Germo = disinfectants for medical devices (EMDN D01 /
    // D02 / D09, 40 rows); "Soluzione pura decontaminante" -> 99.11.01
    // Spüllösung steril via "soluzione". 1/1 FP. Schülke octenilin stays.
    "Germo SpA",
    // --- 01.10.2026 ---
    // HoverTech = air-assisted lateral patient transfer mattresses (HoverMatt,
    // EMDN V9099 / Z120112, 12 rows); modelName "Lateral Transfer Device" ->
    // 03.07.09.20 Transfer-Set, the bare "transfer" homonym a fifth time. 9/9 FP.
    "HoverTech International",
    // Edwards Lifesciences = invasive hemodynamic monitoring, embolectomy
    // catheters (EMDN Z120302 / C0190, 237 rows); "Acumen IQ Sensor with Fluid
    // Meter" -> 21.07.02 Sensoren (3), after the finger cuff of 16.09. All FP.
    "Edwards Lifesciences LLC",
    // --- 02.10.2026 ---
    // Hegewald = empty sterile mixing bags for pharmacy compounding of
    // parenteral nutrition (EMDN A0801, 28 rows = whole catalogue);
    // "Sterile Infusionsmischbeutel" -> 99.30.06.02 Infusions-Set. 28/28 FP.
    "Hegewald Medizinprodukte GmbH",
    // MedOne Surgical = ophthalmic irrigation/aspiration cannulas (EMDN Q0211,
    // 10 rows); "Infusion Cannula 20g" -> 99.30.06.02. 1/1 FP.
    "MedOne Surgical, Inc.",
    // MegaGen Implant = dental implants, impression parts, surgical kits
    // (EMDN Q0102 / P0102, 1,148 rows); "Shoulder Analog" (an implant-shoulder
    // lab analog) -> 23.25.01 Schulter-Orthesen. 2/2 FP.
    "MegaGen Implant Co., Ltd.",
    // eResearchTechnology = clinical-trial spirometers and ECG (EMDN Z1215 /
    // C0205, 42 rows); "iSpiro Ultrasonic Sensor" / "SpiroSphere Sensor" ->
    // 21.07.02 Sensoren, the sensor magnet again. 5/5 FP.
    "eResearchTechnology GmbH",
    // --- 03.10.2026 ---
    // Baxter Medical Systems (ex TRUMPF Medical) = operating tables and their
    // accessories (EMDN Z1201, 49 rows); "Orthopedic Extension / Transfer leg
    // section" -> 03.07.09.20 Transfer-Set, "Docking trolley MIS hip device"
    // -> 23.10.01 Rumpf-Orthesen. 2/2 FP.
    "Baxter Medical Systems GmbH + Co. KG",
    // --- 06.10.2026 ---
    // Innomed = reusable orthopaedic-surgery retractors / forceps (EMDN L09,
    // 20 rows); "Modified Hip Retractor with Waist Pad" -> 23.10.01
    // Rumpf-Orthesen via "hip". 1/1 FP.
    "Innomed Inc",
    // JC OrthoHeal = FlexiOH light-cured polymer cast (EMDN M030599) plus its
    // curing light sources, 20 rows; a clinician-applied cast replacement, not
    // a prefab orthosis -> 22.07.03 Hand-Orthese zur Immobilisierung. 18/18 FP.
    "JC OrthoHeal Private Limited",
    // Premium Plus (Dongguan) = dental single-use consumables (polishing cups,
    // impression trays, X-ray sensor sleeves/holders, EMDN Q01 / Z110790,
    // 61 rows) -> 21.07.02 Sensoren. 5/5 FP.
    "Premium Plus (Dongguan) Limited",
    // --- 07.10.2026 ---
    // Hamilton Medical = ICU ventilator breathing circuits, humidifiers and
    // accessories (EMDN R02/R06/R90, 111 rows); "Breathing Circuit Set with
    // Elbow Connectors" -> 23.23.01 Ellenbogen-Orthesen. 28/28 FP.
    "Hamilton Medical AG",
    // MEDKONSULT = urodynamics (EMDN U0580 / Z121605 uroflowmeters, 37 rows);
    // "Air-Charged Pressure Sensor" catheters -> 21.07.02 Sensoren. 20/20 FP.
    "MEDKONSULT medical technology s.r.o.",
    // Swemac Innovation = Motec wrist joint prostheses (EMDN P090399, Class
    // IIb implants, 2 rows) -> 23.21.01 Hand-Orthesen. 2/2 FP.
    "Swemac Innovation AB",
    // ULTRADENT = dental treatment units and chairs (EMDN Z121101 / V9099,
    // 42 rows); "Versorgungselement für Druckwasserflasche" -> 14.10.41
    // Druckgasflasche Sauerstoff. 1/1 FP.
    "ULTRADENT Dental-Medizinische Geräte GmbH & Co KG",
    // Wagner Klinikbedarf = clinical procedure kits (EMDN V0599, 30 rows);
    // "Set perfusion Cleanpack" -> 99.30.06.02 Infusions-Set (ArcRoyal /
    // Promedical class). 1/1 FP.
    "Wagner Klinikbedarf e. K. Inhaber Ingo Wagner",
    // --- 08.10.2026 ---
    // Fiagon = ENT surgical navigation (EMDN Z120114, 11 rows); "Navigation
    // Sensor FlexArm" -> 21.07.02 Sensoren. 1/1 FP.
    "Fiagon GmbH",
    // 09.10.2026: dental consumables, instrument washers and autoclaves;
    // "HIP Cleaning Solution" rode the bare "hip" to 23.10.01 Rumpf-Orthesen.
    "Dent4You AG",
    // 12.10.2026: dental cements/etchants ("Q-Etch Ortho" -> 23.21.01 Hand-Orthesen).
    "B.J.M. Laboratories",
    // 12.10.2026: wheelchair positioners, transfer sheets, lifting slings,
    // restraint belts (EMDN V08/Y1224) - 6 matches on 4 codes, all homonyms.
    "Capelli S.r.l.",
    // 13.10.2026: ambulance / rescue equipment (stretchers, vacuum and
    // malleable splints, extrication collars) - SAM / Tri-Tech class.
    "Spencer Italia s.r.l.",
    // 13.10.2026: T2 intramedullary nails and screws (Class IIb implants):
    // "Ankle Arthrodesis Nail" -> 23.02.01, "Compression Screw" -> 17.15.03.
    "Stryker GmbH",
    // 13.10.2026: dental interproximal-reduction strips ("Ortho Kit" -> 23.21.01).
    "Swissdentacare SA",
    // 13.10.2026: stents, ureteral and nephrostomy catheters (EMDN P07/U02);
    // "Nephrostomy Catheter Set" -> 29.01.01 Stoma.
    "optimed Medizinische Instrumente GmbH",
    // 14.10.2026: PICC lines and power-injectable port-access needles
    // ("PowerLoc Max Infusion Set" -> 99.30.06.02, the watch code again).
    "Bard Access Systems, Inc.",
    // 15.10.2026: urinary catheterisation kits ("Kit urologico" -> 15.13.07).
    "CAM HOSPITAL SRL",
    // 15.10.2026: RETeval electroretinography "Sensor Strip" electrodes (21.07.02 magnet).
    "LKC Technologies",
    // 15.10.2026: dental autoclaves / washer-disinfectors, maker of the
    // "HIP Cleaning Solution" Dent4You distributes (-> 23.10.01).
    "SciCan Ltd.",
    // 15.10.2026: surgical power-tool saw blades ("Foot & Ankle Cut Tools" -> 23.02.01).
    "Stryker Instruments",
    // 15.10.2026: hypodermic needles, Surflo winged infusion sets, guide wires,
    // coronary stents ("Surflo Winged Infusion Set" -> 99.30.06.02 watch code).
    "Terumo Europe N.V.",
    // 15.10.2026: blood bags ("Single Transfer Bag" -> 03.07.09.20 watch code).
    "Terumo Penpol Private Limited",
    // 16.10.2026: biopsy and vial-collection needles ("Easy Transfer" -> 03.07.09.20).
    "AEA srl",
    // 20.10.2026: hip / shoulder / nail implant instrumentation and X-ray
    // templates ("Analogue X-Ray Templates, Hip" -> 23.10.01, "Stem-Free
    // Shoulder Tray" -> 23.25.01), 265/265 FP.
    "Zimmer Switzerland Manufacturing GmbH",
    // 20.10.2026: operating-table components (abdominal / shoulder rests, knee
    // cradles) -> 05.11.10 / 23.25.01 / 23.04.01, 3/3 FP.
    "Schaerer Medical Schweiz AG",
    // 20.10.2026: infusion needle ("Universal Infusion Line" -> 99.30.06.02).
    "Teknomek Medikal Malz. San. Ve Tic. Ltd. Sti.",
    // 20.10.2026: rescue immobilisation splints ("Splint-Fix", EMDN V0804)
    // -> 99.01.01.03 Knauf zu Arm-Lagerungsschiene, 5/5 FP.
    "Novo Klinik-Service GmbH",
    // 21.10.2026: IVD histology reagents ("Trilogy Pretreatment Solution" fired
    // the Respironics `trilogy` ventilator pin -> 14.12.02; IVDR, 6/6 FP).
    "Cell Marque Corporation",
    // 21.10.2026: dental matrices ("Matrices – Transparent Cervical" ->
    // 23.11.01, 8/8 FP).
    "Kerr Italia Srl",
    // 21.10.2026: neonatal pulse-oximeter sensor wraps ("NeoPulse", EMDN
    // elastic fixing bandage) -> 21.01.04 Pulsoxymeter, 3/3 FP.
    "Neotech Products LLC",
    // 22.10.2026: dental intraoral X-ray sensors ("DEXIS IXS Intraoral Sensor"
    // -> the 21.07.02 Sensoren magnet).
    "Dental Imaging Technologies Corporation",
    // 22.10.2026: hip-arthroplasty instrument trays ("HIP Instruments Set" ->
    // 23.10.01 Rumpf-Orthesen via the bare "hip").
    "Permedica S.p.A",
    // 23.10.2026: dental implants and instruments -> 03.07.09.20 (7) and
    // 15.13.06 (1), 8/8 FP.
    "Dr. Ihde Dental AG",
    // 23.10.2026: urodynamic catheters and pump tubing ("Abdominal Pressure
    // Catheter" -> 05.11.10, "Pump Infusion Tubing" -> 99.30.06.02), 4/4 FP.
    "Laborie Medical Technologies, Corp.",
    "Biomet Orthopedics",
    "Idmed",
    "Heyer-Aerotech GmbH",
    "Karma Medical Products Co., LTD.",
    "Thoratec Corporation",
    "Mediberg S.r.l.",
    "Haleon CH SARL",
    "Exact Imaging, Inc.",
    "Intuitive Surgical",
    "OLYMPUS MEDICAL SYSTEMS CORP.",
    "Besmed Health Business Corp.",
    "MT ORTHO SRL",
    "LM-Instruments Oy",
    "Erbe Elektromedizin GmbH",
    "OCULUS Optikgeräte GmbH",
    "STILLE AG",
    "Terumo Corporation",
    "Erregi sas di Antonioli Roberto & C.",
    "Wright Medical Technology, Inc.",
    "Tornier, Inc.",
    "GEXFIX SA",
    "Delta Med SPA",
    "A.M.I. Agency for Medical Innovations GmbH",
    "STILLE AB",
    "Shenzhen Med-link Electronics Tech Co., Ltd.",
    "Cook Incorporated",
    "CIVCO Medical Instruments Co., dba CIVCO and CIVCO Medical Solutions",
    "GE Healthcare Finland Oy",
    "MAKO Surgical Corp.",
    "Talktech",
    "Preceyes B.V.",
    "In2Bones SAS",
    "In2Bones, USA",
    "Carl Zeiss Meditec AG",
    "VARILAG GmbH & Co. KG",
    "GBUK Group",
    "LivaNova Deutschland GmbH",
    "Liko Aktiebolag",
    "DIDACTIC S.A.S.",
    "CARDEA GmbH & Co. KG",
    "Tecres S.p.A.",
    "A2J GmbH",
    "Megadyne Medical Products, Inc.",
    "Materialise NV",
    "Spectros Medical Devices, Inc.",
    "Aspen Surgical Products Inc",
    "Young Microbrush LLC dba Microbrush International",
    "TECNOBODY S.P.A.",
    // 17.11.2026: dental impression alginates and silicones (Q0102) -> 35.05.06 Alginate / 23.21.01.
    "Zhermack S.p.A.",
    // 17.11.2026: Corega denture cleansing tablets and adhesive cream -> 99.50.20 Tablettenteiler.
    "Stafford-Miller (Ireland) Limited",
    "Zimmer CAS",
    "Biomet France",
    "Johnson & Johnson Surgical Vision, Inc.",
    "Multimedical s.r.l.",
    // 18.11.2026: reusable surgical instruments ("Strumenti chirurgici riutilizzabili"),
    // suction cannulas -> 03.07.09.09 Aufziehkanüle.
    "Medesy srl",
    "Arthrex, Inc", // TightRope Knee ligament-fixation implant (Class IIb, EMDN P09) on 23.04.01; 19.11.2026
    "Sentec AG", // transcutaneous pCO2 / SpO2 hospital monitoring sensors and cables -> 21.07.02 Sensoren magnet; 19.11.2026
    "BK Medical Aps", // ultrasound probes / needle guides, "Water Standoff Collar" -> 17.12.01.01; 19.11.2026
    // 20.11.2026: lift slings / standing-transfer vests; FES stimulation garments; ophthalmic I/A cannulas; cerebral
    // oximetry sensors; bone screws and plates; dental cleaner; reusable surgical instruments (ENT atomizers).
    "Invacare Portugal Unipessoal, Lda.",
    "Evomotion GmbH",
    "PSI/EYE-KO, Inc. Anodyne",
    "Covidien llc",
    "Intercus GmbH",
    "Mid-Continental Dental Supply Co. Ltd.",
    "ASANUS Medizintechnik GmbH",
    // Seismocardiography sensor / patch / app (EMDN Z1204) -> the 21.07.02 Sensoren magnet; 23.11.2026.
    "VentriJect Aps",
    // 24.11.2026, whole catalogues: spinal cages / disc prostheses / instrument boxes (-> 22.15.01, 22.12.01, 17.15.03);
    // hospital infusion / syringe pumps (-> 99.30.06.02); aesthetic liposuction cannulas (-> 03.07.09.12); radiotherapy
    // patient positioning (HeadSTEP shoulder -> 23.25.01); dental implant instruments (-> 15.01.03); dental impression
    // alginate (-> 35.06.06.20); patient lifts and transfer / bath slings (-> 03.07.09.20, the seventeenth "transfer"
    // homonym, and 31.20.04); rehab buggy / car-seat accessories (-> 23.25.01, 05.14.01, 15.01.03, 24.02.01.01, 14.10.22).
    "SpineArt SA",
    "Shenzhen Mindray Bio-Medical Electronics Co., Ltd.",
    "Solta Medical, Inc.",
    "IT-V Medizintechnik GmbH",
    "Altatec GmbH",
    "SpofaDental a.s.",
    "BEKA-Hospitec GmbH",
    "Thomas Hilfen für Körperbehinderte GmbH & Co. Medico KG",
    // Custom hip-implant instruments (rasp handle, stem impactor -> 23.10.01; compression clamp -> 17.15.03). 24.11.2026.
    "Symbios Orthopédie S.A.",
    // 25.11.2026, whole catalogues: gas-monitoring O2 sensors (-> the 21.07.02 Sensoren magnet); aesthetic devices
    // ("Sensor Blend" -> 21.07.02); spinal surgery instruments ("Compression Forceps" -> 17.15.03); laser-Doppler
    // perfusion kits ("Finger Pressure Kit" -> 23.20.01); surgical chairs ("Additive Back support" -> 05.14.01).
    "IT Dr. Gambert GmbH",
    "Top Engineering Sàrl",
    "SpineSave AG",
    "Perimed AB",
    "Akrus GmbH & Co. KG",
    // 26.11.2026, whole catalogues: US hospital IV administration / pharmacy transfer sets ("Fluid Transfer Set" ->
    // the 03.07.09.20 Transfer-Set code); dental intraoral-scanner software ("Ortho System" -> 23.21.01); aesthetic
    // exosome preparation kit (-> 03.07.09.09); a Class IIb clinical puncture kit (EMDN V0502 -> 99.30.04.01).
    "B. Braun Medical, Inc.",
    "3Shape A/S",
    "IMDA (Innovative Medtech Distribution & Academy) SA",
    "SMD Medical AG",
    // 27.11.2026: NGMedical = spinal cage trials and instrument trays (EMDN L09/L11/P09,
    // "Cervical Trial" / "Lumbar Instruments" -> 22.12.01 / 22.15.01, 548 rows);
    // ArjoHuntleigh AB = patient lifts and standing slings (EMDN V0805, "SLING - STANDING"
    // -> 23.10.01, 77); Soleko = contact-lens care solutions only (EMDN Q020302, -> 25.01.01, 51);
    // Adept Medical = interventional-radiology arm boards (EMDN Z1103, -> 22.07.03, 2).
    "NGMedical GmbH",
    "ArjoHuntleigh AB",
    "Soleko S.p.A.",
    "Adept Medical Limited",
    // 30.11.2026: Corin = hip / knee implants and their reusable instrument trays (EMDN P09 / L09,
    // 1,351 rows; "Unity knee" augments and trials -> 23.04.01, broaches / rasps -> 23.10.01,
    // tibial ankle clamps -> 05.02.10, 645 rows); Klarity = thermoplastic radiotherapy
    // immobilisation sheets and bolus (-> 23.21.01, 8); Monivent = neonatal resuscitation
    // ventilation sensor masks (-> 21.07.02 Sensoren magnet, 4); Produits Dentaires = dental
    // crowns / matrix bands (-> 15.01.03, 2); DM Orthotics = "Essentials" dynamic lycra
    // leggings / shorts (EMDN lower-extremity orthoses, no MiGeL serial position -> 23.21.01, 30).
    "Corin Ltd",
    "Klarity Medical & Equipment (GZ) Co, LTD.",
    "Monivent AB",
    "Produits Dentaires SA",
    "DM Orthotics Ltd",
    // 30.11.2026 (filed between the runs): Stryker Endoscopy = arthroscopy blades, burs and
    // cannulas; "Arthroscopic Cannula FlowPort / TransPort" -> 03.07.09.12 Sicherheits-Port-Kanüle (7).
    "Stryker Endoscopy",
    // 01.12.2026: Dreve Otoplastik = light-curing ear-mould materials, EMDN Y214580 hearing-aid
    // accessories ("Otoplastik" -> 24.01.01.01 Augenprothese, 20); Dr. Langer Medical = intraoperative
    // neuromonitoring ("AVALANCHE XT Mute Sensor" -> the 21.07.02 Sensoren magnet, 2); Richard Wolf =
    // endoscopy and surgical instruments ("Sensor bronchoscope" -> 21.07.02, 2); OraMetrix = SureSmile
    // orthodontic planning software (-> 23.21.01, 2); S & T AG = microsurgery instruments ("Silicone
    // rubber finger mats", "Instrument cases" -> 23.20.01, 3); Lück = patient positioning cushions,
    // EMDN V080302 ("Unterschenkel- / Unterarm-Manschette" -> 23.03.01 / 23.22.01, 2).
    "Dreve Otoplastik GmbH",
    "Dr. Langer Medical GmbH",
    "Richard Wolf GmbH",
    "OraMetrix",
    "S & T AG",
    "Lück GmbH & Co. KG",
    // 03.12.2026: Dräger = anaesthesia / ICU catalogue (Zeus / Primus pressure reducers -> 14.10.42,
    // rail flowmeters -> 21.01.10 Peak-Flow-Meter, AGS transfer hoses -> 03.07.09.20, IV holders,
    // VentStar circuits; ~200 rows over 3 registrants); Mindray Scientific = infusion / syringe
    // pumps (-> 99.30.06.02, the Mindray Bio-Medical sister); Biomet Trauma / Sports Medicine =
    // headless compression screws, ankle-fusion nails, elbow plates (-> 17.15.03 / 23.02.01 / 23.23.01);
    // Miethke = hydrocephalus shunt valves "proGAV / M.blue lumbar" (-> 22.15.01); Pulpdent = dental
    // "Cervical Restorative" resin (-> 22.12.01); SYNIMED = "Metallic Test Hip Spacer" (-> 23.10.01);
    // Scanlan = cardiac-surgery heart immobilizers, EMDN L0314 (-> 22.07.03); Yukon = Arisure
    // closed-system vial adapters for hazardous-drug compounding (-> 03.07.15.01).
    "Drägerwerk AG & Co. KGaA",
    "Draeger Medical Systems, Inc.",
    "Shanghai Dräger Medical Instrument Co., Ltd.",
    "Shenzhen Mindray Scientific Co., Ltd.",
    "Biomet Trauma",
    "Biomet Sports Medicine",
    "Biomet Sports Medicine ",
    "Christoph Miethke GmbH & Co. KG",
    "Pulpdent Corporation",
    "SYNIMED (Synergie Ingénierie Médicale) S.A.R.L",
    "Scanlan International Inc.",
    "Yukon Medical, LLC",
    // Maillefer = dental endodontic instruments ("FINGER SPREADER" root-canal spreaders -> 23.20.01).
    "MAILLEFER INSTRUMENTS HOLDING Sàrl",
    // 04.12.2026: Biedermann Motech = cervical spine implants (1,059 -> 22.12.01); CQ Medical =
    // radiotherapy positioning / AirDrive patient transfer (-> 03.07.09.20, the twentieth
    // *transfer* homonym); Kuraray Noritake, Dentsply Implants, Ivoclar Vivadent = dental
    // (porcelain "Cervical" stains, "Sulcus Former", "Stabilization Abutment", "Transfer Bow");
    // One Lambda = IVDR HLA sequencing kits ("…Sequencing System" + company "One Lambda" spells
    // the `system one` CPAP pin); Shenzhen Comen = infusion pumps (-> 99.30.06.02); Fehling,
    // USTOMED = surgical / dental instruments; Hill-Rom S.A.S. = hospital beds and OR cushions;
    // PROGETTI = defibrillator pads (-> 09.03.01); BTL = robotic rehab "Ankle module".
    "Biedermann Motech GmbH & Co. KG",
    "CQ Medical",
    "Kuraray Noritake  Dental Inc. Miyoshi",
    "Dentsply Implants Manufacturing GmbH",
    "Ivoclar Vivadent AG",
    "One Lambda, Inc.",
    "Shenzhen Comen Medical Instruments Co.,LTD.",
    "Fehling Instruments GmbH",
    "USTOMED INSTRUMENTE Ulrich Storz GmbH & Co. KG",
    "Hill-Rom S.A.S.",
    "PROGETTI S.r.l.",
    "BTL Industries Limited",
    // 04.12.2026 (verify run): Sagami Rubber = contraceptive condoms (-> 15.16.01 Urinal-Kondome,
    // the RFSU precedent); NRT-Nordisk Røntgen Teknik = X-ray table accessories ("Comfort
    // Transfer" mattress -> 03.07.09.20, "Shoulder Support" -> 23.25.01).
    "Sagami Rubber Industries Co., Ltd.",
    "NRT-Nordisk Røntgen Teknik A/S",
    // 08.12.2026: ORTHO MEDICOR (FastExtract screw-extraction instruments -> 23.21.01 / 10.01.01),
    // icotec (cervical / lumbar cages and plates -> 22.12.01 / 22.15.01), T&L Jiaxing (casting
    // tapes and splint material -> 23.20.01), TERUMO Hangzhou (blood administration sets ->
    // 99.30.06.02), medifa (operating tables), Changzhou Sifary (intraoral X-ray sensors ->
    // 21.07.02), FHI and VIMS (reusable surgical / arthroscopy instruments), Dentaurum
    // (orthodontic instruments and appliances).
    "ORTHO MEDICOR AG",
    "icotec ag",
    "T&L(JIAXING)CO.,LTD.",
    "TERUMO Medical Products(Hangzhou) Co.,Ltd.,",
    "medifa GmbH",
    "Changzhou Sifary Medical Technology Co., Ltd",
    "Fournitures Hospitalieres Industrie",
    "Vidéo Interventionnelle Médicale Scientifique SA (VIMS)",
    "Dentaurum GmbH & Co. KG",
    // 09.12.2026: whole-catalogue clinical makers. Medos = DePuy Synthes spine
    // (screws, trays, instruments; "Cervical" / "Lumbar" -> 22.12.01 / 22.15.01,
    // 1,234 rows); Zibo Qiaosend + PHOENIX = hospital IV sets on the
    // 99.30.06.02 watch code; Xodus = OR positioning pads / straps; G&H Wire =
    // orthodontics; Moeller = liposuction / vertebroplasty cannulas; LiDCO =
    // hemodynamic monitor cables (21.07.02 sensor magnet); MTW = GI endoscopy.
    "Medos International Sàrl",
    "Zibo Qiaosend Medical Articles Co., Ltd.",
    "PHOENIX S.r.l.",
    "Xodus Medical Inc",
    "G&H Wire Company, Inc.",
    "Möller Medical GmbH",
    "LiDCO Ltd",
    "MTW - Endoskopie W. Haag KG",
    // 10.12.2026: PET infusion system; ophthalmic surgery.
    "Bracco Diagnostic Inc.",
    "Geuder AG",
    "Moria S.A.",
    "Miltenyi Biotec B.V. & Co. KG",
    // 12.12.2026 (each 100 % FP, whole clinical catalogues): hip / knee / spine /
    // ankle implants and arthroscopy; ophthalmic surgery; dental; lithotripsy
    // ("Trilogy" pin); interventional urology; RF / neurostimulation; hospital IV
    // sets; organ perfusion; dialysis; blood-gas / BP monitoring; hospital chest
    // drainage; patient-lift slings.
    "AMPLITUDE",
    "Clariance SAS",
    "Dieter Marquardt Medizintechnik GmbH",
    "Parcus Medical LLC",
    "Hurricane Medical",
    "Iridex Corporation",
    "Dentsply LLC",
    "SMILE Dental-Handelsgesellschaft mbH",
    "A. Schweickhardt GMbH & Co.KG",
    "E.M.S. Electro Medical Systems S.A.",
    "Boston Scientific Coorpration",
    "BSC Neuromodulation Corp",
    "inomed Medizintechnik GmbH",
    "BD Switzerland Sàrl",
    // 14.12.2026: reusable surgical / dental instruments; contrast-media kits
    "Helmut Zepf Medizintechnik GmbH",
    "MEDICAL DEVICE SRL [IT]",
    // 15.12.2026: hospital gas pipeline regulators (Heyer-Aerotech class); OR-table
    // transfer boards and knee crutches; ophthalmic surgery; brachytherapy;
    // patient-transfer / bath aids; surgical robotics; spinal instruments;
    // endoscopy; dental needles and impression silicones; surgical instruments;
    // NMES device straps; defibrillator batteries; urethral bulking gel; shower
    // cast protectors; nasal spray pumps
    "Greggersen Gasetechnik GmbH",
    "MAQUET GmbH",
    "E. Janach srl",
    "Nucletron B.V.",
    "Petermann GmbH",
    "Blue Belt Technologies, Inc.",
    "Silony Medical International AG",
    "privelop-spine ag",
    "Xion GmbH",
    "Hager & Werken GmbH & Co. KG",
    "DMP Dental Industry S.A.",
    "Fame Devices Corporation (Private) Limited",
    "FirstKind Limited",
    "GS Elektromedizinische Geräte G. Stemple GmbH / Corpuls",
    "CONTURA International A/S",
    "Thesis Technology Products Ltd",
    "ASM Aerosol-Service AG",
    // 16.12.2026
    "Applimed SA",
    "AXIS Dental Sàrl",
    "Caesarea Medical Electronics Ltd.",
    "DePuy Spine",
    "EIT Emerging Implant Technologies GmbH",
    "Enztec Limited",
    "KLS Martin SE & Co. KG",
    "Merit Medical Singapore Pte. Ltd.",
    "SPINEVISION SAS",
    "Digiterm Ltd.",
    // 18.12.2026
    "Advanced Sterilization Products, Inc.",
    "Bodypoint, Inc.",
    "Cadwell Industries Ltd",
    "Changzhou Kanghui Medical Innovation Co. Ltd.",
    "D.O.R.C. Dutch Ophthalmic Research Center (International) BV",
    "Dreve Dentamid GmbH",
    "Dufner Instrumente GmbH",
    "Ensafe.one",
    "Euroausili Srl",
    "FUJIFILM Corporation",
    "FX Shoulder Solutions",
    "Flowstim Technology",
    "Fresenius Kabi AG",
    "Handi Move NF",
    "Intensiv Medical Products Impromediform GmbH",
    "Karl Heck GmbH",
    "MD SwissCycle Sàrl",
    "Medicoplast International GmbH",
    "Meiser Medical GmbH",
    "Merit Medical Systems Inc.",
    "NORMMED MEDİKAL SAN. VE TİC. A.Ş.",
    "Organ Recovery Systems Inc",
    "Ortoma AB",
    "RZ Medizintechnik GmbH",
    "Roth GmbH",
    "SATELEC",
    "Simplivia Health Care",
    "Smith & Nephew Orthopaedics AG",
    "Smith & Nephew, Inc.",
    "Telea Electronic Engineering S.r.l.",
    "Terumo Cardiovascular Systems Corporation",
    "This AG",
    "Trusetal Verbandstoffwerk GmbH",
    "Tyber Medical LLC",
    // Changzhou Intl. Trade = endoscopy irrigation tubing, CO2 tubes and polyp traps
    // (EMDN K01 / A0701); "VTL/IT-005" landed on the 2027 enteral extension 03.01.05.03.
    "Changzhou Intl. Trade & Enterprises Cooperative Co.,Ltd.",
    // 23.12.2026 (second run): cervical plates, ophthalmic surgery slings / oval bands,
    // spinal instruments, endoscopic injection needles, inhaled-NO gas sensors (21.07.02
    // magnet), mobilisation tables, thermoplastic splinting blanks — whole catalogues.
    "Cousin Biotech SAS",
    "France  Chirurgie Instrumentation SAS (FCI S.A.S)",
    "Jiangsu Kangjin Medical Instrument Co., Ltd.",
    "Lojer Oy",
    "Mallinckrodt Manufacturing LLC",
    "Medtronic Sofamor Danek USA, Inc.",
    "Orfit Industries NV",
    // 25.12.2026: orthodontics, vascular access, ophthalmic surgery, sterile-processing
    // supplies, pacemakers / Holter recorders, bedpan liners — whole catalogues.
    "AKTIVE SRL",
    "APT Medical Inc.",
    "Hygie Canada Inc",
    "Key Surgical LLC",
    "MicroPort CRM S.r.l.",
    "Ortho Organizers, Inc",
    // 24.12.2026: spinal implants and instruments (K2M), percutaneous drainage / nephrostomy,
    // patient lifts and slings (Guldmann), positioning cushions, surgical suction and angiography
    // kits, blood-draw chairs, ear irrigators, ophthalmic handpieces — whole catalogues.
    "Argon Medical Devices Inc",
    "Bärle Kissen Manufaktur GmbH",
    "K2M, Inc.",
    "M.A.S. Medical S.r.l.",
    "MEL Medical GmbH",
    "Schneider Medizintechnik",
    "V. Guldmann A/S",
    "VOG MEDICAL",
    "Volk Optical Inc.",
    // 23.12.2026
    "AirLife Finland Oy",
    "Anthogyr",
    "ArcRoyal Ltd.",
    "Asa Dental S.p.A",
    "Beijing Demax Medical Technology Co., Ltd",
    "Caregroup Sight Solution Private Limited",
    "DAVID HEALTH SOLUTIONS Ltd.",
    "DEMARTA VIRGINIO SRL",
    "DeguDent GmbH",
    "Direct Healthcare Group Sverige AB",
    "Dräger Schweiz AG",
    "DÜRR DENTAL SE",
    "EMED SP. Z O. O. SP. K.",
    "EUROSILICONE SAS",
    "G-V LLC DBA Anjon Medical Technologies",
    "G21 S.r.l.",
    "GC Orthodontics Europe GmbH",
    "GEM SRL",
    "Getsch + Hiller Medizintechnik GmbH [DE]",
    "HEBU medical GmbH",
    "Hologic Inc",
    "Human Med AG",
    "INTRAUMA SPA",
    "Kimal plc",
    "Lacey Manufacturing Company LLC",
    "Lenus Infusionstechnik GmbH & Co.KG",
    "Light Instruments Ltd.",
    "Limmer Laser GmbH",
    "Medica S.P.A. IT",
    "MicroPort Orthopedics Inc.",
    "NICHROMINOX",
    "Navailles",
    "Orthofix Srl",
    "Otto Bock Mobility Solutions GmbH",
    "OxyPrem AG",
    "Perouse Medical",
    "SIGNUS Medizintechnik GmbH",
    "Shanghai MicroPort EP MedTech Co., Ltd.",
    "Shenzhen Caremed Medical Technology Co., Ltd.",
    "Sidam S.R.L.",
    "Simpladent GmbH",
    "Spectrum Medical Limited",
    "Spengler SAS",
    "Stryker Spine",
    "Surgical Innovations Ltd.",
    "Swiss Medical Instruments AG",
    "Teleflex Medical",
    "W&H Dentalwerk Bürmoos GmbH",
    "iTD GmbH",
    "nopa instruments Medizintechnik GmbH",
    "Transmedics Inc",
    "Fresenius Medical Care AG",
    "Radiometer Medicals ApS",
    "SunTech Medical Inc",
    "Teleflex Medical Inc.",
    "aks Aktuelle Krankenpflege Systeme GmbH",
    "Metrex Research LLC",
    "Metrex Research LLC dba Orascoptic",
    "Stryker Leibinger GmbH & Co. KG",
    // PROACT Medical = laryngoscopes and blades (EMDN R9002 / Z120210,
    // 100 rows); "Pressure Infusion Bag" (a pressure cuff around an IV bag)
    // -> 99.30.06.02 Infusions-Set. 3/3 FP.
    "PROACT Medical Ltd.",
    // --- 29.12.2026, whole catalogues outside the MiGeL ---
    "Cardivais SA",                              // surgical drapes, gowns
    "Exact Medical Manufacturing, Inc.",         // surgical drapes, equipment covers
    "Iradimed Corporation",                      // MRI infusion pumps and monitors
    "Medartis AG",                               // osteosynthesis plates, screws, trays
    "Medtronic Xomed Inc",                       // ENT surgery
    "NAUSICAA MEDICAL",                          // patient lifts, slings, transfer sheets
    "NCS Lab S.r.l.",                            // shoulder surgery, professional stimulator
    "Paragon 28, Inc",                           // foot and ankle implants
    "ROHO Inc.",                                 // wheelchair cushions and back supports
    "Reha-Stim Medtec GmbH",                     // gait-training machines
    "SBM SAS",                                   // absorbable implants
    "Sensimed SA",                               // Triggerfish glaucoma monitoring
    "The Comfort Companies LLC",                 // wheelchair back supports
    "Xiamen Tianzuo Medical Co.,Ltd.",           // resuscitators, airways, extrication collars
    "Z-Systems AG",                              // dental implants
    "miraDry Inc",                               // aesthetic microwave treatment
    // --- 30.12.2026, whole catalogues outside the MiGeL ---
    "7D Surgical ULC",                           // spinal navigation instruments
    "Blink Medical Ltd",                         // ophthalmic surgery instruments
    "Cidelec",                                   // sleep-lab polygraphy
    "Foremount Enterprise Co., Ltd.",            // breathing circuits, anaesthesia masks
    "HD Rehab AB",                               // wheelchair accessories
    // --- 31.12.2026, whole catalogues outside the MiGeL ---
    "APTACA",                                    // laboratory tubes, containers, sampling swabs
    "Bio Composants Médicaux [FR]",              // dental posts and lab material
    "Given Imaging Inc.",                        // capsule endoscopy, reflux and manometry
    "Kico Knee Innovation Company Pty Ltd",      // surgical navigation, shoulder guides
    "OPTIKON 2000 S.p.A",                        // ophthalmic surgery
    "Wujiang Kangxin Surgical Dressings Co., Ltd.", // dialysis and catheter exchange packs
    "X-CEN-TEK GmbH & Co.KG",                    // rescue splints, stretchers, transfer sheets
];

/// Hard gates on structured UDI metadata: in-vitro diagnostics and Class III
/// (implants / interventional) devices are as a class never self-applied MiGeL
/// aids. Applied inside `find_best_migel_match` AFTER the curated forced
/// matches, so a verified pin (e.g. Omnipod 5 patch pumps, which are CLASS_III
/// closed-loop systems) overrides the coarse gate, while the whole IVD/Class-III
/// corpus stays immune to heuristic keyword drift.
pub fn is_metadata_excluded(device_type: &str, risk_class: &str) -> bool {
    device_type == "IVDR" || device_type == "IVDD" || risk_class == "CLASS_III"
}

/// English-to-German medical term dictionary for matching products with English-only
/// descriptions against German MiGeL keywords. When an English term is found in the
/// product text, its German equivalents are appended to improve matching.
const EN_DE_MEDICAL_TERMS: &[(&str, &[&str])] = &[
    // Body parts / anatomical regions
    (
        "cervical",
        &["cervikalstuetze", "halskrause", "halswirbelsaeule"],
    ),
    (
        "lumbar",
        &[
            "lumbal",
            "lendenwirbelsaeule",
            "lumbalstuetze",
            "orthese",
            "stabilisierung",
        ],
    ),
    ("lumbo", &["lumbal", "lendenwirbelsaeule", "lumbalstuetze"]),
    ("sacral", &["lendenwirbelsaeule", "lumbalstuetze"]),
    ("abdominal", &["leib", "leibbandage", "rumpf", "bandage"]),
    ("thoracic", &["thorakal", "brustwirbelsaeule"]),
    ("spinal", &["wirbelsaeule", "spinal"]),
    ("knee", &["knie", "knieorthese", "kniebandage"]),
    ("ankle", &["sprunggelenk", "sprunggelenksorthese"]),
    ("wrist", &["handgelenk", "handgelenkorthese"]),
    ("shoulder", &["schulter", "schulterorthese"]),
    (
        "clavicle",
        &["schluesselbein", "schluesselbeinbandage", "rucksackverband"],
    ),
    ("sling", &["schulterorthese"]),
    ("elbow", &["ellenbogen", "ellenbogenorthese"]),
    ("finger", &["finger", "fingerorthese"]),
    ("hip", &["huefte", "hueftorthese"]),
    // Orthopedic devices
    ("orthosis", &["orthese", "orthesen"]),
    ("orthoses", &["orthese", "orthesen"]),
    ("orthotic", &["orthese", "orthopaedische"]),
    ("orthotics", &["orthese", "orthopaedische"]),
    ("ortho", &["orthopaedische", "orthese"]),
    ("brace", &["orthese", "stuetze", "bandage"]),
    ("splint", &["schiene"]),
    ("support", &["bandage", "stuetze"]),
    ("prosthesis", &["prothese"]),
    ("prosthetic", &["prothese"]),
    ("insole", &["schuheinlage", "einlage"]),
    ("shoe", &["schuh", "spezialschuhe"]),
    ("shoes", &["schuhe", "spezialschuhe"]),
    ("footwear", &["schuhe", "spezialschuhe"]),
    ("rehab", &["rehabilitation"]),
    // Catheters / cannulas
    ("catheter", &["katheter"]),
    ("cannula", &["kanuele"]),
    ("needle", &["nadel", "kanuele"]),
    ("syringe", &["spritze"]),
    // Wound care
    ("bandage", &["bandage", "binde", "verband"]),
    ("dressing", &["verband", "wundverband"]),
    ("compress", &["kompresse"]),
    ("gauze", &["gaze", "gazekompresse"]),
    ("plaster", &["pflaster"]),
    ("tape", &["tape"]),
    ("absorbent", &["superabsorber"]),
    ("superabsorbent", &["superabsorber"]),
    ("gelling", &["gelierend", "faserverband"]),
    ("hydrofiber", &["faserverband", "gelierend"]),
    // Respiratory
    ("ventilator", &["beatmungsgeraet"]),
    ("nebulizer", &["vernebler"]),
    ("inhaler", &["inhalator"]),
    ("oxygen", &["sauerstoff"]),
    ("mask", &["maske"]),
    // Compression / stockings
    ("stocking", &["strumpf", "kompressionsstrumpf"]),
    ("compression", &["kompression", "kompressionsbandage"]),
    // Infusion / injection
    ("infusion", &["infusion", "infusionsset"]),
    ("injection", &["injektion"]),
    ("pump", &["pumpe"]),
    // Ankle/foot
    (
        "ankle-foot",
        &["sprunggelenk", "fussorthese", "unterschenkel"],
    ),
    ("scoliosis", &["skoliose", "rumpf", "orthesen"]),
    ("scoli", &["skoliose", "rumpf", "orthesen"]),
    ("tlso", &["rumpf", "orthesen", "thorakolumbal"]),
    ("sacroiliac", &["iliosakral"]),
    // Glucose monitoring
    ("glucose", &["glukose", "blutzucker"]),
    ("monitoring", &["ueberwachung", "monitoring"]),
    ("continuous", &["kontinuierlich"]),
    ("sensor", &["sensor", "sensoren"]),
    // Nebulizer / aerosol
    ("nebulizer", &["vernebler", "inhalationsgeraet", "aerosol"]),
    ("nebuliser", &["vernebler", "inhalationsgeraet", "aerosol"]),
    ("aerosol", &["aerosol", "vernebler"]),
    ("mesh", &["netz"]),
    // Pulse oximeter / spirometer / peak flow → MiGeL 21.01
    (
        "oximeter",
        &["pulsoxymeter", "sauerstoffsaettigung", "pulsmonitor"],
    ),
    ("oximetry", &["pulsoxymeter", "sauerstoffsaettigung"]),
    ("spirometer", &["spirometriegeraet", "spirometrie"]),
    ("spirometry", &["spirometriegeraet", "spirometrie"]),
    // Condoms
    ("condom", &["kondom", "praservativ"]),
    // Stimulation / TENS
    ("stimulator", &["stimulator", "stimulationsgeraet"]),
    ("stimulation", &["stimulation"]),
    ("electrode", &["elektrode"]),
    ("electrodes", &["elektrode", "elektroden"]),
    (
        "neurostimulation",
        &["elektrode", "stimulation", "neuromuskular", "modulation"],
    ),
    ("transcutaneous", &["transkutan", "perkutan"]),
    (
        "tens",
        &["elektrode", "stimulation", "neuromuskular", "modulation"],
    ),
    ("transcranial", &["transkraniell"]),
    // Cotton / wound care basics
    ("cotton", &["watte", "baumwolle"]),
    // Auto-injector
    ("injector", &["injektor", "injektionshilfe"]),
    ("auto-injector", &["injektionshilfe", "pen"]),
    // Elbow
    ("cuff", &["manschette", "bandage"]),
    // General
    ("glove", &["handschuh"]),
    ("wheelchair", &["rollstuhl"]),
    ("walker", &["gehwagen", "rollator"]),
    ("crutch", &["kruecke", "gehstuetze"]),
    ("crutches", &["kruecken", "gehstuetzen"]),
    ("stabilisation", &["stabilisierung", "stabilisation"]),
    ("stabilization", &["stabilisierung", "stabilisation"]),
    ("immobilisation", &["immobilisierung", "immobilisation"]),
    ("immobilization", &["immobilisierung", "immobilisation"]),
    ("immobiliser", &["immobilisierung", "orthese"]),
    ("immobilizer", &["immobilisierung", "orthese"]),
    ("mobilisation", &["mobilisierung", "mobilisation"]),
    ("mobilization", &["mobilisierung", "mobilisation"]),
    // "Heavy Inco" garments (ESSITY TENA) → 15.01 aufsaugende Inkontinenzhilfen.
    // Exact-word gate: never fires on "Incorporated"/"incontinence". Pushing
    // "schwere" biases IDF toward 15.01.02 (schwere Inkontinenz) matching "Heavy".
    (
        "inco",
        &["inkontinenz", "aufsaugende", "hilfsmittel", "schwere"],
    ),
    // Respironics InnoSpire nebulizers / LiteTouch aerosol masks (brand-exclusive
    // tokens; the devices carry no "nebulizer"/"aerosol" text of their own).
    ("innospire", &["vernebler", "aerosol"]),
    ("litetouch", &["maske", "aerosol"]),
    // Petrolatum(-impregnated) gauze → 35.01.02 Imprägnierte Wundkompresse.
    // Do NOT trigger on "paraffin" (histology-lab FPs: Sakura, VWR).
    (
        "petrolatum",
        &["impraegnierte", "wundkompresse", "nichtklebend"],
    ),
];

/// Enrich text with German translations of English medical terms.
/// Appends German equivalents when English terms are found, improving
/// matching against German MiGeL keywords.
pub fn enrich_with_german(text: &str) -> String {
    let lower = text.to_lowercase();
    let words: Vec<&str> = lower.split_whitespace().collect();
    let clean_words: Vec<String> = words
        .iter()
        .map(|w| w.trim_matches(|c: char| !c.is_alphanumeric()).to_string())
        .collect();
    let mut additions: Vec<&str> = Vec::new();

    for &(en_term, de_terms) in EN_DE_MEDICAL_TERMS {
        if clean_words.iter().any(|w| w == en_term) {
            for de in de_terms {
                additions.push(de);
            }
        }
    }

    // Context-aware mappings: certain word combinations map to specific terms
    let has = |term: &str| clean_words.iter().any(|w| w == term);
    let any_contains = |substr: &str| clean_words.iter().any(|w| w.contains(substr));
    // "ortho" + "rehab" together → orthopedic rehabilitation shoes
    if has("ortho") && has("rehab") {
        additions.push("spezialschuhe");
    }
    // Fecal incontinence insert/plug → MiGeL 15.40 Analtampon
    if has("fecal") && (has("incontinence") || has("insert") || has("plug")) {
        additions.push("analtampon");
    }
    // "Plastik*" compounds → MiGeL's term of art for the material is "Kunststoff".
    // TZMO's "Matoset Plastikpinzette, anatomisch, grün, 13cm, steril" is verbatim
    // 99.31.05.01 "Einweg Pinzette, Kunststoff, steril", but only the head noun
    // reaches the keyword set (suffix path: plastikpinzette → pinzette) and a lone
    // keyword can't clear the verbose-text threshold — so the decisive material
    // qualifier is lost and the plastic tweezers fall through, while the metal
    // sibling matches 99.31.05.02 purely because its text literally says "Metall".
    // Substring test (not `has`) because the material is fused into the compound.
    // Blast radius verified 17.07.2026: "plastik" occurs in exactly 2 corpus rows
    // (both this product) and "kunststoff" in exactly 3 MiGeL positions — the two
    // non-tweezer ones (24.01.01.01 Augenprothese, 99.30.04.01 Behandlungs-Set)
    // need keywords these rows lack or are too verbose to outscore .05.01.
    if any_contains("plastik") {
        additions.push("kunststoff");
    }
    // Arm compression sleeves → MiGeL 17.02.01.11.1 (Armkompressionsstrumpf KKL2, Serie)
    // Push the supporting descriptor keywords so the score crosses the threshold;
    // IDF ranking will pick the Armkompressionsstrumpf position over Waden/Schenkel
    // because "armkompressionsstrumpf" appears in only 3 MiGeL entries.
    if (has("arm") || any_contains("armsleeve")) && (has("sleeve") || has("sleeves")) {
        additions.push("armkompressionsstrumpf");
        additions.push("kompressionsklasse");
        additions.push("rundgestrickt");
        additions.push("serienfertigung");
    }
    // Ulcer (venous leg ulcer) compression system → MiGeL 17.05.01.00.1
    // (Unterschenkel-Kompressionsstrumpf-System für Ulcus cruris)
    if has("ulcer") || any_contains("ulcus") {
        additions.push("unterschenkel");
        additions.push("kompressionsstrumpf");
        additions.push("ulcus");
        additions.push("cruris");
        additions.push("system");
    }
    // Silicone foam wound dressing → MiGeL 35.05.03 (Hydropolymere)
    if (has("foam") || any_contains("schaumstoff"))
        && (has("dressing") || has("wound") || has("verband"))
    {
        additions.push("hydropolymere");
        additions.push("polyurethan");
        additions.push("schaumverband");
    }
    // Spine orthoses: thoracic/spinal/spine + orthotic context → MiGeL 22.13/22.15
    // (Brustwirbelsäulen-/Wirbelsäulen-Orthese). Only when an orthotic context word
    // is present to avoid matching X-ray AI / imaging products that say "thoracic".
    let spine_orthotic_ctx = has("orthese")
        || has("orthosis")
        || has("orthoses")
        || has("orthotic")
        || has("orthotics")
        || has("brace")
        || has("braceid")
        || has("immobiliser")
        || has("immobilizer")
        || has("tlso")
        || has("scoli")
        || has("scoliosis");
    if (has("thoracic") || has("thoraco")) && spine_orthotic_ctx {
        additions.push("brustwirbelsaeule");
        additions.push("thorax");
        additions.push("orthese");
    }
    if (has("spinal") || has("spine")) && spine_orthotic_ctx {
        additions.push("wirbelsaeule");
        additions.push("orthese");
    }
    // Shoulder abduction cushions/slings → MiGeL 22.09.03.00.1
    // (Schulterabduktionsorthese / Schulterabduktionskissen)
    let shoulder_abduction = any_contains("abduktionskissen")
        || any_contains("schulterkissen")
        || any_contains("armabduktion")
        || any_contains("ruthnersling")
        || ((has("shoulder") || has("schulter"))
            && (has("abduction") || has("abduktion") || has("pillow")));
    if shoulder_abduction {
        additions.push("schulterabduktionskissen");
        additions.push("schulterabduktionsorthese");
        additions.push("schultergeurtel");
        additions.push("orthese");
        additions.push("entlastung");
    }
    // Shoulder immobiliser → MiGeL 22.09.01.00.1 (Schultergürtel-Orthese zur Immobilisierung, Gilchrist)
    if (has("shoulder") || has("schulter")) && (has("immobiliser") || has("immobilizer")) {
        additions.push("schultergeurtel");
        additions.push("immobilisierung");
        additions.push("gilchrist");
    }
    // Knee orthosis context → MiGeL 22.04.xx (Kniegelenk-Orthese).
    // Only when there are orthotic context words present — avoids matching
    // pharma/OTC products like ThermaCare heat patches.
    let orthotic_context = has("orthese")
        || has("orthosis")
        || has("orthoses")
        || has("orthotic")
        || has("orthotics")
        || has("immobiliser")
        || has("immobilizer")
        || has("brace")
        || has("braceid")
        || any_contains("braceid");
    if has("knee") && orthotic_context {
        additions.push("kniegelenk");
    }
    if has("hip") && orthotic_context {
        additions.push("hueftgelenk");
    }
    // Compression garments named "... garment" → region-specific compression
    // codes (17.15 by mass / 05.11 trunk). Requires BOTH 'garment' and a region
    // word so generic apparel cannot trigger it.
    // Region detection uses "<region> garment" BIGRAMS with precedence
    // leg > arm/hand > face/head/neck > ear: Macom's deviceName "Leg, Arm and
    // Ear Garments" contributes bare 'arm'/'leg' words AND the 'ear garment'
    // bigram to EVERY row, so bare has() region words mis-route (all 116 LA001
    // rows took the arm branch) and ear must rank lowest. The tradeName carries
    // the row's true region as a bigram ("Leg Garment" / "Arm Garment" / ...).
    // Note: "Full Body Garment" rows never reach scoring — no full-body position
    // exists in MiGeL; they are killed by the ["full body","garment"] universal
    // exclusion.
    if has("garment") {
        if has("body") || has("trunk") || has("torso") || has("abdominal") {
            // Route torso garments to the serial Leib-/Rumpf-Bandage (05.11.10),
            // consistent with the already-matched abdominal garments. Push
            // "bandage" (a 05.11 keyword) NOT "kompressionsbandage", so serial
            // garments are not pulled into the custom-made (nach Mass) 17.15.04.
            additions.push("leib");
            additions.push("rumpf");
            additions.push("bandage");
        } else if lower.contains("leg garment") {
            additions.push("bein");
            additions.push("kompressionsbandage");
        } else if lower.contains("arm garment") || lower.contains("hand garment") {
            additions.push("armkompressionsstrumpf");
            additions.push("kompressionsbandage");
        } else if lower.contains("face garment")
            || lower.contains("head garment")
            || lower.contains("neck garment")
            || lower.contains("chin garment")
        {
            additions.push("kopf");
            additions.push("hals");
            additions.push("kompressionsbandage");
        } else if lower.contains("ear garment") {
            // Ear compression garments belong to the Kopf/Hals region family.
            additions.push("kopf");
            additions.push("hals");
            additions.push("kompressionsbandage");
        }
    }
    // German orthosis aliases (independent of the English gate):
    // Halskrawatte/Halskrause → Cervikalstütze (22.12); Gilchrist → shoulder
    // immobiliser belt (22.09). Note the correct normalized spelling
    // "schulterguertel" (Schultergürtel → ü becomes ue).
    if any_contains("halskrawatte") || any_contains("halskrause") {
        additions.push("cervikalstuetze");
    }
    if any_contains("gilchrist") {
        additions.push("schulterguertel");
        additions.push("immobilisierung");
        additions.push("gilchrist");
    }
    // Aerosol/nebuliser accessory stem: catch "aerosol*" (aerosoltherapy) and
    // any "nebuli*" form not in the fixed table. The VWR aerosol-fixative FP is
    // independently blocked by the ("14.01","fixative") negative keyword.
    if clean_words.iter().any(|w| w.starts_with("aerosol")) || any_contains("nebuli") {
        additions.push("vernebler");
        additions.push("aerosol");
    }
    // Ostomy / stoma → Material für Stoma- und Fistelversorgung (29.01).
    // "stomabandage" covers German Stomabandagen (Achim Ruthner); Gürtel are
    // explicitly listed in 29.01.01, and the 05.11 Limitation itself redirects
    // stoma carriers here. Do NOT use bare "stoma" (substring-hits "Stomach").
    if any_contains("ostomy")
        || has("colostomy")
        || has("urostomy")
        || has("ileostomy")
        || any_contains("stomabandage")
    {
        additions.push("stoma");
        additions.push("fistelversorgung");
    }
    // Urine / secretion drainage bags → Bein-/Bettbeutel (15.14 / 15.15) plus
    // their accessory positions. Requires a "bag" token to keep IVD urine
    // analyzers/reagents out. Rows with no region token default to Bettbeutel
    // (15.15.x) — verified: all such rows are urine-drainage products.
    // "leg bag" as a bigram is urology-exclusive, so accessory rows that never
    // say "urine" ("Leg Bag Sleeve", "Leg Bag Straps") still qualify.
    let urine_bag = (has("urine") || has("urinary")) && has("bag");
    let leg_bag = lower.contains("leg bag") || (urine_bag && has("leg"));
    if urine_bag || leg_bag {
        additions.push("sekret");
        if has("bed") {
            additions.push("bettbeutel");
        }
        if leg_bag {
            additions.push("beinbeutel");
            if has("sleeve") {
                additions.push("beinbeuteltasche"); // 15.14.99.01.1
            }
            if has("strap") || has("straps") {
                additions.push("haltebaender"); // 15.14.99.02.1 Haltebänder für Urinbeutel
                additions.push("urinbeutel");
            }
        }
        if has("hanger") || has("hangers") {
            additions.push("halterung"); // 15.15.99.01.1 Halterung/Befestigung für Bettbeutel
            additions.push("befestigung");
            additions.push("bettbeutel");
        }
        if !has("bed") && !leg_bag && !has("hanger") && !has("hangers") {
            additions.push("bettbeutel");
        }
    }
    // Insulin pen needles → 03.07.09.16.1 Penkanülen (safety variants may land
    // on 03.07.09.15.1 Sicherheits-Penkanülen — also correct).
    if has("pen") && (has("needle") || has("needles")) {
        additions.push("penkanuelen");
    }
    // Insulin disposable syringes → 03.07.10.10.1. Push only the insulin-specific
    // compound (split_words turns it into insulin + wegwerfspritzen); bare
    // "wegwerfspritzen" would risk drifting to the generic 03.07.10.15.1.
    if has("insulin") && (has("syringe") || has("syringes")) {
        additions.push("insulin-wegwerfspritzen");
    }
    // Retail absorbent incontinence products → 15.01. The !fecal guard is
    // mandatory: fecal-incontinence inserts belong to 15.40 Analtampon (see the
    // dedicated rule above) and must not be dragged into 15.01.
    // The German branches (any_contains: "Inkontinenzeinlagen" compounds,
    // HYGA; "Windelhosen"/"Vorlage"/"Fixierhosen", TZMO Seni — tokens verified
    // TZMO-exclusive corpus-wide) need the same pushes — a lone
    // compound-decomposed "inkontinenz" keyword stays under the
    // single-keyword score threshold. Fixierhosen are non-absorbent but the
    // 15.01 chapter text explicitly includes them ("aufsaugende Einweg- und
    // Mehrweg-Inkontinenzprodukte, inklusive Unterlagen und Fixierhosen").
    // The ch.03.07/22/23 "vorlage" negative keywords remain as fences against
    // the historical orthosis hops.
    // "seni" (brand token): TZMO's entire Seni line is incontinence — pull-up
    // pants ("Seni Active Plus XXL atmungsaktiv"), anatomical pads ("Seni Lady
    // Slim Micro, atmungsaktive, anatomische Einlage"), night pads ("Seni Lady
    // Super Night") and bed underpads ("Seni Soft Super Dry Bettschutzunterlage")
    // carry no shared category token, so key on the brand. Verified
    // TZMO-exclusive corpus-wide: 117 rows, zero collisions (no "senior"/
    // substring hits anywhere). All land 15.01.03 (chapter text covers pads,
    // Fixierhosen AND "Unterlagen"). Supersedes the earlier "seni active"
    // bigram. Maintainer call 03.07.2026 (includes Super Night + Bettschutz-
    // unterlage, previously left out by design).
    // Postpartum/maternity pads (Wöchnerinnenvorlagen / Wochenbett) are absorbent
    // "Vorlagen" too, so the broad "vorlage" substring drags them onto 15.01
    // "Inkontinenz" — but lochia after childbirth is a normal physiological
    // process, not incontinence, and MiGeL's 15.01 chapter is strictly
    // incontinence (mittlere/schwere/totale + Enuresis nocturna). Fence the
    // maternity line off (TZMO's Absorgyn brand; "wöchnerin" is postpartum-
    // exclusive corpus-wide — 1 row). Genuine Seni incontinence Vorlagen are
    // unaffected (they carry no postpartum marker).
    // "absorgyn": TZMO's Matopat Absorgyn line is gynaecological pads /
    // Wöchnerinnenvorlagen (postpartum). Most rows carry "wöchnerin", but the
    // plain "Rechteckvorlagen" variant does not — key on the brand so the whole
    // gynae line (6 rows, TZMO-exclusive) is fenced off 15.01 too.
    let postpartum = any_contains("wöchnerin")
        || any_contains("wochenbett")
        || any_contains("absorgyn");
    if (has("incontinence")
        || any_contains("inkontinenz")
        || any_contains("windelhose")
        || any_contains("vorlage")
        || any_contains("fixierhose")
        || lower.contains("seni"))
        && !has("fecal")
        && !postpartum
    {
        additions.push("inkontinenz");
        additions.push("aufsaugende");
        additions.push("hilfsmittel");
    }
    // HANS HEPP first-aid refill plasters (+ ZCC Pflaster-Strip) → 35.01.10
    // Schnellverbände mit zentralem Wundkissen. Compound tokens only — bare
    // "pflaster" would hit Wärmepflaster and plaster-case rows.
    if any_contains("pflastersortiment")
        || any_contains("pflaster-sortiment")
        || any_contains("pflasterstrip")
        || any_contains("pflaster-strip")
        || any_contains("kinderpflaster")
        || any_contains("schnellverband")
    {
        additions.push("schnellverbaende");
        additions.push("wundkissen");
        additions.push("vlies");
    }
    // HANS HEPP plain Wundkompressen → 35.01.01 Falt-/Vlieskompressen.
    // ("wundkompressen" verified single-company corpus-wide; the impregnated/
    // coated 35.01.02 family stays reachable for "beschichtet" products via
    // its own keywords.)
    if any_contains("wundkompressen") {
        additions.push("falt");
        additions.push("vlieskompressen");
    }
    // CGM stragglers whose text says "Continuous/Flash Glucose Monitoring" but
    // never "sensor" (SIBIONICS) or that are the reader unit (Abbott Libre).
    // The gate is tight (glucose AND monitoring AND continuous|flash) so the
    // pushed "sensoren" cannot re-open the 21.07.02 magnet for non-CGM devices.
    if has("glucose") && has("monitoring") && (has("continuous") || has("flash")) {
        if has("reader") {
            additions.push("lesegeraet"); // 21.07.01.00.1
        } else {
            additions.push("sensoren"); // 21.07.02.00.1
            additions.push("glukose");
        }
    }
    // Breast pumps → 01.01 Milchpumpen (electric vs manual split).
    if has("breast") && (has("pump") || has("pumps")) {
        if has("electric") || has("electrical") {
            additions.push("einzelmilchpumpe"); // 01.01.02.00.1
            additions.push("elektrisch");
        } else {
            additions.push("milchpumpe"); // 01.01.01.00.1
            additions.push("handbetrieben");
        }
    }
    // Blood-ketone test strips → 21.03.01.03.1 Reagenzträger für
    // Blutketonbestimmungen. Control solutions are fenced off by the
    // ("21.03","control solution") negative keyword.
    if has("ketone") && (has("blood") || has("strip") || has("strips")) {
        additions.push("blutketonbestimmungen");
        additions.push("reagenztraeger");
    }
    // Simple arm slings → 05.10 Armtraggurten (the exact MiGeL position).
    // Device texts carry singular "Armtraggurt" or EN "arm sling"; the MiGeL
    // keyword is the plural "Armtraggurten" which word-level matching never
    // fires on. Without this, the generic sling→schulterorthese enrichment
    // mis-codes them to 23.10 Rumpf-Orthesen. armtraggurten's high IDF
    // (3 MiGeL items) outranks the generic schulterorthese candidates.
    if any_contains("armtraggurt")
        || ((has("arm") || any_contains("forearm")) && (has("sling") || has("slings")))
    {
        additions.push("armtraggurten");
    }
    // Cast / post-OP / offloading shoes sit on 26.01.04 "Spezialschuhe für
    // Verbände", not "... für Orthesen" (.01). The 'shoe' EN_DE entry already
    // pushes "spezialschuhe"; adding "verbaende" makes the Verbände sub-position
    // outrank the Orthesen one. Trigger tokens are Span-Link/Thuasne-exclusive.
    if (has("shoe") || has("shoes"))
        && (has("cast")
            || has("post-op")
            || has("postop")
            || any_contains("offloading")
            || any_contains("podo-med"))
    {
        additions.push("verbaende");
    }

    if additions.is_empty() {
        text.to_string()
    } else {
        format!("{} {}", text, additions.join(" "))
    }
}

/// Product-level negative keywords: if a product's combined text contains any of
/// these terms, it should NOT match MiGeL items in certain code ranges.
/// Format: (MiGeL code prefix, exclusion keyword).
/// These prevent interventional/surgical devices from matching patient-facing MiGeL items.
const NEGATIVE_KEYWORDS: &[(&str, &str)] = &[
    // 01.01.2027 enteral block 03.01 (dry run 23.12.2026): hospital and surgical homonyms.
    ("03.01", "depth gauge"),
    ("03.01", "tiefenmessgeraet"),
    ("03.01", "misuratore"),
    ("03.01", "eeg"),
    ("03.01", "co2"),
    ("03.01", "charles cannula"),
    ("03.01", "endotracheal"),
    ("03.01", "aspiration tube"),
    ("03.01", "pari lc"),
    // Dwelling catheters (15.11) should NOT match interventional devices
    ("15.11", "stent"),
    ("15.11", "endotracheal"),
    ("15.11", "endotracheale"),
    ("15.11", "dilatation"),
    ("15.11", "dilator"),
    ("15.11", "angiograph"),
    ("15.11", "angioplast"),
    ("15.11", "vascular"),
    ("15.11", "vasculaire"),
    ("15.11", "vascolare"),
    ("15.11", "esophageal"),
    ("15.11", "pyloric"),
    ("15.11", "colonic"),
    ("15.11", "tubus"),
    // Venous/safety cannulas should NOT match cardiac/interventional/GI catheters
    ("03.07.09.05", "launcher"),
    ("03.07.09.05", "guiding"),
    ("03.07.09.05", "mapping"),
    ("03.07.09.05", "ablation"),
    ("03.07.09.05", "diagnostic"),
    ("03.07.09.05", "angiograph"),
    ("03.07.09.05", "thermocouple"),
    ("03.07.09.05", "ercp"),
    ("03.07.09.05", "ureteral"),
    ("03.07.09.05", "pta"),
    ("03.07.09.05", "dilatation"),
    ("03.07.09.13", "ureteral"),
    ("03.07.09.13", "ercp"),
    ("03.07.09.13", "pta"),
    ("03.07.09.13", "dilatation"),
    ("03.07.09.13", "whistle"),
    // Katheterventil (15.13.01) should NOT match interventional catheters
    ("15.13.01", "pta"),
    ("15.13.01", "dilatation"),
    ("15.13.01", "angiograph"),
    ("15.13.01", "balloon"),
    ("15.13.01", "stent"),
    // Drawing-up cannulas (03.07.09.09, 03.07.09.10) should NOT match suction devices
    ("03.07.09.09", "saugansatz"),
    ("03.07.09.09", "saugkanuele"),
    ("03.07.09.09", "yankauer"),
    ("03.07.09.09", "frazier"),
    ("03.07.09.09", "absaugkath"),
    ("03.07.09.09", "schraube"),
    ("03.07.09.10", "saugansatz"),
    ("03.07.09.10", "yankauer"),
    ("03.07.09.10", "frazier"),
    // Bladder catheters (15.10) should NOT match scalpels or needles
    ("15.10", "skalpell"),
    ("15.10", "scalpel"),
    ("15.10", "bistouri"),
    ("15.10", "bisturi"),
    ("15.10", "nadel"),
    ("15.10", "electrode"),
    ("15.10", "elektrode"),
    // Catheter handles (15.13.06) should NOT match catheters or surgical handles
    // Moretti bathroom grab bars: "Maniglia a ventosa" = suction grab handle,
    // "Handgriff" homonym of the catheter-handle position (11.09.2026).
    ("15.13.06", "maniglia"),
    ("15.13.06", "pinze da presa"),
    ("15.13.06", "frauenkatheter"),
    ("15.13.06", "nelaton"),
    ("15.13.06", "ballonkatheter"),
    ("15.13.06", "absaugkatheter"),
    ("15.13.06", "ventrikelkatheter"),
    ("15.13.06", "verweilkatheter"),
    ("15.13.06", "ureteral"),
    ("15.13.06", "drainage"),
    ("15.13.06", "angiokatheter"),
    ("15.13.06", "malecot"),
    ("15.13.06", "whistle"),
    ("15.13.06", "raspel"),
    ("15.13.06", "koax"),
    ("15.13.06", "metagl"),
    ("15.13.06", "open-end"),
    // Safety butterfly needles (03.07.09.14) should NOT match electrodes/needle holders
    ("03.07.09.14", "nadelhalter"),
    ("03.07.09.14", "elektrode"),
    ("03.07.09.14", "electrode"),
    ("03.07.09.14", "aspiration"),
    // Vaginal pessary (15.30) should NOT match specula (different device)
    ("15.30", "spekula"),
    ("15.30", "speculum"),
    // Drawing-up cannulas should NOT match gauze/tupfer/suction products
    ("03.07.09.09", "tupfer"),
    ("03.07.09.09", "tampon"),
    ("03.07.09.09", "gaze"),
    ("03.07.09.09", "garza"),
    ("03.07.09.09", "saugset"),
    ("03.07.09.10", "tupfer"),
    ("03.07.09.10", "tampon"),
    ("03.07.09.10", "gaze"),
    ("03.07.09.10", "saugset"),
    // Cervikalstütze (22.12) should NOT match drapes, surgical tools
    ("22.12", "abdecktuch"),
    ("22.12", "schraube"),
    ("22.12", "platte"),
    // Einweg Pinzette (99.31.05) should NOT match connectors
    ("99.31.05", "konnektor"),
    ("99.31.05", "connector"),
    // (Diabetic socks are fenced at the source via UNIVERSAL_EXCLUSIONS
    // ["diabetic","sock"] — a per-chapter negative keyword just made them hop
    // 17.15.03 -> 05.06.02.)
    // Orthosis chapters (22/23) should NOT match a spare "buckle kit": Aspen's
    // "QUICK RELEASE BUCKLE KIT" is 5 replacement buckles for a knee brace, not an
    // orthosis. "buckle kit" occurs in exactly 1 corpus row (17.07.2026 audit).
    ("22", "buckle kit"),
    ("23", "buckle kit"),
    // --- 25.08.2026 daily-diff FP sweep ---
    // 03.05.03 = "Pen zur Injektion von Insulin, OHNE Kanuele". A product that IS an
    // injection cannula can never be that pen: UROMED's "UROject Injection Cannula"
    // (urological) rode the bare word "injection" onto it. 03.05.03 held exactly this
    // one match corpus-wide, so the guard costs no recall. Pen NEEDLES live in
    // 03.07.09 (Penkanuelen), a different position, so genuine pen supplies are safe.
    ("03.05.03", "cannula"),
    ("03.05.03", "kanuele"),
    ("03.05.03", "canule"),
    // 35.07.01 = "Wundverband mit med. Honig (Honiganteil > 60%)". A DACC/Sorbact
    // dressing (Abigo/Cutimed) binds bacteria hydrophobically and contains NO honey.
    // Blocking the honey position lets these rows fall to a truthful dressing code
    // (or stay unmatched) instead of claiming a >60%-honey composition.
    ("35.07.01", "sorbact"),
    ("35.07.01", "dacc"),
    ("35.07.01", "fungi binding"),
    // 03.07.09 (Penkanuelen / Transfer-Set) must not absorb PATIENT-transfer aids:
    // slide boards, sit-to-stand lifts and turning discs are mobility equipment.
    // Defensive tokens beyond the company exclusions above, for future publishers.
    ("03.07.09", "rutschbrett"),
    ("03.07.09", "assis debout"),
    ("03.07.09", "umsetzhilfe"),
    ("03.07.09", "transferbrett"),
    ("03.07.09", "gleitmatte"),
    // --- Orthesis body-part exclusions ---
    // Hand-Orthesen (23.21) should NOT match other body parts
    ("23.21", "patella"),
    ("23.21", "rotula"),
    ("23.21", "knie"),
    ("23.21", "genou"),
    ("23.21", "ginocchio"),
    ("23.21", "hueft"),
    ("23.21", "hanche"),
    ("23.21", "anca"),
    ("23.21", "sprunggelenk"),
    ("23.21", "cheville"),
    ("23.21", "caviglia"),
    ("23.21", "malleo"),
    ("23.21", "schulter"),
    ("23.21", "epaule"),
    ("23.21", "spalla"),
    ("23.21", "humerus"),
    // Knie-Orthesen (23.04) should NOT match other body parts
    ("23.04", "handgelenk"),
    ("23.04", "poignet"),
    ("23.04", "polso"),
    ("23.04", "daumen"),
    ("23.04", "pouce"),
    ("23.04", "pollice"),
    ("23.04", "finger"),
    ("23.04", "doigt"),
    ("23.04", "dito"),
    ("23.04", "sprunggelenk"),
    ("23.04", "cheville"),
    ("23.04", "caviglia"),
    ("23.04", "malleo"),
    ("23.04", "schulter"),
    ("23.04", "epaule"),
    ("23.04", "spalla"),
    ("23.04", "hueft"),
    ("23.04", "hanche"),
    ("23.04", "anca"),
    // Sprunggelenks-Orthesen (23.02) should NOT match other body parts
    ("23.02", "knie"),
    ("23.02", "genou"),
    ("23.02", "ginocchio"),
    ("23.02", "handgelenk"),
    ("23.02", "poignet"),
    ("23.02", "polso"),
    ("23.02", "schulter"),
    ("23.02", "epaule"),
    ("23.02", "spalla"),
    // Unterschenkel-Orthesen (23.03 Massorthesen) should NOT match compression
    // stockings (chapter 17), arm products, or wrist products.
    ("23.03", "kompressionsstrumpf"),
    ("23.03", "armkompressionsstrumpf"),
    ("23.03", "ulcus"),
    ("23.03", "ulcer"),
    ("23.03", "handgelenk"),
    ("23.03", "poignet"),
    ("23.03", "polso"),
    ("23.03", "schulter"),
    ("23.03", "epaule"),
    ("23.03", "spalla"),
    ("23.03", "thermacare"),
    // Lumbar/Wirbelsäulen-Orthesen (22.13/22.14/22.15) should NOT match
    // CSF drainage catheters, lumbar punction needles, or AI imaging products.
    ("22.13", "catheter"),
    ("22.13", "katheter"),
    ("22.13", "drainage"),
    ("22.13", "punction"),
    ("22.13", "x-ray"),
    ("22.13", "ai "),
    ("22.13", "lunit"),
    ("22.14", "catheter"),
    ("22.14", "katheter"),
    ("22.14", "drainage"),
    ("22.14", "punction"),
    ("22.15", "catheter"),
    ("22.15", "katheter"),
    ("22.15", "drainage"),
    ("22.15", "punction"),
    // Schulter-Orthesen (23.25) should NOT match other body parts
    ("23.25", "knie"),
    ("23.25", "genou"),
    ("23.25", "ginocchio"),
    ("23.25", "sprunggelenk"),
    ("23.25", "cheville"),
    ("23.25", "caviglia"),
    ("23.25", "handgelenk"),
    ("23.25", "poignet"),
    ("23.25", "polso"),
    // --- Compress type exclusions ---
    // Augenkompressen (35.01.12) should NOT match general gauze/compresses
    ("35.01.12", "gazekompresse"),
    ("35.01.12", "saugkompresse"),
    ("35.01.12", "vlieskompresse"),
    ("35.01.12", "salbenkompresse"),
    // --- Katheterventil (15.13.01) should NOT match catheters themselves ---
    ("15.13.01", "ureteral"),
    ("15.13.01", "frauenkatheter"),
    ("15.13.01", "tiemann"),
    ("15.13.01", "drainage"),
    ("15.13.01", "pushing"),
    ("15.13.01", "angiokatheter"),
    ("15.13.01", "urinalkondom"),
    ("15.13.01", "perifix"),
    ("15.13.01", "trokarkatheter"),
    ("15.13.01", "malecot"),
    ("15.13.01", "open-end"),
    ("15.13.01", "cone tip"),
    // --- Infusions-Set (99.30.06) should NOT match culture media or pumps ---
    ("99.30.06", "bouillon"),
    ("99.30.06", "infusomat"),
    ("99.30.06", "agar"),
    ("99.30.06", "sabouraud"),
    // ...nor laboratory venipuncture, pump bags or drip trays (26.08.2026). The
    // five makers behind these rows are company-excluded above; these keywords are
    // the defence-in-depth layer, so the next lab-consumables catalogue to appear
    // doesn't have to be found by hand first. Each token was checked corpus-wide:
    // "blood collection" occurs only in lab/venipuncture catalogues (Greiner,
    // Harsoria, BD, QIAGEN, PreAnalytiX — none MiGeL), "carrier bag" only in
    // PROMECON's pump bags, "drip tray" only in Linye's cushion row and two
    // already-excluded makers. None of the three can reach a genuine 99.30.06 row.
    ("99.30.06", "blood collection"),
    ("99.30.06", "carrier bag"),
    ("99.30.06", "drip tray"),
    // 04.09.2026: Sunrise Medical Co., Ltd. (CN, 1 row — NOT the wheelchair maker
    // Sunrise Medical GmbH, hence a keyword and not a company fence) "Burette
    // infusion set" = hospital gravity IV set. Single-row token corpus-wide.
    ("99.30.06", "burette"),
    // Medline Hudson RCI (11.09.2026): "Voldyne incentive spirometer" is a
    // breathing exerciser, not a portable spirometer; a tracheostomy adaptor is
    // ch. 31 airway hardware, not ostomy material.
    ("21.01.15", "incentive"),
    // TZMO "Matodrape Saugertasche" = surgical drape with fluid-collection pouch;
    // "Tasche" homonym of 03.07.08.03 "Tasche zu Einweg-Infusionspumpe". TZMO is
    // a genuine Seni matcher, so scoped, not company-wide (14.09.2026).
    ("03.07.08", "matodrape"),
    ("03.07.08", "saugertasche"),
    // Moretti "Pettorina di contenimento a farfalla" = butterfly-shaped restraint
    // vest; "farfalla" is the IT keyword of 03.07.09.14 Flügelkanüle (14.09.2026).
    ("03.07.09", "pettorin"),
    // 16.09.2026 single-row homonyms, each verified single-company corpus-wide:
    // Medline "Ear Ulcer Piston and Bulb syringe" ≠ Ulcus-Kompressionsstrumpf;
    // Abena "Disposable Protective sheets" (bed protection) ≠ Superabsorber steril;
    // Moretti "Pedaliere professionali" (pedal exerciser) ≠ Milchpumpe.
    ("17.05", "bulb syringe"),
    ("35.05", "protective sheet"),
    // ResMed "Air10 Oximeter Adapter / Oximetry Module / USB / Serial Module" are
    // CPAP data-port accessories, not pulse oximeters (22.09.2026).
    // Medline "Hudson RCI AquaTherm Aerosol Heater" is a hospital humidifier
    // heater, not the Vernebler consumable (23.09.2026).
    ("14.01", "aerosol heater"),
    ("21.01", "oximeter adapter"), // 21.01-wide: hops 21.01.04 -> 21.01.05 otherwise
    ("21.01", "oximetry module"),
    ("01.01", "pedalier"),
    ("29.01", "tracheostom"),
    // --- Schlauchverbände (35.01.08) should NOT match other dressing types ---
    ("35.01.08", "folienverband"),
    ("35.01.08", "schaumverband"),
    ("35.01.08", "calciumalginat"),
    ("35.01.08", "alginat"),
    ("35.01.08", "hydrokolloid"),
    ("35.01.08", "hydropolymer"),
    ("35.01.08", "wundversorgungs"),
    ("35.01.08", "wundauflage"),
    ("35.01.08", "spruehverband"),
    ("35.01.08", "spray"),
    ("35.01.08", "hydrofaser"),
    ("35.01.08", "wundfueller"),
    // --- Wegwerfspritze (03.07.10.15) should NOT match suction devices ---
    ("03.07.10.15", "saugansatz"),
    ("03.07.10.15", "yankauer"),
    // --- Knie-Orthesen (23.04) should NOT match net bandages or wrong body parts ---
    ("23.04", "netzschlauchverband"),
    ("23.04", "humerus"),
    ("23.04", "omero"),
    // --- Bladder catheters (15.10) should NOT match drainage systems ---
    ("15.10", "wunddrainage"),
    ("15.10", "redon"),
    // --- Transfer-Set (03.07.09.20) should NOT match wound dressings or covers ---
    ("03.07.09.20", "mepilex"),
    ("03.07.09.20", "rollbrett"),
    ("03.07.09.20", "bezug"),
    // ...nor patient-transfer mobility furniture: REBOTEC's "Transfer-Duschrollstühle"
    // (transfer shower wheelchairs) rode the same "transfer" homonym as rollbrett.
    // REBOTEC can't be company-excluded — it owns 216 genuine crutch rows (10.01.01)
    // — so the shower-wheelchair line is fenced off by keyword (16.07.2026).
    ("03.07.09.20", "rollstuhl"),
    ("03.07.09.20", "dusch"),
    // ...nor a "Rollator de transfert" (transfer rollator / walking frame): Identités'
    // mobility rollator rode the same "transfer" homonym. "rollator" occurs in 52
    // corpus rows, only this one matched here (17.07.2026 golden-pin audit).
    ("03.07.09.20", "rollator"),
    // Transfer-Set should NOT match dental impression copings (Nobel Biocare etc.)
    ("03.07.09.20", "impression"),
    ("03.07.09.20", "coping"),
    ("03.07.09.20", "abutment"),
    ("03.07.09.20", "branemark"),
    ("03.07.09.20", "brånemark"),
    ("03.07.09.20", "implant"),
    ("03.07.09.20", "abformpfosten"),
    ("03.07.09.20", "model tools"),
    // --- Infusions-Set should NOT match infusion catheters ---
    ("99.30.06", "cragg"),
    ("99.30.06", "mcnamara"),
    // --- Patellasehnenband (22.04) should NOT match incontinence products ---
    ("22.04", "inkontinenz"),
    ("22.04", "tena"),
    ("22.04", "einlage"),
    // --- Katheterverschluss (15.13.01.00) should NOT match surgical instruments ---
    ("15.13.01.00", "knochenspreizzange"),
    ("15.13.01.00", "rippenhalterung"),
    ("15.13.01.00", "verschluss-halbring"),
    ("15.13.01.00", "fixationsplatte"),
    // --- Handgriff für Katheter should NOT match surgical electrode handles or catheters ---
    ("15.13.06", "elektrode"),
    ("15.13.06", "electrode"),
    ("15.13.06", "kippschalter"),
    ("15.13.06", "tiemann"),
    ("15.13.06", "careflow"),
    ("15.13.06", "bicakcilar"),
    // --- Dreiweghahn (03.07.02.01) should NOT match industrial taps ---
    ("03.07.02.01", "kanister"),
    // --- Schlauchverbände should NOT match wound change sets ---
    ("35.01.08", "verbandwechselset"),
    // --- Entnahmespike (03.07.09.18) should NOT match urine bags ---
    ("03.07.09.18", "urinbeutel"),
    ("03.07.09.18", "beinbeutel"),
    // --- Spüllösung (99.11) should NOT match implant components ---
    ("99.11", "schaft"),
    ("99.11", "tige"),
    ("99.11", "konus"),
    ("99.11", "prothese"),
    // --- Infusions-Set should NOT match bottle holders/warmers ---
    ("99.30.06", "flaschenhalterung"),
    ("99.30.06", "halterung"),
    // --- Aufziehkanüle (03.07.09.09) should NOT match bone instruments ---
    ("03.07.09.09", "knochen"),
    ("03.07.09.09", "zange"),
    // --- Heft-/Fixier-Pflaster (35.01.09) should NOT match retractors ---
    ("35.01.09", "retraktor"),
    ("35.01.09", "ecarteur"),
    ("35.01.09", "divaricatore"),
    // --- Bladder catheters should NOT match drills or other surgical tools ---
    ("15.10", "bohrer"),
    ("15.10", "foret"),
    ("15.10", "fresa"),
    // --- Spüllösung should NOT match X-ray templates or test components ---
    ("99.11", "roentgenschablone"),
    ("99.11", "testschaft"),
    // --- Einweg Pinzette should NOT match plastic sheets ---
    ("99.31.05", "unterlage"),
    ("99.31.05", "plastikunterlage"),
    // --- Brillen/Kontaktlinsen should NOT match nasal cannulas ---
    ("25.01", "nasenbrille"),
    ("25.01", "sauerstoff"),
    // --- Schlauchverbände should NOT match wound contact layers, wound gels, or adhesive dressings ---
    ("35.01.08", "wundkontaktschicht"),
    ("35.01.08", "wunddistanzgitter"),
    ("35.01.08", "wundgel"),
    ("35.01.08", "wundverband"),
    ("35.01.08", "cosmopor"),
    // --- Ständer/Infusionsständer should NOT match feeding tubes ---
    ("03.07.08", "ernaehrungssonde"),
    ("03.07.08", "nasoenteral"),
    // --- Spezialschuhe (26.01) should NOT match beds or dental products ---
    ("26.01", "bett"),
    ("26.01", "rahmen"),
    ("26.01", "pflegebett"),
    // --- Hand-Orthesen (23.21) should NOT match dental products ---
    ("23.21", "gum"), // dental brand GUM ≠ hand orthosis
    // --- Arm-Kompressionsbandage (17.15) should NOT match torso compression
    // bras or powered sequential-compression (DVT) pumps. The unconditional
    // `compression`->`kompressionsbandage` enrichment is the only signal; a bra
    // is a torso garment and an SCD pump is apparatus, not a custom arm bandage.
    // A compression bra / sequential-compression (DVT) pump is not a
    // measured-textile Kompressionsbandage. Block at chapter level (17 and 05)
    // so the `compression`->`kompressionsbandage` enrichment cannot relocate it
    // to another wrong sub-code (e.g. Arm 17.15.03 or Hüft 05.06.02). Phrase
    // form avoids colliding with the substring "bra" inside "brace"/"abrasion".
    ("17", "compression bra"),
    ("05", "compression bra"),
    ("17", "sequential compression"),
    ("05", "sequential compression"),
    // --- Transfer-Set (03.07.09.20) should NOT match patient-transfer furniture
    // (hoverboards/stretchers/transfer chairs) or dental tray-transfer copings.
    // The single generic keyword 'transfer' otherwise meets the threshold.
    // --- 01.09.2026 daily-diff FP sweep: 03.07.09.20 "Transfer-Set" (the
    // INSULIN-PUMP transfer set of ch. 03.07) held 24 rows and all 24 were the
    // bare "transfer" homonym again — the same failure the 25.08./26.08. sweeps
    // hit. Fenced by scoped keyword rather than by company, because both product
    // names are generic categories other registrants will file too, and neither
    // maker is disqualified as a whole (cf. audit §4/#5, scoped exclusions).
    // Every token below verified single-company corpus-wide before adding.
    // Rescue Trade OHG, 10 rows: "Rescue Transfer Disposable Transfer-Sheet" /
    // "Umbettungslaken" — a disposable patient slide sheet for the ambulance
    // service. Both spellings needed: hyphens are not normalized to spaces.
    ("03.07.09.20", "transfer sheet"),
    ("03.07.09.20", "transfer-sheet"),
    ("03.07.09.20", "umbettungslaken"),
    // Cendres+Métaux SA, 14 rows: "Class I Transfer jigs (for Bars)" — dental
    // lab transfer jigs for implant bars. Joins the existing dental fences on
    // this code (implant / abutment / coping / abformpfosten / Brånemark).
    ("03.07.09.20", "jig"),
    // Aesthetic Group "Autologous Fat Transfer cannulas" (liposuction, 8 rows) —
    // the bare "transfer" homonym for the fourth time (16.09.2026).
    ("03.07.09.20", "fat transfer"),
    ("03.07.09.20", "lateral transfer"), // patient transfer mattresses (01.10.2026)
    // Mölnlycke "Avance Solo Adapt ... Foam, Film and Transfer Port" (negative-
    // pressure wound therapy set, 1 row) — a sixth "transfer" homonym (02.10.2026).
    ("03.07.09.20", "transfer port"),
    ("03.07.09.20", "hoverboard"),
    ("03.07.09.20", "stretcher"),
    ("03.07.09.20", "blower"),
    ("03.07.09.20", "zephyr"),
    ("03.07.09.20", "fauteuil"),
    ("03.07.09.20", "disque"),
    ("03.07.09.20", "cadre"),
    ("03.07.09.20", "tray"),
    ("03.07.09.20", "prosthetic"),
    // --- Insulin pen WITHOUT cannula (03.05.03) should NOT match pen needles ---
    ("03.05.03", "needle"),
    ("03.05.03", "pennadel"),
    ("03.05.03", "nadel"),
    // --- Orthosis chapter 23 should NOT match blood-pressure monitors or the
    // AGFA 'Ortho' radiography screen-film (wrist/ortho enrichment collisions) ---
    ("23", "blood pressure"),
    ("23", "blutdruck"),
    // General rule: catheters, CPAP brands and orthodontics are never orthoses.
    // Scoped to the orthosis chapters (22/23) so a blocked sub-code FP cannot
    // relocate to a neighbouring orthosis position (e.g. SOPHYSA CSF catheter,
    // Air Liquide Respireo CPAP elbow, Ormco orthodontic pad).
    ("22", "catheter"),
    ("22", "katheter"),
    ("23", "catheter"),
    ("23", "katheter"),
    ("22", "respireo"),
    ("23", "respireo"),
    ("22", "ormco"),
    ("23", "ormco"),
    // VBM airway "Connectors - ... Elbow; 15 mm I.D./22 mm O.D." (breathing-
    // circuit angle pieces) -> 23.23.01 Ellenbogen-Orthesen (08.10.2026). VBM
    // itself stays matchable: its cuff manometers are genuine 31.10.01.
    ("22", "connector"),
    ("23", "connector"),
    // 09.10.2026: MILLET Epitact "Doppelschutzkissen ... Hallux Valgus Schutz" is a
    // protective cushion, not a Hallux-Valgus-Korrekturorthese (22.01.01).
    ("22", "doppelschutzkissen"),
    // 10.10.2026: the same Epitact protector filed under its own name
    // (sic "Shutz"); the "Korrektur-Bandage" day orthoses stay genuine.
    ("22", "hallux valgus shutz"),
    ("22", "hallux valgus schutz"),
    // 12.10.2026: MILLET Epitact shin protector pad, not a lower-leg orthosis.
    ("23", "schienbeinschutz"),
    // 10.10.2026: Medline Hudson RCI "Aquapak Pre-Filled Large Volume
    // Nebulizers" = prefilled sterile-water oxygen humidification bottles
    // (Class IIb), not the home Vernebler consumable. Brand-scoped: the empty
    // large-volume and the small-volume nebulizers stay (golden, 11.09.2026).
    ("14.01", "aquapak"),
    // --- Cervikalstütze (22.12) should NOT match dental cervical matrices,
    // orthodontic headgear, spinal torque-limiters or neurosurgical skull clamps ---
    ("22.12", "matrices"),
    ("22.12", "matryce"),
    ("22.12", "torque"),
    ("22.12", "doro"),
    ("22.12", "headrest"),
    ("22.12", "britegear"),
    ("22.12", "ormco"),
    // --- Orthosis chapter 23 should NOT match surgical levers/spreaders
    // (DE compound stems) or CPAP/NO breathing-circuit 'elbow' connectors ---
    ("23", "spreizzange"),
    ("23", "schulterhebel"),
    ("23", "huefthebel"),
    ("23.23", "respireo"),
    ("23.23", "anti-asphyxia"),
    ("23.23", "vented"),
    // --- Alginate, steril wound dressing (35.05.06) should NOT match dental
    // impression alginate (bare ingredient word 'alginate' collision) ---
    ("35.05.06", "dental"),
    ("35.05.06", "impression"),
    // --- Superabsorber, steril (35.05.05) is a sterile WOUND dressing. Incontinence
    // underwear (Hartmann MoliCare etc.) is absorbent but belongs to MiGeL ch. 15
    // (Inkontinenzhilfen), not sterile wound care — the 'absorbent' enrichment leaks. ---
    ("35.05", "incontinence"),
    ("35.05", "underwear"),
    ("35.05", "molicare"),
    // --- MRI radiofrequency coils (Invivo, Philips, Shenzhen RF Tech) name body
    // parts ("SENSE Knee Coil", "8CH FOOT ANKLE COIL", "HD 8CH WRIST ARRAY") and
    // leak into orthosis chapters 22/23 via the body-part enrichment. No genuine
    // orthosis is a "coil" or an "array" (MRI channel-count arrays). ---
    ("23", "coil"),
    ("22", "coil"),
    ("23", "array"),
    ("22", "array"),
    // --- Sensoren (21.07.02) is for diabetic continuous-glucose sensors (Medtronic
    // Guardian, Abbott FreeStyle Libre). Patient-monitor sensors — capnography
    // (CO2/flow/Capnostat), pulse-oximetry (SpO2), temperature — are NOT MiGeL. ---
    // Timpel / Infivision electrical-impedance-tomography belts (ICU lung
    // monitoring, EMDN V9015) — "Sensor Belt" is not a CGM sensor (11.09.2026).
    ("21.07.02", "sensor belt"),
    ("21.07.02", "electrode belt"),
    ("21.07.02", "co2"),
    ("21.07.02", "spo2"),
    ("21.07.02", "flow sensor"),
    // 29.09.2026: Weinmann "FlowCheck" (ventilator flow test) and Novotec
    // "Galileo" (vibration trainer) are not CGM sensors.
    ("21.07.02", "flowcheck"),
    // Dental X-ray sensor barrier sleeves / holders (06.10.2026) — the sister
    // registrant Premium Plus INternational files the same products.
    ("21.07.02", "sensor sleeve"),
    ("21.07.02", "sensor holder"),
    ("21.07.02", "galileo"),
    ("21.07.02", "capnostat"),
    ("21.07.02", "mainstream"),
    ("21.07.02", "temperature"),
    // --- Smaller targeted collisions ---
    ("15.16", "male condom"), // contraceptive condoms ≠ urinal condoms
    ("15.16", "non-medicated"),
    // Every 15.16.99.* position is an accessory "für Urinalkondome" (Klebestreifen /
    // Klebeband / Kleber). Scoring matched TZMO's "Matopat Matodrape medizinische
    // Klebestreifen" on the bare head noun "Klebestreifen", dropping the decisive
    // "für Urinalkondome" qualifier — a surgical-drape adhesive strip is not
    // urinal-condom tape. TZMO can't be company-excluded (206 genuine Seni rows),
    // so the OR-drape/gown product line is fenced off by keyword (16.07.2026).
    ("15.16", "drape"), // Matodrape surgical drapes / OP-Abdeckung
    ("15.16", "abdeck"), // Abdecktuch / Abdeckkappen
    ("09.03", "external"), // standalone AEDs ≠ wearable defibrillator vest
    ("09.03", "monitor"),
    ("09.03", "paper"),      // defibrillator recording paper ≠ defib vest
    ("09.03", "heartstart"), // Philips HeartStart AED ≠ wearable defib vest
    ("09.03", "implantable cardioverter"), // Boston Sci ICD ≠ wearable defib vest
    ("09.03", "resynchronization"), // Boston Sci CRT-D ≠ wearable defib vest
    ("21.01", "dreamstation"), // CPAP modem/wifi accessory w/ oximetry ≠ pulse oximeter
    ("21.07.02", "respiratory effort"), // Pro-Tech/Respironics PSG sensors ≠ CGM sensor
    ("21.07.02", "piezo"),   // piezo respiratory-effort sensor ≠ CGM sensor
    ("21.07.02", "emg"),     // Edan EMG/stimulation monitor sensor ≠ CGM sensor
    ("21.07.02", "eeg"),     // Medker/NEUROLITE EEG electrode ≠ CGM sensor
    ("21.07.02", "nmt"),     // Edan neuromuscular-transmission sensor ≠ CGM sensor
    ("21.07.02", "stimulation"), // Edan EMG/stimulation sensor ≠ CGM sensor
    // --- 02.09.2026: four more non-CGM sensors caught by the 21.07.02 magnet.
    // Scoped keywords, not company exclusions: Geratherm also sells genuine
    // portable spirometers (21.01.15) and Abbott Medical is a separate registrant
    // from Abbott Diabetes Care Ltd. (FreeStyle Libre, genuine CGM) — a company
    // fence would be right for neither. Each token verified single-company over
    // all 174,733 corpus rows.
    ("21.07.02", "sensor enabled"), // Abbott EnSite Precision cardiac mapping ≠ CGM
    ("21.07.02", "level sensor"),   // Spectrum perfusion reservoir level ≠ CGM
    ("21.07.02", "ambient sensor"), // Geratherm Ambistik spirometer ambient ≠ CGM
    ("21.07.02", "wegsensor"),      // inomed intraoperative displacement ≠ CGM
    ("23", "oximeter"),      // Edan finger/pulse oximeter ≠ finger orthosis (ch.23)
    ("22", "spo2"),          // MIPM SpO2 finger adapter ≠ finger orthosis (hops 23->22.06)
    ("23", "spo2"),          // MIPM SpO2 finger adapter ≠ finger orthosis (ch.23)
    ("23", "table"),         // Pivotal powered treatment table ≠ shoulder orthosis (ch.23)
    ("03.07", "windel"),     // TZMO Seni diaper "geschlossenes System" ≠ closed infusion system
    ("03.07", "vorlage"), // TZMO Seni incontinence Vorlage (Klettverschluss) ≠ infusion-tube fixation
    ("22", "vorlage"), // TZMO Seni incontinence brief ≠ orthosis (hops 03.07->22.04); ch.15 Vorlagen kept
    ("23", "vorlage"), // TZMO Seni incontinence brief ≠ orthosis; ch.15 Vorlagen kept
    ("35.05", "bettschutz"), // TZMO Seni bed underpad ≠ sterile wound superabsorber
    ("05.11", "abdominal belt"), // fetal-monitoring CTG belt ≠ Leib-/Rumpf-Bandage
    ("35.06", "plating"), // histology silver-plating kit ≠ silver alginate dressing
    ("05.14", "catheter"), // SOPHYSA lumbar catheter ≠ Lumbal-Bandage
    ("05.14", "katheter"),
    ("14.01", "fixative"),    // VWR aerosol fixative ≠ Vernebler
    ("99.30.06", "staender"), // infusion stands/holders ≠ Schlitzkompresse-Set
    ("99.30.06", "halter"),
    ("03.07", "trocar"), // surgical trocar kits ≠ infusion sets/stands
    ("99.30.06", "bottle"),
    ("99.30.06", "cuff"),
    ("22.03", "cadre"), // walking frame ≠ Fussheber-Orthese
    ("22.03", "marche"),
    ("01.03", "connection hose"), // suction connection hoses ≠ Spülschlauch
    // --- Jul 2026 audit additions ---
    // Margomed gravity IV administration sets ≠ 99.30.06.02.1 (that code requires
    // a complete sterile home-infusion kit). Deliberately scoped narrow: the
    // desired hop target IS 03.07.01.* (Infusionsschlauch mit Tropfenregler).
    ("99.30.06", "margomed"),
    // Bare FR "gaze" (plain square gauze) ≠ 35.01.12 Augenkompressen (eye-shape
    // only). Hop to 35.01.01 Falt-/Vlieskompressen is the correct family.
    ("35.01.12", "gaze"),
    // Knitted finger sleeves (IVF Hartmann Tricot Fingerling) are a genuine
    // MiGeL device at 35.01.14.11.1 "Fingerlinge Stoff/Leder" — never an
    // orthosis. Block the whole 22/23 hop-target family; 35.01.14 stays open.
    ("22", "fingerling"),
    ("23", "fingerling"),
    // Adhesive surgical dressings ≠ 35.07 medical-honey codes (require >60%
    // Honig). Hop to 35.01.10 Schnellverbände is the correct family.
    ("35.07", "chirurgical"),
    ("35.07", "surgical"),
    ("35.07", "chirurgisch"),
    // DIN-61634 fixation bandages ≠ 17.30 Kurzzug/Langzug compression bandages
    // (dimensions don't match). Correct home is the elastic fixation bandage
    // family 35.01.07.01-.07 "Elastische (Ideal-)Binden, Fixation gedehnt" —
    // block the kohäsiv sub-series (.20-.25) too, whose shorter keyword list
    // otherwise outranks it (a plain Fixierbinde is not cohesive).
    ("17.30", "fixierbinde"),
    ("35.01.07.2", "fixierbinde"),
    // Blister plasters ≠ 35.05 Superabsorber (leak in via the
    // absorbent→superabsorber enrichment, which must stay — Huizhou Foryou
    // superabsorbent dressings depend on it).
    ("35.05", "plaster"),
    ("35.05", "pflaster"),
    // Blood-ketone CONTROL solutions ≠ 21.03 Reagenzträger (test strips only).
    ("21.03", "control solution"),
    // Plain square gauze ≠ 35.01.05 Stillkompressen (second hop after the
    // 35.01.12 Augenkompressen block; correct home is 35.01.01 Faltkompressen).
    ("35.01.05", "gaze"),
    // Tricot (knitted fabric) finger sleeves belong to 35.01.14.11 Fingerlinge
    // Stoff/Leder — the .10 Gummi and .12 Netz siblings' shorter keyword lists
    // otherwise outrank it on the shared "fingerlinge" keyword.
    ("35.01.14.10", "tricot"),
    ("35.01.14.12", "tricot"),
    // --- Jul 10 2026 daily additions ---
    // Dental endodontic "absorbent paper points" (DIADENT et al.) leak into
    // 35.05.05 Superabsorber via the bare absorbent→superabsorber enrichment
    // (needed for Huizhou Foryou "Super absorbent dressing"). A paper point is
    // a root-canal drying cone, never a wound superabsorber.
    ("35.05", "paper point"),
    // First-aid "Absorbent Non-Woven Compress" (GAUKE) ≠ 35.05.05 Superabsorber
    // (that code is a sterile SAP-core wound pad). Huizhou's genuine
    // "Super absorbent dressing" has no "compress" token, so it is untouched;
    // correct home for a plain non-woven compress is 35.01 Vlieskompresse.
    ("35.05", "non-woven compress"),
    // Surgical endoscopic nebulizers (Capnopharm CapnoPen, a PIPAC intraperitoneal
    // aerosol device) ≠ 14.01 respiratory Vernebler zu Aerosol-Apparat.
    ("14.01", "endoscopic"),
    ("14.01", "endoskop"),
    // Temperature sensors (AFERETICA apheresis "Sensore Temperatura", et al.)
    // ≠ 21.07.02 CGM-Sensoren magnet. Substring covers temperature/temperatura.
    ("21.07.02", "temperatur"),
    // Respironics CPAP/BiPAP mask assemblies name a "(Neb) Elbow" connector and
    // hit 23.23.01 Ellenbogen-Orthesen on the bare "elbow" token (the mask model
    // names A531/AF531/PerforMax/Wisp carry no ventilator FORCED_MATCH trigger, so
    // they fall through to keyword scoring). A CPAP mask, its leak/exhalation valve
    // and the Wisp pediatric mask are never limb orthoses. Genuine Shanae "Elbow
    // orthoses" and Aspen/PRIM shoulder-elbow orthoses carry none of these tokens
    // (verified corpus-wide: "leak"→16 rows all Respironics masks, "mask"→14 all
    // Respironics, "wisp"→1). "accessor" is deliberately NOT used here — it would
    // kill Aspen's CTLSO "expansion kit accessories" and PRIM's shoulder-elbow
    // orthosis (31.07.2026). ---
    ("22", "mask"),
    ("23", "mask"),
    ("22", "leak"),
    ("23", "leak"),
    // "wisp" vetoed in BOTH orthosis chapters: with only ch23 blocked the bare
    // "elbow" token hops the Wisp mask accessory to 22.08.03 (ch22 elbow orthosis).
    ("22", "wisp"),
    ("23", "wisp"),
    // Respironics "CoughAssist E70 Series Oximetry Interface Kit" hit 21.01.04
    // Pulsoxymeter on the "oximetry" token — an interface kit (accessory) is not a
    // pulse oximeter. No genuine 21.01 pulse oximeter is an "interface kit"
    // (verified: 21.01 + "interface" → this row only, 31.07.2026). ---
    ("21.01", "interface kit"),
    // --- 12.08.2026 daily-diff FP sweep ---
    // A "rollator" / knee-walker / standing-rollator is a wheeled walking aid,
    // never an orthosis. Improving Mobility's "Knie-Rollator (Knee Walker)" and
    // "Unterarm-Rollator (Stehrollator)" rode the German body-part compounds
    // (knie-/unterarm-) into 23.04/23.22 Orthesen. The company keeps genuine
    // rows (Walker Boot → 22.02.04, compression-donning aid → 17.12.01) so it
    // can't be company-excluded; fence the rollators off across chapter 23.
    // (Verified corpus-wide: only these 2 ch23 rows carry "rollator".)
    ("23", "rollator"),
    // Medtronic "VitalFlow Flow and Bubble Sensor" (perfusion flow/bubble sensor)
    // hit the 21.07.02 "Sensoren" CGM magnet on the bare "sensor" token. Only
    // glucose (CGM) sensors are genuine there; a bubble detector is not. "bubble"
    // never appears on a real CGM sensor (verified: 21.07.02 + "bubble" → this
    // row only). Medtronic Inc. has genuine MiGeL rows, so keyword not exclusion.
    ("21.07.02", "bubble"),
    // Orkla Wound Care "PP 501 Procedure Packs_Reusable" hit 35.05.03 Hydropolymere.
    // A procedure pack is a multi-item kit, never a single MiGeL dressing position;
    // block chapter-wide (hop-proof) so it can't drift to another ch35 dressing.
    // Orkla makes genuine dressings/plasters, so keyword not company exclusion.
    // (Verified: ch35 + "procedure pack" → this row only.)
    ("35", "procedure pack"),
];

/// Normalize German umlauts so ALL-CAPS text (e.g. ABSAUGGERAETE) matches
/// proper text (e.g. Absauggeräte).
/// First applies Unicode NFC normalization to handle combining characters
/// (e.g., e + combining accent → precomposed é).
pub fn normalize_german(text: &str) -> String {
    let text: String = text.nfc().collect();
    text.replace('ä', "ae")
        .replace('ö', "oe")
        .replace('ü', "ue")
        .replace('ß', "ss")
        .replace('Ä', "Ae")
        .replace('Ö', "Oe")
        .replace('Ü', "Ue")
        .replace('é', "e")
        .replace('É', "E")
        .replace('è', "e")
        .replace('È', "E")
        .replace('ê', "e")
        .replace('Ê', "E")
        .replace('à', "a")
        .replace('À', "A")
        .replace('â', "a")
        .replace('Â', "A")
        .replace('ù', "u")
        .replace('Ù', "U")
        .replace('û', "u")
        .replace('Û', "U")
        .replace('ô', "o")
        .replace('Ô', "O")
        .replace('î', "i")
        .replace('Î', "I")
        .replace('ç', "c")
        .replace('Ç', "C")
}

/// Extract search keywords from first line of text (min 3 chars).
fn extract_keywords(text: &str) -> Vec<String> {
    let first_line = text.lines().next().unwrap_or(text);
    extract_keywords_from(first_line, 3)
}

/// Extract search keywords from ALL lines of text (min 3 chars).
fn extract_keywords_full(text: &str) -> Vec<String> {
    extract_keywords_from(text, 3)
}

/// Extract only long (>= 8 char) keywords from additional lines (not first line).
/// These are specific enough to use as bonus scoring keywords.
fn extract_secondary_keywords(text: &str) -> Vec<String> {
    let mut lines = text.lines();
    lines.next(); // skip first line
    let rest: String = lines.collect::<Vec<_>>().join(" ");
    if rest.trim().is_empty() {
        return Vec::new();
    }
    extract_keywords_from(&rest, 8)
}

/// Shared keyword extraction logic.
fn extract_keywords_from(text: &str, min_len: usize) -> Vec<String> {
    let normalized = normalize_german(text).to_lowercase();
    let mut keywords: Vec<String> = normalized
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| w.len() >= min_len)
        .filter(|w| !STOP_WORDS.contains(w))
        .map(|w| w.to_string())
        .collect();
    keywords.sort();
    keywords.dedup();
    keywords
}

/// Read a cell from a calamine row as a trimmed string.
fn cell_str(row: &[calamine::Data], idx: usize) -> String {
    row.get(idx)
        .map(|d| d.to_string())
        .unwrap_or_default()
        .trim()
        .to_string()
}

/// Column indices `(Positions-Nr., Bezeichnung, Limitation)` of a MiGeL sheet,
/// found by header name (DE / FR / IT). The 01.01.2027 edition inserted two
/// columns after `L` (`CP` and `H` / `SF` / `LE`), shifting Bezeichnung from
/// J to L — fixed indices would read empty text and silently lose ~6,000
/// matches. Falls back to the pre-2027 layout H / J / K per missing header.
fn migel_columns(header: &[calamine::Data]) -> (usize, usize, usize) {
    let find = |names: &[&str], default: usize| {
        header
            .iter()
            .position(|c| {
                let h = c.to_string().trim().to_lowercase();
                names.iter().any(|n| h.starts_with(n))
            })
            .unwrap_or(default)
    };
    (
        find(&["positions-nr", "no pos"], 7),
        find(&["bezeichnung", "dénomination", "denomination", "denominazione"], 9),
        find(&["limitation", "limitazione"], 10),
    )
}

/// Parse all MiGeL items (rows with a Positions-Nr.) from the XLSX file.
/// Keeps per-language keywords separate for scoring, and builds a combined
/// keyword set for candidate finding.
pub fn parse_migel_items(path: &str) -> Result<Vec<MigelItem>, Box<dyn Error>> {
    let mut workbook: Xlsx<_> = open_workbook(path)?;
    let sheet_names: Vec<String> = workbook.sheet_names().to_vec();

    // --- Pass 1: Parse German sheet (index 0) ---
    let range_de = workbook.worksheet_range(&sheet_names[0])?;

    // Track category hierarchy descriptions (levels B through G = indices 1..7)
    let mut category_texts: Vec<String> = vec![String::new(); 7];
    let mut items: Vec<MigelItem> = Vec::new();

    let (c_pos, c_bez, c_lim) = range_de.rows().next().map(migel_columns).unwrap_or((7, 9, 10));
    for (row_idx, row) in range_de.rows().enumerate() {
        if row_idx == 0 {
            continue; // skip header
        }

        let pos_nr = cell_str(row, c_pos); // H = Positions-Nr.
        let bezeichnung = cell_str(row, c_bez); // J (≤ 2026) / L (2027) = Bezeichnung
        let limitation = cell_str(row, c_lim); // K / M = Limitation

        if pos_nr.is_empty() {
            // Category header row — update hierarchy
            for i in (1..7).rev() {
                let val = cell_str(row, i);
                if !val.is_empty() {
                    category_texts[i] = bezeichnung.lines().next().unwrap_or("").trim().to_string();
                    for j in (i + 1)..7 {
                        category_texts[j] = String::new();
                    }
                    break;
                }
            }
        } else {
            // Item with position number
            let first_line = bezeichnung.lines().next().unwrap_or("").trim().to_string();

            // DE primary keywords: first line only (used for score ratio)
            let keywords_de = extract_keywords(&first_line);
            // DE secondary keywords: long keywords from additional lines (bonus matches)
            let secondary_de = extract_secondary_keywords(&bezeichnung);

            // Category hierarchy keywords (from parent categories, >= 8 chars)
            // e.g., "Injektions- und Infusionsmaterialien" → ["injektions", "infusionsmaterialien"]
            // Only long, specific terms to avoid generic matches
            let cat_text = category_texts
                .iter()
                .filter(|t| !t.is_empty())
                .cloned()
                .collect::<Vec<_>>()
                .join(" ");
            let category_de = extract_keywords_from(&cat_text, 8);

            // All keywords: full Bezeichnung text (all lines) + Limitation text + category
            // for broader candidate finding via the inverted index.
            let mut all_kw = extract_keywords_full(&bezeichnung);
            if !limitation.is_empty() {
                let lim_kw = extract_keywords_full(&limitation);
                all_kw.extend(lim_kw);
            }
            all_kw.extend(category_de.clone());
            all_kw.sort();
            all_kw.dedup();

            // Parse physical dimensions from the FULL (multi-line) Bezeichnung —
            // dressing sizes live on line 2 ("5x5cm"), so first_line is not enough.
            let dims = compute_dims(&bezeichnung);

            items.push(MigelItem {
                position_nr: pos_nr,
                bezeichnung: first_line,
                limitation,
                keywords_de,
                keywords_fr: Vec::new(),
                keywords_it: Vec::new(),
                secondary_de,
                secondary_fr: Vec::new(),
                secondary_it: Vec::new(),
                category_de,
                all_keywords: all_kw,
                dims,
            });
        }
    }

    // --- Pass 2: Parse French and Italian sheets for per-language keywords ---
    let pos_map: HashMap<String, usize> = items
        .iter()
        .enumerate()
        .map(|(i, item)| (item.position_nr.clone(), i))
        .collect();

    for sheet_idx in 1..sheet_names.len().min(3) {
        let range = workbook.worksheet_range(&sheet_names[sheet_idx])?;
        let (c_pos, c_bez, c_lim) = range.rows().next().map(migel_columns).unwrap_or((7, 9, 10));
        for (row_idx, row) in range.rows().enumerate() {
            if row_idx == 0 {
                continue;
            }
            let pos_nr = cell_str(row, c_pos);
            if let Some(&item_idx) = pos_map.get(&pos_nr) {
                let bezeichnung = cell_str(row, c_bez);
                let limitation = cell_str(row, c_lim);
                // Primary scoring keywords: first line only
                let kw = extract_keywords(&bezeichnung);
                // Secondary keywords: long keywords from additional lines
                let secondary = extract_secondary_keywords(&bezeichnung);
                match sheet_idx {
                    1 => {
                        items[item_idx].keywords_fr = kw.clone();
                        items[item_idx].secondary_fr = secondary;
                    }
                    2 => {
                        items[item_idx].keywords_it = kw.clone();
                        items[item_idx].secondary_it = secondary;
                    }
                    _ => {}
                }
                // Candidate index: full text + limitation
                let full_kw = extract_keywords_full(&bezeichnung);
                items[item_idx].all_keywords.extend(full_kw);
                if !limitation.is_empty() {
                    let lim_kw = extract_keywords_full(&limitation);
                    items[item_idx].all_keywords.extend(lim_kw);
                }
            }
        }
    }

    // Deduplicate all_keywords per item
    for item in &mut items {
        item.all_keywords.sort();
        item.all_keywords.dedup();
    }

    // Ch. 36 (new 01.01.2027) lists FSMP special foods, not devices: no UDI row can be
    // one, and its "Pädiatrie" wording pulled paediatric laryngoscopes in (23.12.2026).
    items.retain(|m| !m.position_nr.starts_with("36."));

    Ok(items)
}

/// Pre-built search index: inverted keyword→items map + Aho-Corasick automaton.
pub struct MigelSearchIndex {
    /// Aho-Corasick automaton built from all keywords + truncated variants
    automaton: AhoCorasick,
    /// Maps automaton pattern ID → set of MigelItem indices
    pattern_items: Vec<Vec<usize>>,
    /// IDF weights: keyword → log(N/df) where N=total items, df=items containing keyword
    pub idf_weights: HashMap<String, f64>,
    /// Dimension-discriminated sibling groups (for size-aware routing).
    route_groups: Vec<RouteGroup>,
    /// item index → index into `route_groups` (only for items in a group).
    item_group: HashMap<usize, usize>,
}

/// Build an Aho-Corasick search index for fast candidate finding.
pub fn build_search_index(
    items: &[MigelItem],
) -> Result<MigelSearchIndex, Box<dyn std::error::Error>> {
    // Build inverted index: keyword → item indices
    let mut keyword_to_items: HashMap<String, Vec<usize>> = HashMap::new();
    for (i, item) in items.iter().enumerate() {
        for kw in &item.all_keywords {
            keyword_to_items.entry(kw.clone()).or_default().push(i);
        }
    }

    // Compute IDF weights: log(N / df) for each keyword, capped to prevent extremes
    // Keywords appearing in fewer items get higher weight (more discriminating)
    // Cap at 3.0 to prevent very rare keywords from dominating the score
    let n = items.len() as f64;
    let mut idf_weights: HashMap<String, f64> = HashMap::new();
    for (keyword, item_indices) in &keyword_to_items {
        let df = item_indices.len() as f64;
        let idf = (n / df).ln().max(0.1).min(5.0);
        idf_weights.insert(keyword.clone(), idf);
    }

    // Build pattern → item indices map, merging truncated variants
    // A pattern string can map to items from multiple keywords
    let mut pattern_to_items: HashMap<String, HashSet<usize>> = HashMap::new();

    for (keyword, item_indices) in &keyword_to_items {
        // Full keyword pattern
        pattern_to_items
            .entry(keyword.clone())
            .or_default()
            .extend(item_indices);

        // Truncated variant for fuzzy matching (>= 7 chars)
        if keyword.len() >= 7 {
            let trunc = keyword[..keyword.len() - 1].to_string();
            pattern_to_items
                .entry(trunc)
                .or_default()
                .extend(item_indices);
        }
    }

    // Convert to ordered vectors for AC automaton
    let mut patterns: Vec<String> = Vec::new();
    let mut pattern_items: Vec<Vec<usize>> = Vec::new();

    for (pattern, items_set) in pattern_to_items {
        patterns.push(pattern);
        pattern_items.push(items_set.into_iter().collect());
    }

    let automaton = AhoCorasick::builder()
        .start_kind(StartKind::Unanchored)
        .build(&patterns)?;

    let (route_groups, item_group) = build_route_groups(items);

    Ok(MigelSearchIndex {
        automaton,
        pattern_items,
        idf_weights,
        route_groups,
        item_group,
    })
}

/// Split text into words (split on non-alphanumeric characters).
fn split_words(text: &str) -> Vec<&str> {
    text.split(|c: char| !c.is_alphanumeric())
        .filter(|w| !w.is_empty())
        .collect()
}

/// Common German compound word components that can be extracted as prefixes.
/// Maps prefix → minimum remaining length (to prevent false splits).
const COMPOUND_PREFIXES: &[(&str, usize)] = &[
    ("blasen", 6),       // Blasenkatheter → blasen + katheter
    ("frauen", 6),       // Frauenkatheter → frauen + katheter
    ("verweil", 6),      // Verweilkatheter → verweil + katheter
    ("einmal", 6),       // Einmalblasenkatheter → einmal + blasenkatheter
    ("sicherheits", 5),  // Sicherheitskanüle → sicherheits + kanüle
    ("absaug", 6),       // Absaugkatheter → absaug + katheter
    ("infusions", 5),    // Infusionsschlauch → infusions + schlauch
    ("kompressions", 5), // Kompressionsbinde → kompressions + binde
    ("verbindungs", 5),  // Verbindungsschlauch → verbindungs + schlauch
    ("wund", 5),         // Wundverband → wund + verband
    ("augen", 6),        // Augenkompresse → augen + kompresse
    ("saug", 6),         // Saugkompresse → saug + kompresse
    ("ballon", 6),       // Ballonkatheter → ballon + katheter
    // Body-part orthosis compounds: German products name the body part as a
    // compound prefix (Knieschiene → knie + schiene), which the suffix path
    // does not catch. min-remainder 6 ("schiene"=7) prevents false splits.
    ("knie", 6),          // Knieschiene → knie + schiene
    ("ellenbogen", 6),    // Ellenbogenschiene → ellenbogen + schiene
    ("sprunggelenk", 6),  // Sprunggelenkorthese → sprunggelenk + orthese
    ("unterschenkel", 6), // Unterschenkelorthese → unterschenkel + orthese
    ("finger", 6),        // Fingerschiene → finger + schiene
    ("inkontinenz", 6),   // Inkontinenzeinlage → inkontinenz + einlage (all
                          // 'inkontinenz' compounds DB-wide are genuine products)
];

/// Try to decompose a German compound word into known prefix + remainder.
/// Returns the prefix if found and the remainder is long enough.
fn decompose_compound(word: &str) -> Option<(&str, &str)> {
    for &(prefix, min_rest) in COMPOUND_PREFIXES {
        if word.len() > prefix.len() + min_rest && word.starts_with(prefix) {
            return Some((prefix, &word[prefix.len()..]));
        }
    }
    None
}

/// Check if a keyword matches in the text at word level.
/// - `suffix`: if true, also matches as a suffix of a compound word
///   (e.g., "katheter" in "verweilkatheter"). Only for German.
/// - `fuzzy`: if true, also tries keyword truncated by 1 char (German plural/case).
///   Only for German.
/// FR/IT should use suffix=false, fuzzy=false to prevent cross-type matches
/// (e.g., "prothese" in "endoprothese" matching eye prosthesis).
fn word_match(text_words: &[&str], keyword: &str, suffix: bool, fuzzy: bool) -> bool {
    for word in text_words {
        // Exact word match
        if *word == keyword {
            return true;
        }
        // Suffix match in German compound words (keyword must be tail of compound)
        if suffix && word.len() > keyword.len() + 2 && word.ends_with(keyword) {
            return true;
        }
        // Compound prefix decomposition: check if word decomposes into
        // a known prefix + keyword remainder (e.g., "blasenkatheter" → "blasen" + "katheter")
        // The PREFIX must match the keyword, and the REMAINDER must also be a known
        // compound component (prevents false decomposition of arbitrary words)
        if suffix {
            if let Some((prefix, remainder)) = decompose_compound(word) {
                if prefix == keyword {
                    // Verify remainder is also a meaningful medical term (>= 6 chars)
                    if remainder.len() >= 6 {
                        return true;
                    }
                }
            }
        }
    }
    if fuzzy && keyword.len() >= 6 {
        let trunc = &keyword[..keyword.len() - 1];
        for word in text_words {
            if *word == trunc {
                return true;
            }
            if suffix && word.len() > trunc.len() + 2 && word.ends_with(trunc) {
                return true;
            }
        }
    }
    false
}

/// Compute keyword overlap score using word-level matching.
/// Returns (score, max_matched_keyword_len, matched_count, idf_score).
/// - score: length-weighted ratio (used for threshold decisions)
/// - idf_score: IDF-weighted ratio (used for ranking among passing candidates)
fn keyword_score(
    text_words: &[&str],
    keywords: &[String],
    suffix: bool,
    fuzzy: bool,
    idf: &HashMap<String, f64>,
) -> (f64, usize, usize, f64) {
    let total_len: f64 = keywords.iter().map(|k| k.len() as f64).sum();
    let total_idf: f64 = keywords
        .iter()
        .map(|k| {
            let idf_w = idf.get(k.as_str()).copied().unwrap_or(1.0);
            k.len() as f64 * idf_w
        })
        .sum();
    if total_len == 0.0 {
        return (0.0, 0, 0, 0.0);
    }
    let mut matched_len = 0.0;
    let mut matched_idf = 0.0;
    let mut max_matched_len = 0;
    let mut matched_count = 0;
    for kw in keywords {
        if word_match(text_words, kw, suffix, fuzzy) {
            let idf_w = idf.get(kw.as_str()).copied().unwrap_or(1.0);
            matched_len += kw.len() as f64;
            matched_idf += kw.len() as f64 * idf_w;
            matched_count += 1;
            if kw.len() > max_matched_len {
                max_matched_len = kw.len();
            }
        }
    }
    let score = matched_len / total_len;
    let idf_score = if total_idf > 0.0 {
        matched_idf / total_idf
    } else {
        0.0
    };
    (score, max_matched_len, matched_count, idf_score)
}

/// Product keyword patterns that indicate an interventional/surgical device
/// which should NOT match any MiGeL code. These are checked against the
/// combined DE+FR+IT text.
const UNIVERSAL_EXCLUSIONS: &[&[&str]] = &[
    // 01.01.2027 TIDI: drapes, sensor sheaths, mitts, hip protectors, Foley / peripheral / arterial
    // securement. Universal, not company scope: its PICC / midline fixations are pinned and outrank this.
    &["tidi products"],
    // Sterisets X-ray-detectable abdominal swabs (the Medline XRD precedent).
    &["swab abdominal xr"],
    // PRIM SPINAIR hip belt: an accessory of the spinal orthosis, no MiGeL position (13.11.2026).
    &["spinair hip belt"],
    // Bota "Ortho 515": no body region in any language (16.11.2026) — left unmatched.
    &["ortho", "515", "laboratoria bota"],
    // 16.11.2026: Franz Mensch "Gowns with elastic wrist band" (protective gowns) and
    // AbbVie "Hip Pack" (Duodopa pump pouch) -> 23.10.01 Rumpf via wrist / hip.
    &["gown"],
    &["hip pack"],
    // Ch. 22 audit, part 5 (16.11.2026): Aspen accessory kits, panels and pads on ch. 23 have no
    // position (the Mediroyal-hinge / SWASH precedent). Named tokens only — Aspen's replacement
    // panels already on 22.15.01 were deliberately left alone.
    &["replacement", "knee", "aspen medical products"],
    &["aspen tlso upgrade", "aspen medical products"],
    &["vista 464 tlso upgrade", "aspen medical products"],
    &["chest panel upgrade", "aspen medical products"],
    &["spk upgrade", "aspen medical products"],
    &["contour w/vista upgrade", "aspen medical products"],
    &["accy", "aspen medical products"],
    &["stop frame", "aspen medical products"],
    &["knee suspension wrap", "aspen medical products"],
    &["shoulder strap", "aspen medical products"],
    &["extension panel","tlso", "aspen medical products"],
    &["align orthosis replacement", "aspen medical products"],
    &["lso/tlso replacement", "aspen medical products"],
    &["spk replacement", "aspen medical products"],
    &["vista replacement", "aspen medical products"],
    // Span Link XcelTrax replacement liners (16.11.2026): accessory, no position.
    &["replacement liner", "span link"],
    // Orthobroker BraceID post-op knee replacement kit (16.11.2026): spare parts, no position.
    &["replacement kit", "orthobroker"],
    // BSN Actimove "Y-Tab for Sling Comfort" (17.11.2026): a sling accessory part, no position.
    &["y-tab", "bsn medical"],
    // MESI ABPI MD (16.11.2026): automated ankle-brachial-index measuring device, not an orthosis.
    &["ankle brachial"],
    // Microval hernia meshes (17.11.2026): "Synthetic permanent implant for abdominal wall
    // reinforcement", Class IIb implants, scored to 05.11.10 Leib-/Rumpf-Bandage.
    &["abdominal wall reinforcement"],
    // Denture cleansing tablets (17.11.2026, Corega / Fittydent / retail brands) -> 99.50.20.
    &["reinigungstabletten"], &["cleansing tablet"],
    // Ypsomed "ServoPen non-insulin" (17.11.2026): teriparatide / apomorphine pens on the insulin-pen position.
    &["non-insulin"],
    // Arion Swash perineum wipes and wash gloves (17.11.2026): not absorbent incontinence aids.
    &["swash perineum"],
    // Bard X-Force nephrostomy balloon dilation catheter (interventional) -> 29.01.01 Stoma.
    &["balloon dilation"],
    // Swisslastic VENOSAN stockings state no compression class or length -> cannot be coded.
    &["venosan medical compression stockings"],
    // Breg "Post Op T Scope Elbow Hnd Piece" (18.11.2026): accessory of the T Scope elbow brace.
    &["hnd piece", "breg"],
    // Catell "Finger More" finger oedema compression sleeves (18.11.2026) — no serial
    // finger-compression position, same call as the Mediroyal edema sleeves above.
    &["finger more", "catell"],
    // Bard StatLock Foley catheter securement device (adhesive anchor) — no MiGeL position; scored to 22.07.01 Hand-Orthese, 19.11.2026.
    &["statlock"],
    // SWASH hip-abduction system parts (pelvic bands, uprights, thigh cuffs, pads): only the
    // joint set is pinned to 22.05.02 (pins run before this list); the rest has no position.
    &["swash", "prim, s.a."],
    // Mediroyal spare knee hinges and a hip derotation strap kit: no MiGeL position (13.11.2026).
    &["rom hinge", "mediroyal"], &["double hinge", "mediroyal"], &["hip rotation", "mediroyal"],
    // TZMO "Matodrape" surgical drapes: fenced on 03.07.08 on 14.09.2026, the
    // Saugertasche row then hopped to 24.02.01.01 (BH "mit Tasche") — a surgical
    // drape is never MiGeL, so exclude at the source (16.09.2026).
    &["matodrape"],
    // Edwards ClearSight/Acumen "Non-Invasive Finger Cuff" (hemodynamic
    // monitoring): fenced per code it hops 23.20 -> 23.21 -> 22.06, so exclude
    // at the source (16.09.2026).
    &["finger cuff"],
    // Pierre Fabre "Dexyane MED Skin Moisture Barrier Dressing" (EMDN M9002 =
    // soothing creams): the bare "dressing" reached 35.07.01.10 Honig-Wundverband;
    // a barrier cream is never a MiGeL dressing and ch. 35 has dozens of
    // sibling positions to hop to, so source scope (21.09.2026).
    &["moisture barrier"],
    // ResMed "Air10 Tubing Elbow" (CPAP hose connector) -> 23.23.01
    // Ellenbogen-Orthese via "elbow"; a tubing elbow is never MiGeL (23.09.2026).
    &["tubing elbow"],
    &["nv elbow"], // ResMed non-vented mask elbow (F20), same homonym (24.09.2026)
    // VBM "Pelvic Sling" = emergency pelvic-fracture binder, not an orthosis
    // (-> 23.10.01 Rumpf-Orthesen); "pelvic"/"sling" reach hip, trunk and arm-
    // sling positions alike, so exclude at the source (08.10.2026).
    &["pelvic sling"],
    // 09.10.2026: Medline "Absorbent dressings XRD" = X-ray-detectable gauze
    // swabs (surgical, EMDN M02010502), had sat on 35.05.05.01 Superabsorber.
    &["dressings xrd"],
    // 15.10.2026: "HIP Cleaning Solution" = dental instrument cleaner, sixth
    // registrant on the bare "hip" (-> 23.10.01); catches the next distributor.
    &["hip cleaning"],
    // 16.10.2026: Breg Polar Care cryotherapy pads (EMDN cryo/thermotherapy)
    // rode "compression" + body region onto 17.15.03 / 23.04.01 / 23.25.01.
    &["cold compression pad"],
    // 19.10.2026: Franz Kalff "Dreiecktuch / Triangular Bandage" (first-aid
    // sling cloth, no MiGeL position) rode "bandage" onto 05.06.02 Hüft-
    // Kompressionsbandage; Novomed "Dressing Kits" (procedure sets, EMDN
    // M9099) onto 35.07.01.10 Honig-Wundverband. Ch. 05/35 offer many siblings
    // to hop to, so both are excluded at the source.
    &["dreiecktuch"],
    &["triangular bandage"],
    &["dressing kit"],
    // 20.10.2026: gynaecological cytology scrapers -> 22.12.01 Cervikalstütze;
    // latex finger cots (examination gloves) -> 23.20.01 Finger-Orthesen (bare
    // "finger cot" would take Bota's genuine DIGIFIX finger splints);
    // REH4MAT modular wheelchair posture systems (EMDN Y180939) -> 23.21.01.
    &["cervical scraper"],
    &["cytology brush"],
    // CIZETA France Veinalgic: adjustable wraps after sclerotherapy, no position (maintainer, 29.12.2026).
    &["veinalgic"],
    // medi posture shirt: a posture corrector, no MiGeL position.
    &["posture plus", "medi se & co"],
    &["urine specimen collection bag"],
    &["latex finger cot"],
    &["posturale kompressionsorthese"],
    // 21.10.2026: paraffin heat packs -> 23.25.01 Schulter-Orthesen (bare
    // "paraffin" would take impregnated paraffin gauze); ophthalmic irrigation /
    // aspiration cannulas -> 03.07.09.12 / 99.30.06.02; IVF "Patient Transfer
    // Pack" procedure kits -> 03.07.09.20 (the eleventh "transfer" homonym).
    &["paraffinkompresse"],
    &["cannula irrigation"],
    &["transfer pack"],
    // 22.10.2026: PINO moor / paraffin heat carriers -> 14.10.40 Füllung
    // Sauerstoff-Druckgasflaschen (via "Füllung").
    &["heat carrier"],
    // 23.10.2026: surgical instrument trays (Incipio "ROSA Hip CT Instrument
    // Tray" -> 23.10.01 via "hip"; Permedica's trays the day before).
    &["instrument tray"],
    // Bauerfeind b:joynz compression stockings in Kompressionsklasse 1 are not
    // a MiGeL Pflichtleistung (BAG ch. 17, same rule as the SIGVARIS layer);
    // the class-2 rows are pinned below.
    &["joynz", "ccl 1"],
    &["compression sock", "bauerfeind"],
    // Cedic "Compat Buddy" gastrostomy feeding-tube extension sets (EMDN A030403,
    // enteral nutrition) rode "gastrostomy" onto 29.01.01 Stoma (27.10.2026);
    // enteral feeding is reimbursed as Spezialnahrung, MiGeL has no position.
    // Blood-bag "Transfer Bag" (Terumo) and IVF embryo-transfer catheters
    // (Vitrolife, KITAZATO) on 03.07.09.20 Transfer-Set (03.11.2026).
    &["transfer bag"],
    &["embryo transfer"],
    // Venipuncture "Multiple Sample Blood Collection Needle" (Berpu, 06.11.2026)
    // on 21.03.05.01 Sicherheitslanzetten; Berpu's pen needles stay matched.
    &["blood collection needle"],
    // Contact-lens care solutions scored onto 25.01.01 Kontaktlinsen via the
    // Italian "lenti a contatto" (Omisan Amavita / Sun Store, 06.11.2026).
    &["kontaktlinsenlosung"],
    &["kontaktlinsenloesung"],
    &["cura delle lenti"],
    // Trulife "PressureCare" hospital positioning pads (heel protector, hip pad,
    // shoulder support) on ankle / trunk / shoulder orthoses (07.11.2026); Trulife
    // itself stays matchable (its Breastcare breast forms are MiGeL ch. 24).
    &["pressurecare"],
    &["infusion filter"],
    &["drop sensor"], &["drip sensor"],
    &["warm-kompresse"], &["warm kompresse"],
    &["vitrectomy"], &["finger protector"],
    &["babycontrol"],
    // Same SISS infant apnoea monitor filed as "SISS BABCONTROL" (sic), slipped past the token above; 19.11.2026.
    &["babcontrol"],
    // Safety pins (NOBAMED SICHERHEITSNADELN -> 03.07.09.12) and NOBASPLINT splint material (-> 23.22.01): no position; 19.11.2026.
    &["sicherheitsnadel"],
    &["nobasplint"],
    // Gastrostomy feeding tubes (Cardinal KANGAROO -> 29.01.01): enteral feeding is Spezialnahrung, not MiGeL —
    // generalises the 30.10. Cedic "feeding tube extension" decision; 19.11.2026.
    // Symmetric Designs wheelchair seating (Respira back supports via the back-support pin, 343) and Headmaster
    // collar accessories (pads, straps, anterior supports, TOT tubing); the collar itself is pinned. 20.11.2026.
    &["wheelchair accessories", "symmetric designs"],
    &["headmaster", "symmetric designs"],
    &["tot collar"],
    // Daily 23.11.2026: aneroid sphygmomanometers (Kirchner & Wilhelm, 15) -> 31.10.01 Cuff-Manometer; Pharma systems
    // Bact-HME breathing filters -> 23.23.01; Sunmedic VivereX NPWT dressings -> 35.07.01.12 honey dressing; B. Braun
    // Avitum TPN filling sets -> 03.07.09.20 (the sixteenth "transfer" homonym); Brownmed IMAK shin sleeves / arthritis
    // socks (no compression class) -> 17.15.03 arm code; Anita "Lymph drainage and compression garments" (serial, body
    // region not stated) -> 17.15.03 arm code, pending the Anita care decision.
    &["aneroid sphygmomanometer"],
    &["bact-hme"],
    &["npwt dressing"],
    &["filling sets and accessories for tpn"],
    &["shin sleeve", "brownmed"],
    &["arthritis socks", "brownmed"],
    &["lymph drainage and compression garments", "helbig"],
    // Allenspach PUR protective covers for its foam splints (accessory, EMDN medical cushions); without the pin they
    // scored to 17.30.15 Pelotte Schaumstoff. 24.11.2026.
    &["schutzh", "allenspach"],
    // Cardinal Health Kendall SCD / SmartFlow sequential compression for hospital DVT prophylaxis (sleeves, foot
    // cuffs, controller, tubing) -> 17.15.03 Arm-Kompressionsbandage nach Mass; its KENDALL alginates stay. 25.11.2026.
    &["smartflow"],
    &["compression sleeve", "cardinal health"],
    // 26.11.2026: TZMO Ambulex examination / protective gloves (-> 03.06.02.01 Infusionspumpe); BD Vacutainer blood
    // transfer device and B. Braun Cyto-Set chemotherapy infusion sets (the 03.07.09.20 / 99.30.06.02 watch codes);
    // InsuJet needle-free injector nozzles and adapters (-> 03.07.09.11 Sicherheits-Injektionskanüle, a wrong code;
    // held for a maintainer call); Meditrade non-sterile absorbent pads, gauze rolls and injection plasters, which
    // have no unsterile MiGeL position (they had scored to Superabsorber, steril / Sicherheits-Injektionskanüle).
    // Scoped to the Ambulex glove line: a bare "untersuchungshandschuh" also sits on TZMO's Matoset suture-removal /
    // catheter sets, which list gloves among their contents.
    &["ambulex", "handschuh"],
    &["blood transfer device"],
    &["cyto-set"],
    &["saugkompresse", "meditrade"],
    &["verbandmull", "meditrade"],
    &["injektionspflaster", "meditrade"],
    &["ersatz klettverschluss", "allenspach"],
    // 01.12.2026: Thysol "DermaPlast sensor patch" = adhesive over-patches for CGM sensors
    // (-> the 21.07.02 Sensoren magnet, 12) — a fixation patch, not a sensor.
    &["sensor patch"],
    // 01.12.2026: TZMO Matopat compresses "mit durch Röntgenstrahlung erkennbarem Faden"
    // = X-ray-detectable OR swabs (the Medline "dressings xrd" precedent of 09.10.).
    &["roentgenstrahl", "kompresse"],
    // 01.12.2026: Heinrich Caroli "HerniaCare" hernia trusses (Bruchbänder) had scored to
    // 05.08.06 Ellenbogen-Kompressionsbandage; MiGeL has no hernia-truss position.
    &["herniacare", "caroli"],
    // 03.12.2026: Perpedes insoles (Einlagen, EMDN Y061203) scored to 22.01.01 Hallux-Valgus-
    // Korrekturorthese / 05.20.04 -- MiGeL has no insole position. Dr. Paul Koch splinting material
    // (Cramer ladder splints, padded aluminium bars) and foam leg-elevation cushions (EMDN V080302)
    // scored to 99.01.01.0x Arm-Lagerungsschiene (the NOBASPLINT precedent). Cascade Designs "Icon
    // Back" wheelchair back systems and JUNIOR back cushions (EMDN medical-chair accessories) rode
    // the back-support pin to 05.14.01.
    &["einlage", "perpedes"],
    &["cramer", "paul koch"],
    &["aluminium-stab", "paul koch"],
    &["alu-schiene", "paul koch"],
    &["hochlagerungsschiene", "paul koch"],
    &["back support", "cascade designs"],
    // 03.12.2026: Thysol "CureTape Beauty" (cosmetic facial tape) and "CureTape Sensorpatch"
    // (CGM over-patches, the 01.12. "sensor patch" decision in its one-word spelling).
    &["curetape beauty"],
    &["sensorpatch"],
    // 04.12.2026: Chrisofix "Infusionsschiene" (IV arm board -> 99.30.06.02); Homed AG accessory
    // parts (replacement cushions, Gilet add-on pads) carry no position of their own.
    &["infusionsschiene"],
    &["armsling replacement", "homed ag"],
    &["gilet addition", "homed ag"],
    // 08.12.2026: Gima aneroid-sphygmomanometer cuffs (-> 30.02.01 Kiefermobilisator), Linde
    // liquid medical nitrogen (-> 14.10.50 Sauerstoff-Flüssiggas), Mangar transfer slide
    // (-> 03.07.09.20), Allmed non-sterile dressings (-> 35.07.01.10 Honig), X-ray-detectable
    // and unsterile absorbent Fuhrmann compresses and unsterile Fink & Walter wound / injection
    // plasters (no unsterile position; the Meditrade / Medline XRD precedents).
    &["sfigmo"],
    &["stickstoff"],
    &["transfer slide"],
    &["non-sterile", "allmed"],
    &["mit roentgenkontrast", "fuhrmann"],
    &["intestinalbeutel", "fuhrmann"],
    &["rollrandkompresse", "fuhrmann"],
    &["saugkompresse", "unsteril", "fuhrmann"],
    &["wundpflaster", "fink & walter"],
    &["injektionspflaster", "fink & walter"],
    // 09.12.2026: Ofa "Herzog sport compression" socks (no Swiss class, the
    // Bauerfeind sports-sock precedent); Rolyan arm-exercise devices; jejunostomy
    // tray (enteral, feeding-tube precedent); FemoStop femoral compression; Scholl
    // fungal-nail kit; Sissel knee roller; ophthalmic BSS eye lotion.
    &["herzog sport compression"],
    &["arm exercise", "performance health"],
    &["femostop"],
    &["nagelpilz"],
    &["fungal nail"],
    &["knee roller"],
    &["balanced salt solution"],
    // Nasal-rinse salt, CSF-drainage accessory, Vygon Nutrisafe2 sampling straws
    // (enteral; revisit with the 2027 edition, ch. 03.01 adds drawing straws).
    &["nasenspuelsalz"],
    &["csf-drainage"],
    &["gastric aspirator"],
    // 10.12.2026: VYGON neonatal hospital catheters / drains / regional-anaesthesia
    // fixation, nephrostomy kits, cervical biopsy punches, Theraband pulley, PARI
    // VORTEX holding chambers (no spacer position), hypoxia trainers, cosmetic O2.
    &["umbilical catheter"],
    &["trocar drain"],
    &["regional anaesthesia"],
    &["surfcath"],
    &["velcro", "vygon"],
    &["nephrostomy kit"],
    &["nephrostomy balloon"],
    &["biopsy punch"],
    &["shoulder pulley"],
    &["vortex", "pari gmbh"],
    &["hypoxcontrol"],
    &["beaute o2"],
    &["seldinger introducer"],
    &["conditioning solution"],
    &["haemodialysis tubing"],
    &["liegebaer"],
    &["stehgeraet"],
    // 12.12.2026: Drive Medical soft-foam mattresses (-> 17.05.01) and children's
    // walking frames, F&P humidifier sensor cartridge (21.07.02 magnet), B. Braun
    // drainage adapter, O2 flow meter, ewimed-type dressing set, PAVIS hernia pads,
    // Holthaus first-aid field dressings, Allenspach spare parts and calf sleeve
    // (no position), ASP / Rolyan therapy aids and padding.
    &["weichlagerungsmatratze"],
    &["kinder-gehhilfe"],
    &["sensor cartridge"],
    &["combifix adapter"],
    &["oxygen liter meter"],
    &["drainova", "verbandmaterial"],
    &["cuscinetto erniario"],
    &["verbandpaeckchen", "holthaus"],
    &["artroskin u", "allenspach"],
    &["extension strap", "allenspach"],
    &["ersatzvelcro", "allenspach"],
    &["ersatzpolster", "allenspach"],
    &["dexterity test", "asp global"],
    &["finger separator", "asp global"],
    &["finger hooks", "asp global"],
    &["finger cushion", "asp global"],
    &["gel padding", "asp global"],
    &["pulley", "asp global"],
    &["abduction ladder"],
    // 14.12.2026: Cardinal Health ECG monitoring electrodes with hydrogel (-> 35.05.09.01)
    &["electrode", "hydrogel", "monitoring"],
    // 15.12.2026: thermometer "flexible Spitze" (-> 15.10.01.01), cold-sore patch,
    // lubricant gel (-> catheter positions), swallowing gel (-> Dosierbox),
    // foam seat ring (-> Pelotte), orthodontic wax (-> Hand-Orthese)
    &["fieberthermometer"],
    &["cold sore"],
    &["herpesblaeschen"],
    &["k-y gleitgel"],
    &["schluckgel"],
    &["sitzring"],
    &["ortho wax"],
    // 16.12.2026
    &["oberarmbandage", "heinz schiebler"],
    &["pelottenbezuege", "teufel"],
    &["aufrollbare notfallschiene"],
    &["verbindungsschlauch", "extrudan"],
    &["verbindungsschlauch", "primed"],
    &["darmrohr"],
    &["pleurapunktion"],
    &["pleura-safe"],
    &["abdominal wundschaum"],
    &["transboard"],
    &["patient transfer"],
    &["transfer chair"],
    &["transfer cart"],
    &["transfer spike"],
    &["in line infant nebulizer"],
    &["protektoren", "suprima"],
    // 18.12.2026
    &["tcpo2"],
    &["fixierring sensor"],
    &["kopflaeuse"],
    &["head lice"],
    &["halstablette"],
    &["kinderwunsch"],
    &["nail hydrogel patch"],
    &["antidecubito"],
    &["wheelchair cushion"],
    &["transfer board"],
    &["fussentlastungsrollator"],
    &["flaschenhalter"],
    &["steri-strip"],
    &["wundverschlussstreifen"],
    &["wundverschluss-streifen"],
    &["polar ice", "brownmed"],
    &["eye pillow"],
    &["seal-tight"],
    &["compression", "glove", "brownmed"],
    &["arthritis thumb", "brownmed"],
    &["finger sleeve", "brownmed"],
    &["op-klebestreifen"],
    &["behaelter fuer spuel"],
    &["hautklammerentferner", "non-sterile"],
    &["medikamente-tassen"],
    &["absorbent floor mat"],
    &["absorbent mat"],
    &["non-steril", "curea"],
    &["festkantige gazebinde"],
    &["nosepad"],
    &["bandagehilfe", "softcompress"],
    &["sleepcompress"],
    // 23.12.2026: NOBAMED NOBACARE knee / thigh stockings, colour-coded by size = thrombosis
    // prophylaxis stockings (EMDN M030405), not a ch. 17 Pflichtleistung (the SIGVARIS rule).
    &["nobacare"],
    &["incontinence cover", "mobilex"],
    &["haltungstrainer"],
    &["saugkompresse", "non-sterile"],
    // 23.12.2026
    &["medical compression garments", "julius zorn"],
    &["genitalcompress"],
    &["pressure monitor", "julius zorn"],
    &["abc compression"],
    &["herniafix"],
    &["hammerzeh"],
    &["sportkompressionsstrumpf"],
    &["ordxray"],
    &["texart"],
    &["laparotom", "bastos viegas"],
    &["vaginal tampon"],
    &["tracheostomy swab"],
    &["covrel"],
    &["zillion"],
    &["solvaline"],
    &["sterile, wound dressing", "bastos viegas"],
    &["non-sterile, absorbent", "bastos viegas"],
    &["infusion set", "zarys"],
    &["extension tube", "zarys"],
    &["i.v. cannula"],
    &["cervical brush"],
    &["absorbent towel"],
    &["underpad", "zarys"],
    &["luer", "connector", "coloplast"],
    &["x-flow"],
    &["dorsoxpress verlaengerungs"],
    // 23.12.2026 (second run): percutaneous nephrostomy puncture sets, hospital dressing /
    // catheter packs, loose cotton wool, laparoscopy gas tubing, sleep-lab sensor cannulas.
    &["rocanephro"],
    &["nephrostomy set", "bs medical tech"],
    &["sterile packs/sets/kits", "bastos"],
    &["absorbent cotton", "kingphar"],
    &["gasinsufflation"],
    &["peripheral catheter kit"],
    &["sensor cannula"],
    // 25.12.2026: Link implants (its Stack finger splints are pinned), Ormed CPM devices other
    // than the shoulder, DJO cold therapy / stockings without class / pads / walker spare parts,
    // hospital IV sets, bags with absorbent pad, non-sterile superabsorbers.
    &["waldemar link"],
    &["artromot", "ormed gmbh"],
    &["cryo/cuff", "djo, llc"],
    &["ice and compression", "djo, llc"],
    &["coldform", "djo, llc"],
    &["dura soft", "djo, llc"],
    &["perform ice", "djo, llc"],
    &["shoulder ice", "djo, llc"],
    &["ice pad", "djo, llc"],
    &["venapure", "djo, llc"],
    &["a22 custom", "djo, llc"],
    &["ankle wrp", "djo, llc"],
    &["elbow pad", "djo, llc"],
    &["elbow guard", "djo, llc"],
    &["elbow protector", "djo, llc"],
    &["hip abduction pillow", "djo, llc"],
    &["cervical contour pillow", "djo, llc"],
    &["saunders clinical", "djo, llc"],
    &["undersleeve", "djo, llc"],
    &["weather cover", "djo, llc"],
    &["stabilisation strap", "djo, llc"],
    &["walker cover", "djo, llc"],
    &["walker replacement", "djo, llc"],
    &["walker retrofit", "djo, llc"],
    &["walker extension pad", "djo, llc"],
    &["procare walkers", "djo, llc"],
    &["electronic sensor", "efamed"],
    &["foot health products", "finger", "efamed"],
    &["fluid collectors", "medeco"],
    &["superabsorbent dressing - non", "medeco"],
    &["extension tube", "medeco"],
    &["exchange bag", "well lead"],
    &["kanuele, gebogen, stumpf", "yellow's medical"],
    &["infusion sets without needles"],
    &["rundstrick", "push ortho"],
    // 24.12.2026: medi states neither compression class nor length in the list (arm code otherwise).
    &["compression stockings", "medi se & co"],
    &["cloth electrodes"],
    &["neutral electrode"],
    &["smartcare"],
    &["hidro health"],
    &["strumentario chirurgico"],
    &["riutilizzabil"],
    &["accessori vari per letto"],
    &["ear cleaning"],
    &["seawater"],
    &["sea water"],
    &["intraocular lens"],
    &["ligasano"],
    &["utt infusion"],
    &["winged needle set"],
    &["clean connecting tube"],
    &["finger bandage", "winner medical"],
    &["finger tip", "dahlhausen"],
    &["action t", "atex"],
    &["barrier spray"],
    &["dermasilk"],
    &["compression", "catell"],
    &["zubehoer", "cegla"],
    &["verschiedene / various", "drive medical"],
    // Diabetic (protective) socks are not a medical compression Pflichtleistung.
    // SIGVARIS's "DIABETIC COMPRESSION SOCKS" (14 rows) rode "compression" onto
    // 17.15.03 Arm-Kompressionsbandage (wrong region) and, once fenced there,
    // hopped to 05.06.02 Hüft-Kompressionsbandage — so exclude at the source. The
    // ["diabetic","sock"] pair fires only on these (verified 14/14 corpus-wide,
    // 17.07.2026 golden-pin audit); genuine diabetic shoes/CGM/wound dressings
    // carry no "sock" and stay matchable.
    &["diabetic", "sock"],
    // PTA balloon dilatation catheters (interventional cardiology)
    &["pta", "balloon"],
    &["pta", "ballonnet"],
    &["pta", "palloncino"],
    // Stent delivery systems
    &["stent", "balloon"],
    &["stent", "expandable"],
    // Angiographic/diagnostic catheters
    &["angiograph", "catheter"],
    &["angiograph", "catetere"],
    // Ablation catheters
    &["ablation", "catheter"],
    &["ablation", "katheter"],
    // ERCP (endoscopy) catheters
    &["ercp"],
    // Mapping catheters (cardiac electrophysiology)
    &["mapping", "catheter"],
    // Guiding/launcher catheters (interventional)
    &["launcher"],
    &["guiding", "catheter"],
    // Ureteral catheters (specialty urology, not MiGeL patient devices)
    &["ureteral"],
    &["uretrale"],
    // Angiographic catheters
    &["angiokatheter"],
    &["angiodyn"],
    // Drainage catheter sets (surgical)
    &["malecot"],
    &["drainage", "catheter"],
    // Pushing/delivery catheters
    &["pushing", "catheter"],
    // Whistle tip catheters (urology specialty)
    &["whistle", "tip"],
    // Cone tip catheters
    &["cone", "tip", "catheter"],
    // Closure/endovascular catheters
    &["closurefast"],
    &["endovascular"],
    // Thermocouple catheters (cardiac ablation)
    &["thermocouple"],
    // Transjugular/renal specialty catheters
    &["transjugular"],
    // Cardiac navigation/mapping catheters (electrophysiology)
    &["navistar"],
    // Infusion warmers (not infusion sets)
    &["infusion", "warmer"],
    // Surgical gloves (not MiGeL patient devices)
    &["surgical", "gloves"],
    &["surgical", "glove"],
    // AGFA = radiography/imaging vendor only; never a MiGeL patient aid. The
    // `ortho`/`screen film` text otherwise collides with orthosis codes.
    &["agfa"],
    // CSF / neurosurgical drainage catheters (interventional, not patient aids).
    &["lumbar", "catheter"],
    &["ventricular", "catheter"],
    // Respironics CPAP/ventilation mask connectors: a "nebulizing/bronchoscopy
    // elbow" is a tube fitting on an oro-nasal mask, never a MiGeL device. The bare
    // word "elbow" otherwise hops across orthosis chapters (22/23) and "nebulizing"
    // collides with nebulizers (ch.14); the AND-pair pins it precisely.
    &["nebulizing", "elbow"],
    &["bronchoscopy", "elbow"],
    // Laboratory histology/microbiology staining reagents (Merck: Lugol's solution
    // for Gram staining, Lactophenol blue for staining fungi) are IVD lab solutions,
    // never a MiGeL blocker/irrigation solution. "staining" never denotes a MiGeL device.
    &["staining"],
    // --- Jul 2026 audit additions ---
    // Macom "Full Body Garment" post-liposuction suits: no Ganzkörper position
    // exists anywhere in MiGeL; the garment region routing would otherwise pull
    // them into 05.11 Leib-/Rumpf-Bandage. Region-specific garments unaffected.
    &["full body", "garment"],
    // OBA foam positioning aids ≠ 17.30.15 Pelotte (Schaumstoff homonym). OBA
    // itself stays unexcluded — it has genuine nebulizer matches.
    &["positionierungshilfe", "schaumstoff"],
    // Cervical/lumbar traction devices (Aspen ComforTrac): MiGeL has zero
    // traction positions; a chapter-scoped block would hop via the body-part
    // enrichment. ('extraction' bleed only touches surgical rows — harmless.)
    &["traction"],
    // Phlebotomy chairs ('Entnahmestuhl' shares the 'entnahme' compound
    // fragment with 03.07 Entnahmespike).
    &["entnahmestuhl"],
    // Reusable hot/cold gel compresses: genuine MiGeL 16.01 positions exist,
    // but the matcher has no ch.16 path today and the FR 'cheville' keyword
    // mis-routes them to 05.02. LIFT this exclusion if a 16.01 recall rule is
    // ever added.
    &["hot", "cold"],
    // Orthobroker LSO spare front panels ≠ 05.14 Lumbal-Bandage. The 'lumbo'
    // AND-term protects Aspen's 9 correct "COLLAR FRONT PANEL" rows.
    &["front panel", "lumbo"],
    // --- 22.07.2026 daily-diff FP sweep ---
    // Everyway "Incontinence EMS with Probe Electrode" (PR-series) is a pelvic-
    // floor electro-stimulation therapy device, not an absorbent aid; it hit
    // 15.01.03 on the bare "incontinence" token. "incontinence ems" is Everyway-
    // exclusive corpus-wide (9 rows). The surface KF-series ("Neurostimulation
    // electrode", no "incontinence"/"ems") keeps its genuine 09.02.01.02 match.
    &["incontinence ems"],
    // Catheter fixation holders (GERWING "Beinkatheterhalter", ATMOS) are leg
    // straps that secure a catheter, not the sterile Urin-Beinbeutel (15.14.05)
    // they hit on the "Bein" fragment. No self-application MiGeL bag/holder
    // position enumerates a bare catheter holder; "katheterhalter" corpus-wide
    // is only these non-MiGeL accessories (GERWING 4 + ATMOS 2).
    &["katheterhalter"],
    // --- 25.07.2026 daily-diff FP sweep ---
    // Intermittent (pneumatic) compression devices — ArjoHuntleigh/Arjo "Inter-
    // mittent Pressure Compression Limb Garment" — are motor-driven DVT-
    // prophylaxis pump sleeves, not the self-applied custom compression bandages
    // of MiGeL 17.15. They hit 17.15.03 (Arm) on "compression"+"garment".
    // "intermittent pressure compression" is Arjo-exclusive corpus-wide (15
    // rows); the pneumatic variant is 0 today but is by definition a DVT pump.
    &["intermittent pressure compression"],
    &["intermittent pneumatic compression"],
    // Scholl "Gel Toe/Finger Protector" (Gel Finger-/Zehenschutz) is an OTC gel
    // comfort cap, not a MiGeL finger orthosis; it hit 23.20.01 "Finger-Orthesen"
    // on "finger". "toe/finger protector" is corpus-unique (1 row). Scholl is NOT
    // company-excluded (they sell MiGeL compression stockings in some markets),
    // so this fences only the gel-protector class.
    &["toe/finger protector"],
    // --- 13.08.2026 daily-diff FP sweep (Mediroyal Nordic AB, +2016 rows) ---
    // Shoe insoles (Mediroyal "Thin Insole", "LOW/MOW Orthotic Wedge Insoles")
    // are not a MiGeL Pflichtleistung — orthopaedic Schuheinlagen are excluded
    // from MiGeL. They rode the insole->schuheinlage/einlage enrichment onto
    // 26.01.04 (Spezialschuhe) and the "orthotic" token onto 23.21 Hand-Orthesen.
    // "insole" is Mediroyal-exclusive in the matched corpus (19 rows); genuine
    // special shoes (Künzli) and German "Einlage" rows carry no English "insole".
    &["insole"],
    // Sport/thermal compression legwear ("Sport Compression Pants", "SRX Thermal
    // & Compression Pants") is not Pflichtleistung and, being legwear, hit the
    // ARM code 17.15.03 on the bare "compression" enrichment. "compression pants"
    // is Mediroyal-exclusive corpus-wide (10 rows); medical leg compression uses
    // German "nach Mass"/"garment" wording, never the English "compression pants".
    &["compression pants"],
    // Plantar-fasciitis compression socks ("Active/PF8 Plantar Fascia Compression
    // Sock") have no MiGeL position and rode "compression" onto 17.15.03 (Arm).
    // "plantar"+"fascia" is Mediroyal-exclusive corpus-wide (6 rows).
    &["plantar", "fascia"],
    // Finger edema (lymphoedema) compression sleeves ("Finger Sleeves for Edema")
    // are not finger ORTHOSES; they hit 23.20.01 on the "finger" token. No finger-
    // lymphoedema MiGeL path exists today (would be ch.17.15) — LIFT this if one is
    // added. "finger"+"edema" is Mediroyal-exclusive corpus-wide (8 rows).
    &["finger", "edema"],
    // Cold-therapy wrap ("SRX Ice Wrap") is not an elbow orthosis; it hit 23.23.01
    // on "wrap". The existing hot/cold gel-compress rule needs both "hot"+"cold";
    // an ice wrap carries neither. "ice wrap" is corpus-unique (1 row). LIFT with
    // the hot/cold rule if a ch.16 recall path is added.
    &["ice wrap"],
    // Disposable shoe covers / overshoes (Hubei Yazhi "Disposable shoe cover")
    // are hygiene PPE booties, not orthopaedic Spezialschuhe; they rode "shoe"
    // onto 26.01.04.01.1 (Spezialschuhe für Orthesen). "shoe cover" is corpus-
    // unique (2 rows); genuine special shoes (Künzli "Ortho Rehab") never use it.
    &["shoe cover"],
    // --- 18.08.2026 daily-diff FP sweep ---
    // Pharmaplast "Compression and support bandages" (Vendapress®) is a generic
    // cohesive/short-stretch elastic bandage carrying NO body region; it hit
    // 17.15.03 "Arm-Kompressionsbandage nach Mass, flachgestrickt" on the bare
    // "compression"+"bandage" tokens. Generic support bandages are not the custom
    // flat-knit arm-compression position. "compression and support" is Pharmaplast-
    // exclusive corpus-wide (3 rows); the maker's genuine "Absorbent pad" (Vilowond®
    // → 35.05.05 Superabsorber) is untouched, so the company is NOT fully excluded.
    // Genuine arm garments (Macom) say "garment", never "compression and support".
    // 23.12.2026, 2027 dry run: VYGON Nutrisafe2 stopcock and the jejunostomy placement tray
    // have no enteral position in either edition.
    &["nutrisafe2", "stopcock"],
    &["jejunostomy tray"],
    &["compression and support"],
    // 28.12.2026: Riester metpak pressure infusors -> the 99.30.06.02 watch code.
    &["pressure infusion device"],
    // Patient-transfer roll boards -> 03.07.09.20 (the transfer homonym again).
    &["rollboard"],
    // Emodial dialysis: catheter shower pouch and fistula clip strip, no MiGeL position.
    &["exit pocket", "emodial"],
    &["exit-pocket", "emodial"],
    &["diafix", "emodial"],
    // --- 29.12.2026 ---
    // Peritoneal-dialysis and IVF "transfer" homonyms, patient-transfer mattresses -> 03.07.09.20.
    &["pd transfer set"],
    &["trial transfer catheter"],
    &["transfer-matratze"],
    // Treatment couches and chairs -> 99.30.04.01 Behandlungs-Set.
    &["behandlungsliege"],
    &["behandlungsstuhl"],
    // Vitrectomy contact lens (Alcon Grieshaber); also a stop-word on the contact lens pin.
    &["surgical contact lens"],
    // Padded skin protectors (the Millet precedent) and forefoot cushions, no position.
    &["malleoli protector"],
    &["vorfusspolsterbinde"],
    // First-aid pressure dressing (the Holthaus Verbandpaeckchen precedent) -> 17.15.03.
    &["compression bandage", "ningbo tianbo"],
    // Flat-knit serial garments: ch. 17.15 is made-to-measure only (the Bellavar RTW precedent).
    &["varisan flat"],
    // Oessur knee-brace accessories.
    &["knee shield", "oessur"],
    &["knee buttress", "oessur"],
    // --- 30.12.2026 ---
    // McDavid sports compression sleeves and socks: no Swiss class (the Herzog / Bauerfeind precedent).
    &["compression sock", "united sports brands"],
    &["compression calf sleeve", "united sports brands"],
    &["compression arm sleeve", "united sports brands"],
    &["multi compression sleeve", "united sports brands"],
    &["multisports arm sleeve", "united sports brands"],
    // Pressure dressings after pacemaker / angiography procedures (the FemoStop precedent) -> 17.15.03.
    &["premofix"],
    // Non-sterile button cannulas have no position; leg-holder pad cover.
    &["unsterile einweg-knopfkan"],
    &["einweg-auflagekissen"],
    // Patient-transfer slide sheets and gloves -> 03.07.09.20, transfer sheet -> 35.05.05.
    &["tube slide sheet"],
    &["umbettungslaken"],
    // Orthoservice lumbar brace accessory.
    &["lumbar pad", "orthoservice"],
    // CAIR hospital IV lines, stopcocks and valves -> the 99.30.06.02 watch code. No company
    // scope: its enteral range fits ch. 03.01 of the 2027 edition.
    &["extension sets", "cair lgl"],
    &["valves", "cair lgl"],
    // --- 31.12.2026 ---
    // UROTECH / UROVISION nephrostomy catheters -> 29.01.01 Stoma (the optimed / Argon precedent);
    // no company scope, UROVISION also files bladder catheters.
    &["nephrostomy catheters and sets nel"],
    // Coloplast (Vortek, dilators, guidewires) and UROMED, maintainer decision 31.12.2026.
    &["nephrostomy", "coloplast"],
    &["nephrostomy", "uromed"],
    // Avanos BALLARD intensive-care suction -> 23.23.01 via "with Elbow".
    &["ballard*", "closed suction"],
    // AMT accessories of the MiniACE / MiniSPC / G-JET buttons; the rest of the range is enteral
    // and fits ch. 03.01 of the 2027 edition, so no company scope.
    &["miniace", "irrigation"],
    &["minispc", "drainage"],
    &["luer adapter with syringe"],
    // Crosstex dental X-ray sensor cushions (the 21.07.02 magnet) and barrier film.
    &["sensor slippers"],
    &["barrier film with finger lift"],
    // Dealfa (forni / Touchmed): X-ray swabs and laparotomy cloths (the Medline XRD precedent), round
    // swabs, cannula and scar dressings, unsterile absorbent dressing: no position.
    &["rx", "dealfa"],
    &["rundtupfer", "dealfa"],
    &["i.v. dressing", "dealfa"],
    &["chelo stop"],
    &["nicht klebende wundkompresse", "dealfa"],
    &["tricot-longuetten", "medical gaze"],
    // North Coast Medical: compression gloves and oedema finger sleeves without a class (the Brownmed /
    // Mediroyal precedent), splint-making parts (NOBASPLINT), therapy aids and padding (ASP Global).
    &["compression glove", "north coast medical"],
    &["finger sleeves", "north coast medical"],
    &["finger slings", "north coast medical"],
    &["base 2 ", "north coast medical"],
    &["finger separator", "north coast medical"],
    &["circumference gauge", "north coast medical"],
    &["elbow protector", "north coast medical"],
    // Variteks knee-high stockings state no compression class (the VENOSAN precedent).
    &["kompressionsstrumpf", "variteks"],
    // medi 2in1: neither region nor class in the row, had scored to the made-to-measure arm code.
    &["medi 2in1"],
];

/// Exclusions that only hold while the MiGeL has no enteral-nutrition block. The
/// 01.01.2027 edition rebuilds ch. 03.01 (feeding pumps, transnasal tubes, gastrostomy
/// tubes and buttons with extensions, EnFit / EnLock syringes and adapters, drawing
/// straws), so from the day it takes effect these rows may match (23.12.2026). The
/// gate is the XLSX itself: an edition with a `03.01.06` position lifts them.
const PRE_2027_ENTERAL_EXCLUSIONS: &[&[&str]] = &[
    // Cedic Compat Buddy extension sets (30.10.2026), Cardinal KANGAROO (19.11.2026).
    &["feeding tube extension"],
    &["feeding tube"],
    // VYGON Nutrisafe2 enteral connectors, sampling straws (09.–10.12.2026).
    &["nutrisafe2"],
    // Degania gastrostomy tubes and buttons, Danumed extension sets (18.12.2026).
    &["gastrostomy"],
    // Applied Medical Technology balloon gastrostomy tubes and stoma gauge (31.12.2026).
    &["balloon g-tube"],
    &["balloon stoma measurement device"],
];

/// True if the edition has the enteral-nutrition block of 01.01.2027 (ch. 03.01.06 Gastrosonde).
fn has_enteral_block(migel_items: &[MigelItem]) -> bool {
    migel_items.iter().any(|m| m.position_nr.starts_with("03.01.06"))
}

/// Check if a product is universally excluded from all MiGeL matching.
fn is_universally_excluded(combined_text: &str, migel_items: &[MigelItem]) -> bool {
    for pattern in UNIVERSAL_EXCLUSIONS {
        if pattern.iter().all(|kw| combined_text.contains(kw)) {
            return true;
        }
    }
    for pattern in PRE_2027_ENTERAL_EXCLUSIONS {
        if pattern.iter().all(|kw| combined_text.contains(kw)) && !has_enteral_block(migel_items) {
            return true;
        }
    }
    false
}

/// Check if a product is excluded from matching a specific MiGeL item.
fn is_excluded_by_negative_keywords(combined_text: &str, migel_code: &str) -> bool {
    for &(code_prefix, exclusion_kw) in NEGATIVE_KEYWORDS {
        if migel_code.starts_with(code_prefix) && combined_text.contains(exclusion_kw) {
            return true;
        }
    }
    false
}

/// Accessory stop-list for the Respironics home-ventilator forced matches:
/// circuits, tubing, humidifiers, stands etc. are accessories, not the
/// rentable 14.12.02 base unit.
const VENT_ACCESSORY_STOPS: &[&str] = &[
    "cable",
    "case",
    "bag",
    "stand",
    "battery",
    "mount",
    "power supply",
    "nurse call",
    "adapter",
    "adaptor",
    "circ",
    "tubing",
    "humidifier",
    "accessor",
    "filter",
    "mask",
    "cover",
    "interface", // "Trilogy Oximetry Interface Kit" ≠ rentable ventilator base unit
    "travel kit",
];

/// Accessory stop-list for the Respironics PAP (CPAP/BiPAP) forced matches.
/// Must cover the same accessory classes as the ventilator list: a row vetoed
/// by a specific rule (e.g. "bipap a40" + circuit) falls through to the later
/// bare-"bipap" rule, so the stop tokens have to hold there too. "circ" covers
/// circuit/circuits and the abbreviated "Disp Circ".
const PAP_ACCESSORY_STOPS: &[&str] = &[
    "cable",
    "cord",
    "stand",
    "battery",
    "modem",
    "wi-fi",
    "wifi",
    "case",
    "serial",
    "spo2",
    "link",
    "circ",
    "tubing",
    "humidifier",
    "accessor",
    "filter",
    "mask",
    "cover",     // "DreamStation Flow Generator Cover" ≠ rentable CPAP base unit
    "interface", // symmetry with the ventilator list; interface kits are accessories
    "travel kit", // "DreamStation Travel Kit, 65W P/S" (AU/IN/EU) ≠ base unit; bare
    // "travel" avoided (the DreamStation Go travel CPAP is a genuine base unit)
];

/// Curated recall rules: (all_of, none_of, position_nr).
/// If a product's RAW combined text (pre-enrichment, normalized + lowercased,
/// including the company name) contains every `all_of` substring and none of
/// the `none_of` substrings, the row is pinned directly to `position_nr`,
/// bypassing keyword scoring. First matching rule wins, so order matters
/// (e.g. "bipap a30/a40" ventilators before the bare "bipap" PAP rule).
///
/// This is the recall-side counterpart of UNIVERSAL_EXCLUSIONS: use it for
/// verified brand/category-exclusive tokens where the heuristic scorer cannot
/// reach the correct position — either because the MiGeL Bezeichnung is too
/// verbose (score dilution: "Krücken für Erwachsene, ergonomischer Griff"
/// leaves any single matched keyword under the 0.5 threshold) or because IDF
/// ranking would drift to a sibling code. Every trigger below was verified
/// against the full UDI corpus to hit only the intended rows.
const FORCED_MATCHES: &[(&[&str], &[&str], &str)] = &[
    // --- 31.12.2026: Variteks, serial supports and orthoses off the ch. 23 Massorthesen codes
    // (readings from the trade names, ch. 22 audit policy).
    (&["handgelenkorthese mit schiene", "variteks"], &[], "22.07.01.00.1"),
    (&["handgelenkschiene mit daumenfassung", "variteks"], &[], "22.07.01.00.1"),
    (&["daumenorthese", "variteks"], &[], "22.07.01.00.1"),
    (&["handgelenkgurt", "variteks"], &[], "05.07.10.00.1"),
    (&["dreieckspelotte", "variteks"], &[], "05.14.02.00.1"),
    (&["schwangerschaftsstuetze", "variteks"], &[], "05.14.05.00.1"),
    (&["lumbosakralorthese", "variteks"], &[], "05.14.01.00.1"),
    (&["rippenstuetzgurt", "variteks"], &[], "05.13.02.00.1"),
    (&["philadelphia-halsorthese", "variteks"], &[], "22.12.02.00.1"),
    (&["sprunggelenkbandage mit spiralstaeben", "variteks"], &[], "22.02.02.00.1"),
    (&["sprunggelenkorthese mit flexiblen schienen", "variteks"], &[], "22.02.02.00.1"),
    (&["sprunggelenkbandage", "variteks"], &[], "05.02.10.00.1"),
    (&["knoechelbandage", "variteks"], &[], "05.02.10.00.1"),
    (&["kniebandage mit flexiblen schienen", "variteks"], &[], "05.04.13.00.1"),
    (&["kniebandage zur kreuzbandstuetzung", "variteks"], &[], "05.04.13.00.1"),
    (&["offene kniebandage", "variteks"], &[], "05.04.12.00.1"),
    (&["kniebandage", "variteks"], &[], "05.04.10.00.1"),
    (&["knieorthese", "variteks"], &[], "22.04.01.00.1"),
    (&["kniestabilisierungsorthese", "variteks"], &[], "22.04.01.00.1"),
    (&["ringsplint", "variteks"], &[], "22.06.01.00.1"),
    (&["tennisellbogenbandage", "variteks"], &[], "22.08.06.00.1"),
    (&["ellbogenbandage mit silikon", "variteks"], &[], "05.08.07.00.1"),
    (&["ellbogenbandage", "variteks"], &[], "05.08.05.00.1"),
    (&["velpau", "variteks"], &[], "22.09.01.00.1"),
    (&["schulterbandage", "variteks"], &[], "05.09.05.00.1"),
    // North Coast Medical (Norco / Comfort Cool), likewise.
    (&["buddy strap", "north coast medical"], &[], "22.06.01.00.1"),
    (&["finger spring orthotic", "north coast medical"], &[], "22.06.05.00.1"),
    (&["pip spring extension", "north coast medical"], &[], "22.06.05.00.1"),
    (&["finger extension tube", "north coast medical"], &[], "22.06.03.00.1"),
    (&["thumb cmc abduction orthosis", "north coast medical"], &[], "22.07.01.00.1"),
    (&["open elbow support", "north coast medical"], &[], "05.08.05.00.1"),
    (&["progress elbow", "north coast medical"], &[], "22.08.03.00.1"),
    // 31.12.2026, second pass (constructions per dealer pages): wrist and thumb braces with stays,
    // neoprene CMC wraps without a stay, turnbuckle mobilisers, spring PIP splints.
    (&["dema grip", "north coast medical"], &[], "35.01.08.01.1"),
    (&["dema wrap", "north coast medical"], &[], "35.01.07.20.1"),
    (&["d-ring", "wrist", "north coast medical"], &[], "22.07.01.00.1"),
    (&["gladiator", "north coast medical"], &[], "22.07.01.00.1"),
    (&["ulnar/dorsal wrist", "north coast medical"], &[], "22.07.01.00.1"),
    (&["thumb spica", "north coast medical"], &[], "22.07.01.00.1"),
    (&["ulnar drift support", "north coast medical"], &[], "22.07.01.00.1"),
    (&["cmc restriction", "north coast medical"], &[], "05.07.01.00.1"),
    (&["ulnar booster", "north coast medical"], &[], "05.07.11.00.1"),
    (&["long wrist wrap", "north coast medical"], &[], "05.07.10.00.1"),
    (&["short wrist wrap", "north coast medical"], &[], "05.07.10.00.1"),
    (&["wide wrist wrap", "north coast medical"], &[], "05.07.10.00.1"),
    (&["pip extension orthotic", "north coast medical"], &[], "22.06.05.00.1"),
    (&["ultra-ortho", "north coast medical"], &[], "22.07.03.00.1"),
    (&["elbow component", "north coast medical"], &[], "22.08.05.00.1"),
    (&["hand component", "north coast medical"], &[], "22.07.05.00.1"),
    (&["wrist", "turnbuckle", "north coast medical"], &[], "22.07.05.00.1"),
    (&["ulnar nerve elbow", "north coast medical"], &[], "22.08.03.00.1"),
    (&["splitter", "north coast medical"], &[], "99.50.20.00.1"),
    // Single rows: medi and Orthoservice arm slings.
    (&["^medi shoulder sling", "medi se & co"], &[], "22.09.01.00.1"),
    (&["sling up2", "orthoservice"], &[], "05.10.01.00.1"),
    (&["sling-up", "orthoservice"], &[], "05.10.01.00.1"),
    // Dealfa (forni / Touchmed dressings; the Meditrade / Fuhrmann / Fink & Walter / Zhende precedents).
    // The size is picked by route_dimension; "rx" = X-ray thread, excluded.
    (&["fixiervlies", "dealfa"], &[], "35.01.09.30.1"),
    (&["schlinggaze", "dealfa"], &[], "35.01.06.01.1"),
    (&["gaze-faltkompresse", "dealfa"], &["rx"], "35.01.01.20.1"),
    (&["gazekompresse", "unsteril", "dealfa"], &["rx"], "35.01.01.20.1"),
    (&["gazekompresse", "steril", "dealfa"], &["rx"], "35.01.01.01.1"),
    (&["vlieskompresse", "dealfa"], &["steril", "rx"], "35.01.01.20.1"),
    (&["pe-pflaster", "dealfa"], &[], "35.01.10.10.1"),
    (&["pore +pad", "dealfa"], &[], "35.01.10.10.1"),
    (&["hydrocolloidverband", "dealfa"], &[], "35.05.02.01.1"),
    (&["polyurethanschaumverband", "dealfa"], &[], "35.05.03.01.1"),
    // --- 30.12.2026: United Sports Brands (McDavid / Shock Doctor), serial sports supports off the
    // ch. 23 Massorthesen codes; the device name carries the construction (readings).
    (&["knee strap patella", "united sports brands"], &[], "22.04.10.00.1"),
    (&["knee", "hinge", "united sports brands"], &[], "22.04.01.00.1"),
    (&["bio-logix knee brace", "united sports brands"], &[], "22.04.01.00.1"),
    (&["knee", "stays", "united sports brands"], &[], "05.04.13.00.1"),
    (&["knee", "open patella", "united sports brands"], &[], "05.04.12.00.1"),
    (&["knee", "gel buttress", "united sports brands"], &[], "05.04.12.00.1"),
    (&["knee", "united sports brands"], &[], "05.04.10.00.1"),
    (&["ankle", "gel but", "united sports brands"], &[], "05.02.12.00.1"),
    (&["ankle support mesh", "united sports brands"], &[], "05.02.13.00.1"),
    (&["ankle support w/ figure 8", "united sports brands"], &[], "05.02.13.00.1"),
    (&["ankle slv 4 way", "united sports brands"], &[], "05.02.13.00.1"),
    (&["ankle sleeve", "united sports brands"], &[], "05.02.10.00.1"),
    (&["ankle", "united sports brands"], &[], "22.02.02.00.1"),
    (&["elbow strap", "united sports brands"], &[], "22.08.06.00.1"),
    (&["tennis elbow support strap", "united sports brands"], &[], "22.08.06.00.1"),
    (&["elbow", "gel buttress", "united sports brands"], &[], "05.08.07.00.1"),
    (&["elbow support w/ strap", "united sports brands"], &[], "05.08.08.00.1"),
    (&["elbow", "united sports brands"], &[], "05.08.05.00.1"),
    (&["shoulder", "united sports brands"], &[], "05.09.05.00.1"),
    (&["wrist sleeve adj", "united sports brands"], &[], "05.07.10.00.1"),
    (&["wrist wrap adj", "united sports brands"], &[], "05.07.10.00.1"),
    (&["back compression knit support", "united sports brands"], &[], "05.14.01.00.1"),
    // Meditex "URIEL" serial supports off ch. 23 (readings from the trade names).
    (&["hallux valgus", "meditex group"], &[], "22.01.01.00.1"),
    (&["ankle bandage", "meditex group"], &[], "05.02.10.00.1"),
    (&["ankle support", "meditex group"], &[], "05.02.10.00.1"),
    (&["hinged and mechanical knee braces", "meditex group"], &[], "22.04.01.00.1"),
    (&["knee supports and sleeves", "meditex group"], &[], "05.04.10.00.1"),
    (&["uriel® finger splint", "meditex group"], &[], "22.06.03.00.1"),
    (&["uriel® thumb support", "meditex group"], &[], "05.07.01.00.1"),
    (&["uriel® wrist & thumb splint", "meditex group"], &[], "22.07.01.00.1"),
    (&["uriel® wrist splint", "meditex group"], &[], "22.07.01.00.1"),
    (&["tennis elbow strap", "meditex group"], &[], "22.08.06.00.1"),
    (&["clavicle support", "meditex group"], &[], "22.09.05.00.1"),
    // Orthoservice paediatric "ORTHO 14" line: only the article number tells the products apart
    // (descriptions in the details DB). 14-810 "shower for lower leg and foot" is left open.
    (&["ortho 14-100", "orthoservice"], &[], "22.12.01.00.1"),
    (&["ortho 14-105", "orthoservice"], &[], "22.12.02.00.1"),
    (&["ortho 14-305", "orthoservice"], &[], "22.09.01.00.1"),
    (&["ortho 14-310", "orthoservice"], &[], "05.10.01.00.1"),
    (&["ortho 14-315", "orthoservice"], &[], "22.09.05.00.1"),
    (&["ortho 14-500", "orthoservice"], &[], "22.07.01.00.1"),
    (&["ortho 14-502", "orthoservice"], &[], "22.07.01.00.1"),
    (&["ortho 14-700", "orthoservice"], &[], "22.04.03.00.1"),
    (&["ortho 14-800", "orthoservice"], &[], "22.02.01.00.1"),
    (&["ortho 14-805", "orthoservice"], &[], "22.02.04.00.1"),
    // Orthoservice AG (Ro+Ten), anchored on the trade name; SAT line and
    // accessories are in src/detail_rules.txt (approved plan 31.12.2026)
    (&["^litecross93", "orthoservice"], &[], "22.14.02.00.1"),
    (&["^lumbosafe", "orthoservice"], &[], "22.14.02.00.1"),
    (&["^lumbofast forte", "orthoservice"], &[], "22.14.02.00.1"),
    (&["^carbonlite92", "orthoservice"], &[], "22.15.01.00.1"),
    (&["^litecross92", "orthoservice"], &[], "22.15.01.00.1"),
    (&["^spinalplus", "orthoservice"], &[], "22.15.01.00.1"),
    (&["^carbonlite9", "orthoservice"], &[], "22.14.01.00.1"),
    (&["^criss-cross7", "orthoservice"], &[], "22.14.01.00.1"),
    (&["^easyco", "orthoservice"], &[], "22.14.01.00.1"),
    (&["^linear7", "orthoservice"], &[], "22.14.01.00.1"),
    (&["^linearplus7", "orthoservice"], &[], "22.14.01.00.1"),
    (&["^litecross9", "orthoservice"], &[], "22.14.01.00.1"),
    (&["^lumbofast (size", "orthoservice"], &[], "22.14.01.00.1"),
    (&["^lumbofit7", "orthoservice"], &[], "22.14.01.00.1"),
    (&["^symplus", "orthoservice"], &[], "22.11.01.00.1"),
    (&["^cervistable", "orthoservice"], &[], "22.12.02.00.1"),
    (&["^cervistrong", "orthoservice"], &[], "22.12.02.00.1"),
    (&["^cervilight", "orthoservice"], &[], "22.12.01.00.1"),
    (&["^e-stab", "orthoservice"], &[], "22.13.02.00.1"),
    (&["^iper35", "orthoservice"], &[], "22.13.02.00.1"),
    (&["^modular plus", "orthoservice"], &[], "22.13.02.00.1"),
    (&["^nhyco", "orthoservice"], &[], "22.13.02.00.1"),
    (&["^stabil-t", "orthoservice"], &[], "22.13.02.00.1"),
    (&["^stax", "orthoservice"], &[], "22.06.03.00.1"),
    (&["^rizostab", "orthoservice"], &[], "22.07.01.00.1"),
    (&["^carpo41", "orthoservice"], &[], "22.07.01.00.1"),
    (&["^manulite", "orthoservice"], &[], "22.07.01.00.1"),
    (&["^plustyle 500", "orthoservice"], &[], "22.07.01.00.1"),
    (&["^plustyle 501", "orthoservice"], &[], "22.07.01.00.1"),
    (&["^polfit", "orthoservice"], &[], "22.07.01.00.1"),
    (&["^manu-s19", "orthoservice"], &[], "05.07.10.00.1"),
    (&["^manulastik", "orthoservice"], &[], "05.07.10.00.1"),
    (&["^elbo", "orthoservice"], &[], "22.08.04.00.1"),
    (&["^epi-s32", "orthoservice"], &[], "05.08.05.00.1"),
    (&["^epifit32", "orthoservice"], &[], "05.08.05.00.1"),
    (&["^epilastik", "orthoservice"], &[], "05.08.05.00.1"),
    (&["^epi020", "orthoservice"], &[], "22.08.06.00.1"),
    (&["^epifeel", "orthoservice"], &[], "22.08.06.00.1"),
    (&["^acromion", "orthoservice"], &[], "22.09.02.00.1"),
    (&["^shouldercross", "orthoservice"], &[], "22.09.02.00.1"),
    (&["^extra-s", "orthoservice"], &[], "22.09.01.00.1"),
    (&["^plustyle 305", "orthoservice"], &[], "22.09.01.00.1"),
    (&["^shouldfix", "orthoservice"], &[], "22.09.01.00.1"),
    (&["^plustyle 300", "orthoservice"], &[], "22.09.03.00.1"),
    (&["^top 4-s", "orthoservice"], &[], "22.09.03.00.1"),
    (&["^top ii-s", "orthoservice"], &[], "22.09.03.00.1"),
    (&["^top iii-s", "orthoservice"], &[], "22.09.03.00.1"),
    (&["^top-s", "orthoservice"], &[], "22.09.03.00.1"),
    (&["^havar", "orthoservice"], &[], "22.01.01.00.1"),
    (&["^stepper", "orthoservice"], &[], "26.01.04.02.1"),
    (&["^affix", "orthoservice"], &[], "22.03.05.00.1"),
    (&["^afo ", "orthoservice"], &[], "22.03.05.00.1"),
    (&["^carbon afo", "orthoservice"], &[], "22.03.05.00.1"),
    (&["^ortho 14-810", "orthoservice"], &[], "22.03.05.00.1"),
    (&["^airstrong", "orthoservice"], &[], "22.02.01.00.1"),
    (&["^malleostrong", "orthoservice"], &[], "22.02.01.00.1"),
    (&["^plustyle 800", "orthoservice"], &[], "22.02.01.00.1"),
    (&["^malleorapid", "orthoservice"], &[], "22.02.02.00.1"),
    (&["^osc active", "orthoservice"], &[], "22.02.02.00.1"),
    (&["^malleofit 81", "orthoservice"], &[], "05.02.13.00.1"),
    (&["^malleo-s37", "orthoservice"], &[], "05.02.10.00.1"),
    (&["^malleofit 37", "orthoservice"], &[], "05.02.10.00.1"),
    (&["^malleolastik", "orthoservice"], &[], "05.02.10.00.1"),
    (&["^genufit 08", "orthoservice"], &[], "05.04.13.00.1"),
    (&["^genufit 16", "orthoservice"], &[], "05.04.13.00.1"),
    (&["^genufit 04", "orthoservice"], &[], "05.04.12.00.1"),
    (&["^genufit 63", "orthoservice"], &[], "05.04.12.00.1"),
    (&["^genulastik", "orthoservice"], &[], "05.04.12.00.1"),
    (&["^genu-s60", "orthoservice"], &[], "05.04.10.00.1"),
    (&["^genufit 60", "orthoservice"], &[], "05.04.10.00.1"),
    (&["^genufit 15", "orthoservice"], &[], "22.04.01.00.1"),
    (&["^activum", "orthoservice"], &[], "22.04.02.00.1"),
    (&["^genufeel oa", "orthoservice"], &[], "22.04.02.00.1"),
    (&["^genufit 2", "orthoservice"], &[], "22.04.02.00.1"),
    (&["^genufit 30", "orthoservice"], &[], "22.04.02.00.1"),
    (&["^genufit 50", "orthoservice"], &[], "22.04.02.00.1"),
    (&["^koa", "orthoservice"], &[], "22.04.02.00.1"),
    (&["^ortho-a", "orthoservice"], &[], "22.04.02.00.1"),
    (&["^pluspoint", "orthoservice"], &[], "22.04.02.00.1"),
    (&["^go up", "orthoservice"], &[], "22.04.04.00.1"),
    (&["^regain", "orthoservice"], &[], "22.04.04.00.1"),
    (&["^hipocross", "orthoservice"], &[], "22.05.02.00.1"),
    (&["^hipolite", "orthoservice"], &[], "22.05.02.00.1"),
    (&["^hipomove", "orthoservice"], &[], "22.05.02.00.1"),
    (&["^stabilite", "orthoservice"], &[], "10.01.01.00.1"),
    (&["^genuskill 2", "orthoservice"], &[], "22.04.02.00.1"),
    (&["^genupolar", "orthoservice"], &[], "22.04.02.00.1"),
    (&["^genuskill 15", "orthoservice"], &[], "22.04.01.00.1"),
    (&["^genuskill15", "orthoservice"], &[], "22.04.01.00.1"),
    (&["^genuskill2", "orthoservice"], &[], "22.04.02.00.1"),
    (&["^genuskill08", "orthoservice"], &[], "05.04.13.00.1"),
    (&["^genuskill16", "orthoservice"], &[], "05.04.13.00.1"),
    (&["^genu416", "orthoservice"], &[], "05.04.13.00.1"),
    (&["^object10", "orthoservice"], &[], "05.04.13.00.1"),
    (&["^genuskill04", "orthoservice"], &[], "05.04.12.00.1"),
    (&["^genuskill63", "orthoservice"], &[], "05.04.12.00.1"),
    (&["^genuskill60", "orthoservice"], &[], "05.04.10.00.1"),
    (&["^immok", "orthoservice"], &[], "22.04.03.00.1"),
    (&["^malleoskill 37", "orthoservice"], &[], "05.02.10.00.1"),
    (&["^malleoskill81", "orthoservice"], &[], "05.02.13.00.1"),
    (&["^malleolite", "orthoservice"], &[], "05.02.13.00.1"),
    (&["^malleofeel", "orthoservice"], &[], "22.02.01.00.1"),
    (&["^equal400", "orthoservice"], &[], "22.02.04.00.1"),
    (&["^hallus valgus", "orthoservice"], &[], "22.01.01.00.1"),
    (&["^episkill", "orthoservice"], &[], "05.08.05.00.1"),
    (&["^epi320", "orthoservice"], &[], "22.08.06.00.1"),
    (&["^lumbopull", "orthoservice"], &[], "22.14.01.00.1"),
    (&["^lumboskill", "orthoservice"], &[], "22.14.01.00.1"),
    (&["^spinal plus", "orthoservice"], &[], "22.15.01.00.1"),
    (&["^taylor ii", "orthoservice"], &[], "22.15.01.00.1"),
    (&["^flex-b", "orthoservice"], &[], "22.15.01.00.1"),
    (&["^minerva", "orthoservice"], &[], "22.12.02.00.1"),
    (&["^octofix", "orthoservice"], &[], "22.09.05.00.1"),
    (&["^omoplus", "orthoservice"], &[], "22.09.03.00.1"),
    (&["^rizolite", "orthoservice"], &[], "22.07.01.00.1"),
    (&["^unicarpo19", "orthoservice"], &[], "22.07.01.00.1"),
    (&["^unicarpo21", "orthoservice"], &[], "22.07.01.00.1"),
    (&["^w-fix", "orthoservice"], &[], "22.07.01.00.1"),
    (&["^2-fix", "orthoservice"], &[], "22.06.03.00.1"),
    (&["^four-fix", "orthoservice"], &[], "22.06.03.00.1"),
    // Orthobroker: only the two XXS sizes; the other thumb spicas stay unmatched (16.11.2026).
    (&["thumb spica splint-xxs", "orthobroker"], &[], "22.07.01.00.1"),
    // Basko ostomy support belts (the Caroli / Ruthner / PAVIS precedent).
    (&["stomacare-bandage", "basko healthcare"], &[], "29.01.01.00.1"),
    // Darco closed healing shoe (Verbandschuh), not an orthosis shoe.
    (&["allround shoe", "darco"], &[], "26.01.04.02.1"),
    // Sterile button cannulas (the Yellow's precedent); the non-sterile ones are excluded.
    (&["^sterile einweg-knopfkan", "pemax"], &[], "99.31.03.01.1"),
    // TENS device, not the electrode (the TensCare precedent).
    (&["transcutaneous electrical nerve stimulators", "andon health"], &[], "09.02.01.01.1"),
    // Sterile non-adherent absorbent dressing (the Kingphar precedent).
    (&["sterile non-adherent dressing", "suzhou vicon"], &[], "35.01.04.01.1"),
    // 25.12.2026 DJO, LLC (Aircast / DonJoy / ProCare / Exos / Compex): product group sits in the modelName.
    (&["dr. comfort", "djo, llc"], &[], "26.01.04.01.1"),
    (&["off-loading diabetic", "djo, llc"], &[], "26.01.04.02.1"),
    (&["accessories to tens and nmes", "djo, llc"], &[], "09.02.01.03.1"),
    (&["chattanooga cefar tens", "djo france"], &[], "09.02.01.01.1"),
    (&["knee splint", "djo, llc"], &[], "22.04.03.00.1"),
    (&["artrocare pro3", "djo, llc"], &[], "22.04.02.00.1"),
    (&["x-act rom knee", "djo, llc"], &[], "22.04.04.00.1"),
    (&["x-rom post-op", "djo, llc"], &[], "22.04.04.00.1"),
    (&["post-op knee brace", "djo, llc"], &[], "22.04.04.00.1"),
    (&["hinged knee", "djo, llc"], &[], "22.04.01.00.1"),
    (&["drytex hinged", "djo, llc"], &[], "22.04.01.00.1"),
    (&["fullstop knee", "djo, llc"], &[], "22.04.01.00.1"),
    (&["acl knee brace", "djo, llc"], &[], "22.04.01.00.1"),
    (&["pcl knee brace", "djo, llc"], &[], "22.04.01.00.1"),
    (&["combined instabilities", "djo, llc"], &[], "22.04.01.00.1"),
    (&["reaction knee brace", "djo, llc"], &[], "22.04.01.00.1"),
    (&["reddie brace", "djo, llc"], &[], "22.04.01.00.1"),
    (&["alliance knee", "djo, llc"], &[], "22.04.01.00.1"),
    (&["artilax knee", "djo, llc"], &[], "22.04.01.00.1"),
    (&["action neoprene brace", "djo, llc"], &[], "22.04.01.00.1"),
    (&["webtech knee strap", "djo, llc"], &[], "22.04.10.00.1"),
    (&["pinpoint knee strap", "djo, llc"], &[], "22.04.10.00.1"),
    (&["webtech knee", "djo, llc"], &[], "05.04.13.00.1"),
    (&["bionic knee", "djo, llc"], &[], "05.04.13.00.1"),
    (&["strapilax, knee", "djo, llc"], &[], "05.04.13.00.1"),
    (&["reinforced patella", "djo, llc"], &[], "05.04.12.00.1"),
    (&["performer pat", "djo, llc"], &[], "05.04.12.00.1"),
    (&["performer knee", "djo, llc"], &[], "05.04.12.00.1"),
    (&["fortilax elastic knee", "djo, llc"], &[], "05.04.12.00.1"),
    (&["fortilax knee", "djo, llc"], &[], "05.04.12.00.1"),
    (&["knee sleeve", "djo, llc"], &["dura soft"], "05.04.10.00.1"),
    (&["elastic knee support", "djo, llc"], &["dura soft"], "05.04.10.00.1"),
    (&["trizone knee", "djo, llc"], &["dura soft"], "05.04.10.00.1"),
    (&["universal knee support", "djo, llc"], &["dura soft"], "05.04.10.00.1"),
    (&["power knee", "djo, llc"], &["dura soft"], "05.04.10.00.1"),
    (&["maxtrax ankle", "djo, llc"], &[], "22.02.04.00.1"),
    (&["maxtrax air ankle", "djo, llc"], &[], "22.02.04.00.1"),
    (&["xceltrax ankle", "djo, llc"], &[], "22.02.04.00.1"),
    (&["stirrup", "djo, llc"], &[], "22.02.01.00.1"),
    (&["airsport ankle", "djo, llc"], &[], "22.02.01.00.1"),
    (&["sport ankle splint", "djo, llc"], &[], "22.02.01.00.1"),
    (&["tibial fracture brace", "djo, llc"], &[], "22.02.01.00.1"),
    (&["surround ankle", "djo, llc"], &[], "22.02.01.00.1"),
    (&["surround gel ankle", "djo, llc"], &[], "22.02.01.00.1"),
    (&["a60 ankle", "djo, llc"], &[], "22.02.01.00.1"),
    (&["airlift pttd", "djo, llc"], &[], "22.02.01.00.1"),
    (&["stabilized ankle", "djo, llc"], &[], "22.02.02.00.1"),
    (&["sports ankle brace", "djo, llc"], &[], "22.02.02.00.1"),
    (&["lace-up ankle", "djo, llc"], &[], "22.02.02.00.1"),
    (&["bionic ankle", "djo, llc"], &[], "22.02.02.00.1"),
    (&["artilax ankle", "djo, llc"], &[], "22.02.02.00.1"),
    (&["strapilax ankle", "djo, llc"], &[], "05.02.13.00.1"),
    (&["strapping elastic ankle", "djo, llc"], &[], "05.02.13.00.1"),
    (&["fortilax ankle", "djo, llc"], &[], "05.02.12.00.1"),
    (&["elastic ankle", "djo, llc"], &[], "05.02.10.00.1"),
    (&["ankle sleeve", "djo, llc"], &[], "05.02.10.00.1"),
    (&["trizone ankle", "djo, llc"], &[], "05.02.10.00.1"),
    (&["aircast leg brace", "djo, llc"], &[], "05.02.20.00.1"),
    (&["comfortform wrist w/mp", "djo, llc"], &["undersleeve"], "22.07.03.00.1"),
    (&["short arm fracture", "djo, llc"], &["undersleeve"], "22.07.03.00.1"),
    (&["exos thumb spica", "djo, llc"], &["undersleeve"], "22.07.03.00.1"),
    (&["boxer's fracture", "djo, llc"], &["undersleeve"], "22.07.03.00.1"),
    (&["gutter", "djo, llc"], &["undersleeve"], "22.07.03.00.1"),
    (&["exos wrist", "djo, llc"], &["undersleeve"], "22.07.03.00.1"),
    (&["exos 4 finger", "djo, llc"], &["undersleeve"], "22.07.03.00.1"),
    (&["a2 wrist brace", "djo, llc"], &[], "22.07.01.00.1"),
    (&["lace-up wrist", "djo, llc"], &[], "22.07.01.00.1"),
    (&["cts wrist", "djo, llc"], &[], "22.07.01.00.1"),
    (&["polyform wrist", "djo, llc"], &[], "22.07.01.00.1"),
    (&["quick-fit wrist", "djo, llc"], &[], "22.07.01.00.1"),
    (&["quickfit wrist", "djo, llc"], &[], "22.07.01.00.1"),
    (&["reel adjust wrist", "djo, llc"], &[], "22.07.01.00.1"),
    (&["comfort wrist brace", "djo, llc"], &[], "22.07.01.00.1"),
    (&["comfort form wrist", "djo, llc"], &[], "22.07.01.00.1"),
    (&["respiform 2.0 wrist", "djo, llc"], &[], "22.07.01.00.1"),
    (&["manuforce wrist", "djo, llc"], &[], "22.07.01.00.1"),
    (&["universal wrist", "djo, llc"], &[], "22.07.01.00.1"),
    (&["elastic wrist", "djo, llc"], &[], "05.07.10.00.1"),
    (&["wrist wrap", "djo, llc"], &[], "05.07.10.00.1"),
    (&["humeral fracture brace", "djo, llc"], &[], "23.24.01.00.1"),
    (&["forearm rotational", "djo, llc"], &[], "22.08.03.00.1"),
    (&["plastic finger splint", "djo, llc"], &[], "22.06.03.00.1"),
    (&["finger/ thumb splint", "djo, llc"], &[], "22.06.01.00.1"),
    (&["tennis elbow", "djo, llc"], &[], "22.08.06.00.1"),
    (&["tennis/golf elbow", "djo, llc"], &[], "22.08.06.00.1"),
    (&["rom elbow", "djo, llc"], &[], "22.08.04.00.1"),
    (&["mayo clinic elbow", "djo, llc"], &[], "22.08.04.00.1"),
    (&["elastic elbow", "djo, llc"], &[], "05.08.05.00.1"),
    (&["elbow sleeve", "djo, llc"], &[], "05.08.05.00.1"),
    (&["bionic elbow", "djo, llc"], &[], "05.08.05.00.1"),
    (&["shoulder immobilizer", "djo, llc"], &[], "22.09.01.00.1"),
    (&["arm immobiliser", "djo, llc"], &[], "22.09.01.00.1"),
    (&["shoulder stabilizer", "djo, llc"], &[], "22.09.02.00.1"),
    (&["scapulax shoulder", "djo, llc"], &[], "05.09.05.00.1"),
    (&["postural extension", "djo, llc"], &[], "22.13.02.00.1"),
    (&["back brace", "djo, llc"], &[], "22.15.01.00.1"),
    (&["donjoy tlso", "djo, llc"], &[], "22.15.01.00.1"),
    // 25.12.2026 EFAMED (Turkish serial supports): specific names first, then the group deviceName as fallback.
    // Efamed trunk corsets (29.12.2026): read from the product names, no product pages found.
    (&["pectus carinatum", "efamed"], &[], "22.13.01.00.1"),
    (&["chest corset with steel", "efamed"], &[], "22.13.01.00.1"),
    (&["chest corset", "efamed"], &[], "05.13.02.00.1"),
    (&["chest bandage", "efamed"], &[], "05.13.02.00.1"),
    (&["hyperextension corset", "efamed"], &[], "22.13.02.00.1"),
    (&["t.l.s.o corset", "efamed"], &[], "22.15.01.00.1"),
    (&["spinomed", "efamed"], &[], "22.15.01.00.1"),
    (&["dorsolomber", "efamed"], &[], "22.15.01.00.1"),
    (&["dorselum", "efamed"], &[], "22.15.01.00.1"),
    (&["lumbostad corset with steel", "efamed"], &[], "22.14.01.00.1"),
    (&["lumbosacral corset with", "efamed"], &[], "22.14.01.00.1"),
    (&["lumbostad", "efamed"], &[], "05.14.01.00.1"),
    (&["lumbosacral corset", "efamed"], &[], "05.14.01.00.1"),
    (&["woolen corset", "efamed"], &[], "05.14.01.00.1"),
    (&["wool corset", "efamed"], &[], "05.14.01.00.1"),
    (&["camel fur corset", "efamed"], &[], "05.14.01.00.1"),
    (&["steel hinged", "efamed"], &[], "22.04.01.00.1"),
    (&["hinged knee", "efamed"], &[], "22.04.01.00.1"),
    (&["fonctional knee", "efamed"], &[], "22.04.01.00.1"),
    (&["knee supports", "immobilizer", "efamed"], &[], "22.04.03.00.1"),
    (&["knee supports", "imobilizer", "efamed"], &[], "22.04.03.00.1"),
    (&["adjustable knee brace", "efamed"], &[], "22.04.04.00.1"),
    (&["patellar tendon", "efamed"], &[], "22.04.10.00.1"),
    (&["knee supports", "patell", "game", "efamed"], &[], "05.04.13.00.1"),
    (&["patellar stabilization", "efamed"], &[], "05.04.13.00.1"),
    (&["knee support crossed", "efamed"], &[], "05.04.13.00.1"),
    (&["knee supports", "patell", "efamed"], &[], "05.04.12.00.1"),
    (&["knee supports", "efamed"], &[], "05.04.10.00.1"),
    (&["achill boot", "efamed"], &[], "22.02.04.00.1"),
    (&["achil boot", "efamed"], &[], "22.02.04.00.1"),
    (&["foot guard afo", "efamed"], &[], "22.03.05.00.1"),
    (&["reflex afo", "efamed"], &[], "22.03.05.00.1"),
    (&["dorsi flexion", "efamed"], &[], "22.03.05.00.1"),
    (&["ankle brace with air", "efamed"], &[], "22.02.01.00.1"),
    (&["gel ankle", "efamed"], &[], "22.02.01.00.1"),
    (&["ankle mechanism", "efamed"], &[], "22.02.01.00.1"),
    (&["lace ankle", "efamed"], &[], "22.02.02.00.1"),
    (&["achils tendon", "efamed"], &[], "05.02.20.00.1"),
    (&["malleol", "efamed"], &[], "05.02.12.00.1"),
    (&["ankle brace with pad", "efamed"], &[], "05.02.12.00.1"),
    (&["cross strap ankle", "efamed"], &[], "05.02.13.00.1"),
    (&["cross bandage ankle", "efamed"], &[], "05.02.13.00.1"),
    (&["ligament ankle", "efamed"], &[], "05.02.13.00.1"),
    (&["ankle supports", "efamed"], &["walker"], "05.02.10.00.1"),
    (&["epicondyl", "efamed"], &[], "22.08.06.00.1"),
    (&["tennis elbow", "efamed"], &[], "22.08.06.00.1"),
    (&["d 49-", "efamed"], &[], "22.08.04.00.1"),
    (&["adjustable elbow", "efamed"], &[], "22.08.04.00.1"),
    (&["cubital", "efamed"], &[], "22.08.03.00.1"),
    (&["elbow immobilizer", "efamed"], &[], "22.08.03.00.1"),
    (&["elbow supports", "silicone", "efamed"], &[], "05.08.07.00.1"),
    (&["elbow supports", "efamed"], &[], "05.08.05.00.1"),
    (&["clavic", "efamed"], &[], "22.09.05.00.1"),
    (&["eight bandage", "efamed"], &[], "22.09.05.00.1"),
    (&["velpeau", "efamed"], &[], "22.09.01.00.1"),
    (&["velpo", "efamed"], &[], "22.09.01.00.1"),
    (&["stimson", "efamed"], &[], "22.09.01.00.1"),
    (&["waist belt", "efamed"], &[], "22.09.01.00.1"),
    (&["degree padded", "efamed"], &[], "22.09.03.00.1"),
    (&["arm sling", "efamed"], &[], "05.10.01.00.1"),
    (&["arm strap", "efamed"], &[], "05.10.01.00.1"),
    (&["humerus brac", "efamed"], &[], "23.24.01.00.1"),
    (&["shoulder supports", "efamed"], &[], "05.09.05.00.1"),
    (&["thermoplastic dynamic", "efamed"], &[], "22.07.05.00.1"),
    (&["functional dynamic", "efamed"], &[], "22.07.05.00.1"),
    (&["cleinert", "efamed"], &[], "22.07.05.00.1"),
    (&["te 85", "efamed"], &[], "22.07.03.00.1"),
    (&["spastisite", "efamed"], &[], "22.07.03.00.1"),
    (&["static wrist", "efamed"], &[], "22.07.03.00.1"),
    (&["boksing", "efamed"], &[], "22.07.03.00.1"),
    (&["boxing", "efamed"], &[], "22.07.03.00.1"),
    (&["middle finger fracture", "efamed"], &[], "22.07.03.00.1"),
    (&["mallet finger", "efamed"], &[], "22.06.03.00.1"),
    (&["frog finger", "efamed"], &[], "22.06.03.00.1"),
    (&["baseball", "efamed"], &[], "22.06.03.00.1"),
    (&["curved finger", "efamed"], &[], "22.06.01.00.1"),
    (&["butonier", "efamed"], &[], "22.06.01.00.1"),
    (&["aluminum flat", "efamed"], &[], "22.06.01.00.1"),
    (&["protect finger", "efamed"], &[], "22.06.01.00.1"),
    (&["octofinger", "efamed"], &[], "22.06.01.00.1"),
    (&["covered finger", "efamed"], &[], "22.06.01.00.1"),
    (&["stabilization finger", "efamed"], &[], "22.06.01.00.1"),
    (&["hand bandage", "efamed"], &[], "05.07.10.00.1"),
    (&["sipmle bandage", "efamed"], &[], "05.07.10.00.1"),
    (&["woven elastic hand", "efamed"], &[], "05.07.10.00.1"),
    (&["knitted hand", "efamed"], &[], "05.07.10.00.1"),
    (&["knitted wrist", "efamed"], &[], "05.07.10.00.1"),
    (&["hand wrist and finger", "efamed"], &[], "22.07.01.00.1"),
    (&["hallux valgus shoe", "efamed"], &[], "26.01.04.02.1"),
    (&["articulated hallux", "efamed"], &[], "22.01.02.00.1"),
    (&["pregnancy", "efamed"], &[], "05.11.06.00.1"),
    (&["maternity corset", "efamed"], &[], "05.11.06.00.1"),
    // 25.12.2026 Especialidades Medico Ortopedicas (EMO).
    (&["inmobilizadora rodilla", "especialidades medico"], &[], "22.04.03.00.1"),
    (&["controlled knee immob", "especialidades medico"], &[], "22.04.03.00.1"),
    (&["fasciplant", "especialidades medico"], &[], "22.03.01.00.1"),
    (&["universal thumb wrist", "especialidades medico"], &[], "22.07.01.00.1"),
    (&["shoulder immobilizer", "especialidades medico"], &[], "22.09.01.00.1"),
    (&["shoulder support", "especialidades medico"], &[], "05.09.05.00.1"),
    // 25.12.2026 Medeco Klinidur compression bandages: low extensibility = Kurzzug, high = Langzug (EMDN).
    (&["klinidur short stretch", "medeco"], &[], "17.30.01.01.1"),
    (&["klinidur textelast", "medeco"], &[], "17.30.01.01.1"),
    (&["klinidur forte", "medeco"], &[], "17.30.01.10.1"),
    (&["klinidur standard", "medeco"], &[], "17.30.01.10.1"),
    (&["klinigrip arm sling", "medeco"], &[], "05.10.01.00.1"),
    // 25.12.2026 Waldemar Link: only the Stack finger splints are MiGeL, the implants are fenced universally.
    (&["link finger splints", "stack", "waldemar link"], &[], "22.06.03.00.1"),
    (&["cpm device, shoulder", "ormed gmbh"], &[], "30.01.03.00.2"),
    (&["cross valve", "sterile", "well lead"], &[], "15.15.04.00.1"),
    (&["knopfkanuele", "yellow's medical"], &[], "99.31.03.01.1"),
    // GCE MediSelect II / MediReg II medical-O2 cylinder regulators (brand-
    // exclusive tokens; GCE's MediConnect/Medimeter hospital-pipeline lines
    // don't carry them). Rental position incl. maintenance.
    (&["mediselect"], &[], "14.10.42.00.2"),
    (&["medireg"], &[], "14.10.42.00.2"),
    // German crutches ("Unterarmgehstützen", REBOTEC): MiGeL Bezeichnung says
    // only "Krücken", so no organic keyword path exists.
    (&["gehstuetze"], &[], "10.01.01.00.1"),
    // Corrective contact lenses → 25.01.01 Brillen/Kontaktlinsen (chapter 25
    // has no organic keyword path). Bigram/substring never matches accessories
    // (solutions, cases) — verified corpus-wide.
    // none_of excludes ophthalmologists' diagnostic gonioscopy/slit-lamp lenses
    // (Haag-Streit "Diagnostic Contact Lens") — those are instruments, not the
    // corrective vision aids MiGeL 25.01.01 covers.
    // "insertion"/"removal": DMV suction-cup lens handling tools are accessories,
    // not lenses (11.09.2026).
    // "care solution" / "lens case": Bausch & Lomb ReNu / Biotrue lens-care
    // solutions are not lenses (29.09.2026).
    (&["contact lens"], &["surgical contact lens", "fitting set lens", "diagnostic", "gonio", "insertion", "removal", "care solution", "lens case", "hydrating drops", "peroxide", "conditioning", "h2o2"], "25.01.01.00.1"),
    (&["kontaktlinse"], &["diagnostik", "gonio", "insertion", "removal", "pflegemittel", "pflegemitel", "linsenbehaelter", "linsenlosung", "linsenloesung", "etui", "pinzette", "h2o2"], "25.01.01.00.1"),
    // Moretti "Scarpe ortopediche 4USOFT" — orthopaedic therapy shoes, same
    // treatment as Künzli rehab shoes → 26.01.04.01 Spezialschuhe für Orthesen,
    // not 26.01.02 Schuhzurichtungen (shoe modifications), where the bare
    // "ortopediche" token had put them (11.09.2026).
    (&["scarpe ortopediche"], &[], "26.01.04.01.1"),
    // Schein Orthopädie Service "LucRo" ready-made orthotic / diabetic therapy
    // shoes (EMDN Y063303, Class I, 4,338 rows whose only text is the deviceName
    // "LucRo") -> Spezialschuhe, like Künzli and Moretti 4USOFT. Maintainer
    // decision 07.10.2026. The company token is required: one Allergan row
    // (EMDN P0680) also contains "lucro", and pins outrank the metadata gate.
    (&["lucro", "schein orthop"], &[], "26.01.04.01.1"),
    // 13.10.2026, maintainer decision: Schein's second ready-made orthotic
    // shoe line "MyGeneration" (12,787 rows filed 12.10., EMDN Y063303,
    // deviceName only) joins LucRo on Spezialschuhe.
    (&["mygeneration", "schein orthop"], &[], "26.01.04.01.1"),
    // 24.12.2026: Xelero ready-made orthotic shoes; "Steadfast Walker" / "X-GPS Walker" are shoes, not boots.
    (&["xelero", "instride"], &[], "26.01.04.01.1"),
    // 11.10.2026, maintainer call: Medline "Absorbent dressing(s)_Sterile /
    // _Non-sterile" are folded cotton gauze compresses (EMDN M020102), not
    // superabsorbers (35.05.05.01, where "absorbent" had sent them) ->
    // Falt- und Vlieskompressen. The rows state no size; 10x10 cm is the
    // accepted default. "xrd" = X-ray-detectable surgical swabs, never MiGeL.
    (&["absorbent dressing", "medline industries", "non-sterile"], &["xrd"], "35.01.01.22.1"),
    (&["absorbent dressing", "medline industries"], &["xrd", "non-sterile"], "35.01.01.03.1"),
    // Mego Afec (Lympha Press) "ComfySleeve" = inflatable garments for
    // intermittent pneumatic compression pumps. The "<region> garment" bigrams
    // had routed them to 17.15.01 / 05.11.10 (static compression bandages);
    // MiGeL has the exact position: 17.20.01.00.3 Zubehör (Manschette) zur IPK,
    // 10-12-Kammersystem (Lympha Press is a 12-chamber system) (17.09.2026).
    (&["comfysleeve"], &[], "17.20.01.00.3"),
    // OPED "LIVAROknee Immobiliser" -> 22.04.03 Kniegelenk-Orthese zur
    // Immobilisierung; scored it hit 22.07.03 (hand), fenced it hopped to
    // 22.03.03 (29.09.2026).
    (&["livaroknee"], &[], "22.04.03.00.1"),
    // 12.10.2026: BioSkin "Q BRACE CrossFire" is a patellofemoral knee brace
    // (EMDN Y061209 KNEE ORTHOSES); unpinned it scored to 23.21.01 Hand-Orthesen.
    // Ch. 22 audit, part 10 (18.11.2026, maintainer): Q Brace is a patellofemoral sleeve with
    // buttress and cross straps, no hinge -> bandage with pad + functional element.
    (&["q brace", "bioskin"], &[], "05.04.13.00.1"),
    // 16.10.2026: Breg "ARC 2.0 Sling" is a shoulder abduction orthosis
    // (EMDN SHOULDER ORTHOSES); unpinned it scored to 23.10.01 Rumpf-Orthesen.
    // 18.11.2026 (ch. 22 audit, part 11): re-pointed 23.25.01 -> 22.09.03 Schulterabduktionsorthese.
    (&["arc 2.0 sling", "breg"], &[], "22.09.03.00.1"),
    // 16.10.2026: Bauerfeind "GloboPed" fore-/rearfoot relief orthoses are
    // post-op offloading shoes; unpinned they scored to 23.21.01 Hand-Orthesen.
    (&["globoped", "bauerfeind"], &[], "26.01.04.02.1"),
    // "Back support" = Lumbal-Bandage 05.14.01 (PRIM's 38 rows land there by
    // score). BSN Actimove's "Double Layer Compression" back support rode the
    // bare "compression" token to 17.15.03 and, fenced there, hopped to 05.06.02
    // Hüft-Kompressionsbandage — so a pin. none_of keeps Orthobroker out: its
    // deviceName is "Contoured Back Support" on every BraceID row, while the
    // trade names (abdominal bandage 05.11.10, cervical collar 22.12.01, lumbo
    // sacral orthosis 22.15.01) are the correct, golden-pinned codes (18.09.2026).
    // 19.09.2026: the pin also lifted 101 previously unmatched genuine rows
    // (PRIM Fajas 70, Orthobroker 22, Mediroyal SRX 9); "rib belt" / "splint"
    // added so Orthobroker rib belts and SpineBoard splint inserts stay out.
    (&["back support"], &["abdominal", "cervical", "lumbo sacral", "orthosis", "rib belt", "splint", "armrest", "wheelchair", "cascade designs", "bort gmbh"], "05.14.01.00.1"),
    // Respironics home ventilators → 14.12.02 Heimbeatmungsgerät, Miete.
    // The Bezeichnung compound "Heimbeatmungsgerät" is unreachable via the
    // ventilator→beatmungsgeraet enrichment. MUST come before the PAP rules:
    // "BiPAP A30/A40" are ventilators, bare "bipap" is a PAP device.
    (&["trilogy"], VENT_ACCESSORY_STOPS, "14.12.02.00.2"),
    (&["garbin"], VENT_ACCESSORY_STOPS, "14.12.02.00.2"),
    (&["bipap a30"], VENT_ACCESSORY_STOPS, "14.12.02.00.2"),
    (&["bipap a40"], VENT_ACCESSORY_STOPS, "14.12.02.00.2"),
    (
        &["ventilator", "respironics"],
        VENT_ACCESSORY_STOPS,
        "14.12.02.00.2",
    ),
    // Respironics PAP devices. AutoSV = servo-ventilation (14.11.03); all other
    // brand-token rows are CPAP/BiPAP base units with humidification (14.11.02).
    // All trigger tokens verified Respironics-exclusive corpus-wide.
    (&["autosv"], PAP_ACCESSORY_STOPS, "14.11.03.00.2"),
    (&["dreamstation"], PAP_ACCESSORY_STOPS, "14.11.02.00.2"),
    // Yuwell (Suzhou Yuyue) YH-820/825/830 and Pocket CPAP/APAP units had
    // scored to 14.03.01 PEP-Gerät on "positive ... pressure" (20.10.2026).
    (&["positive airway pressure unit", "yuyue"], PAP_ACCESSORY_STOPS, "14.11.02.00.2"),
    (&["system one"], PAP_ACCESSORY_STOPS, "14.11.02.00.2"),
    (&["remstar"], PAP_ACCESSORY_STOPS, "14.11.02.00.2"),
    (&["dorma"], PAP_ACCESSORY_STOPS, "14.11.02.00.2"),
    (&["bipap"], PAP_ACCESSORY_STOPS, "14.11.02.00.2"),
    // MIR handheld spirometers → 21.01.15 Portables Spirometriegerät (score
    // dilution: "Portables Spirometriegerät (inkl. Mundstück)"). "spirometer"
    // as substring misses accessory rows (they say "spirometry"); the
    // "smart one" bigram is guarded against ostomy "one-piece" products.
    (&["spirobank"], &[], "21.01.15.00.1"),
    // "incentive": Medline Voldyne incentive spirometers are breathing
    // exercisers, not measuring spirometers (11.09.2026).
    (&["spirometer"], &["incentive"], "21.01.15.00.1"),
    (&["smart one"], &["piece"], "21.01.15.00.1"),
    // Insulet Omnipod patch pumps → 03.02.01 Insulinpumpen-System (Bezeichnung
    // explicitly anticipates patch pumps; PodPals overlays never carry the token).
    (&["omnipod"], &[], "03.02.01.00.2"),
    // Ypsomed YpsoPump Orbit infusion sets → the same 03.02.01 pump flat rate
    // (26.08.2026). MiGeL has no standalone position for a pump infusion set;
    // 03.02.01.00.2 explicitly reads "inkl. ... Zubehör und Verbrauchsmaterial",
    // so the consumable is covered by the pump lump sum. Without the pin these
    // rows drifted to 99.30.06.02 "Infusions-Set, steril" — the generic hospital
    // position — which is a wrong code rather than a false positive, hence a pin
    // and not an exclusion. "ypsopump" is Ypsomed-exclusive corpus-wide (2 rows).
    (&["ypsopump"], &[], "03.02.01.00.2"),
    // SIGVARIS Doff'N Donner donning aid → 17.12.01.01.1 Rollmanschetten.
    // Stop "medoffice": the pin is a substring match and the company name
    // "MedOffice Sağlık" contains "doff" — its Med-Cover barrier creams all
    // landed here (07.10.2026).
    (&["doff"], &["medoffice"], "17.12.01.01.1"),
    // Helping Hand "EZY ON" compression-stocking frame (EMDN M030405) had scored
    // to 17.15.02 Hand-Kompressionsbandage (21.10.2026) -> Rahmengestelle.
    (&["ezy on", "helping hand"], &[], "17.12.01.01.1"),
    // Tytex "Fixierstrumpf für Beinbeutel" (leg-bag retaining sleeve) had scored
    // to 15.14.05 Urin-Beinbeutel steril (22.10.2026) -> Haltebänder.
    (&["fixierstrumpf", "tytex"], &[], "15.14.99.02.1"),
    (&["wundpflaster", "wundmed"], &[], "35.01.10.10.1"),
    // Schulte-Elektronik "Ultrasonic nebuliser U-3003" (EMDN R0601) scored to
    // 23.25.01 Schulter-Orthesen via the company name (05.11.2026) -> Aerosol-Apparat, Kauf.
    (&["ultrasonic nebuliser", "schulte-elektronik"], &[], "14.01.01.00.1"),
    // PAMPAMED "FMF Dynamic Compressor System" (pectus-carinatum compression brace,
    // EMDN THORACIC ORTHOSES) had scored to 23.21.01 Hand-Orthesen (05.11.2026)
    // -> Thorax-Orthese zur Stabilisierung, definierte Position (maintainer call).
    (&["fmf dynamic compressor"], &[], "22.13.01.00.1"),
    // Bauerfeind round-knit medical compression stockings (EMDN M030405), all
    // brands (b:joynz 23.10., VenoTrain 30.10., Provena / Varilind 03.11.2026):
    // none carry a "compression" token the scorer could use, so they are routed
    // by class (Ccl 2 -> 17.02.01, Ccl 3 -> 17.03.01), length (AD / AF / AG,
    // "AG waist attachement" = AG / AT / ATU Maternity / Arm) and Serie vs.
    // "custom made" (nach Mass). The pins match ", ad," etc. with commas so the
    // company token "Bauerfeind AG" cannot trigger the AG pin. Class 1 is not a
    // Pflichtleistung; ATH/ATX/ATS/ATE and BD/BG/CG cuts stay unmatched.
    (&["bauerfeind", "ccl 2", ", ad,", "custom made"], &[], "17.02.01.02.1"),
    (&["bauerfeind", "ccl 2", ", ad,"], &[], "17.02.01.01.1"),
    (&["bauerfeind", "ccl 2", ", af,", "custom made"], &[], "17.02.01.04.1"),
    (&["bauerfeind", "ccl 2", ", af,"], &[], "17.02.01.03.1"),
    (&["bauerfeind", "ccl 2", ", ag,", "custom made"], &[], "17.02.01.06.1"),
    (&["bauerfeind", "ccl 2", ", ag,"], &[], "17.02.01.05.1"),
    (&["bauerfeind", "ccl 2", ", ag waist", "custom made"], &[], "17.02.01.06.1"),
    (&["bauerfeind", "ccl 2", ", ag waist"], &[], "17.02.01.05.1"),
    (&["bauerfeind", "ccl 2", ", at,", "custom made"], &[], "17.02.01.08.1"),
    (&["bauerfeind", "ccl 2", ", at,"], &[], "17.02.01.07.1"),
    (&["bauerfeind", "ccl 2", ", atu,", "custom made"], &[], "17.02.01.10.1"),
    (&["bauerfeind", "ccl 2", ", atu,"], &[], "17.02.01.09.1"),
    (&["bauerfeind", "ccl 2", ", arm,", "custom made"], &[], "17.02.01.12.1"),
    (&["bauerfeind", "ccl 2", ", arm,"], &[], "17.02.01.11.1"),
    (&["bauerfeind", "ccl2", ", ad,", "custom made"], &[], "17.02.01.02.1"),
    (&["bauerfeind", "ccl2", ", ad,"], &[], "17.02.01.01.1"),
    (&["bauerfeind", "ccl2", ", af,", "custom made"], &[], "17.02.01.04.1"),
    (&["bauerfeind", "ccl2", ", af,"], &[], "17.02.01.03.1"),
    (&["bauerfeind", "ccl2", ", ag,", "custom made"], &[], "17.02.01.06.1"),
    (&["bauerfeind", "ccl2", ", ag,"], &[], "17.02.01.05.1"),
    (&["bauerfeind", "ccl2", ", ag waist", "custom made"], &[], "17.02.01.06.1"),
    (&["bauerfeind", "ccl2", ", ag waist"], &[], "17.02.01.05.1"),
    (&["bauerfeind", "ccl2", ", at,", "custom made"], &[], "17.02.01.08.1"),
    (&["bauerfeind", "ccl2", ", at,"], &[], "17.02.01.07.1"),
    (&["bauerfeind", "ccl2", ", atu,", "custom made"], &[], "17.02.01.10.1"),
    (&["bauerfeind", "ccl2", ", atu,"], &[], "17.02.01.09.1"),
    (&["bauerfeind", "ccl2", ", arm,", "custom made"], &[], "17.02.01.12.1"),
    (&["bauerfeind", "ccl2", ", arm,"], &[], "17.02.01.11.1"),
    (&["bauerfeind", "ccl 3", ", ad,", "custom made"], &[], "17.03.01.02.1"),
    (&["bauerfeind", "ccl 3", ", ad,"], &[], "17.03.01.01.1"),
    (&["bauerfeind", "ccl 3", ", af,", "custom made"], &[], "17.03.01.04.1"),
    (&["bauerfeind", "ccl 3", ", af,"], &[], "17.03.01.03.1"),
    (&["bauerfeind", "ccl 3", ", ag,", "custom made"], &[], "17.03.01.06.1"),
    (&["bauerfeind", "ccl 3", ", ag,"], &[], "17.03.01.05.1"),
    (&["bauerfeind", "ccl 3", ", ag waist", "custom made"], &[], "17.03.01.06.1"),
    (&["bauerfeind", "ccl 3", ", ag waist"], &[], "17.03.01.05.1"),
    (&["bauerfeind", "ccl 3", ", at,", "custom made"], &[], "17.03.01.08.1"),
    (&["bauerfeind", "ccl 3", ", at,"], &[], "17.03.01.07.1"),
    (&["bauerfeind", "ccl 3", ", arm,", "custom made"], &[], "17.03.01.10.1"),
    (&["bauerfeind", "ccl3", ", ad,", "custom made"], &[], "17.03.01.02.1"),
    (&["bauerfeind", "ccl3", ", ad,"], &[], "17.03.01.01.1"),
    (&["bauerfeind", "ccl3", ", af,", "custom made"], &[], "17.03.01.04.1"),
    (&["bauerfeind", "ccl3", ", af,"], &[], "17.03.01.03.1"),
    (&["bauerfeind", "ccl3", ", ag,", "custom made"], &[], "17.03.01.06.1"),
    (&["bauerfeind", "ccl3", ", ag,"], &[], "17.03.01.05.1"),
    (&["bauerfeind", "ccl3", ", ag waist", "custom made"], &[], "17.03.01.06.1"),
    (&["bauerfeind", "ccl3", ", ag waist"], &[], "17.03.01.05.1"),
    (&["bauerfeind", "ccl3", ", at,", "custom made"], &[], "17.03.01.08.1"),
    (&["bauerfeind", "ccl3", ", at,"], &[], "17.03.01.07.1"),
    (&["bauerfeind", "ccl3", ", arm,", "custom made"], &[], "17.03.01.10.1"),
    (&["venotrain ulcertec"], &[], "17.05.01.00.1"),
    // --- IVF Hartmann DermaPlast retail line (audit §2b; all trigger tokens
    // verified single-company corpus-wide). Sizes aren't text-derivable, so
    // the audit's representative size position is pinned. Never bare
    // "dermaplast" (nasal sprays) or bare "conviva" (STE Pharma sea water). ---
    // Compress Gel/Plus/Protect → beschichtete Wundkompresse. Also corrects
    // the one Gel row that previously drifted to 99.30.03 (M-Plast).
    // PAUL HARTMANN AG's plain "DermaPlast Compress" (sterile folded gauze swabs, EN 14079, EMDN M0201020101) is not
    // a coated compress -> Falt-Kompresse (the Medline gauze precedent, 10x10 cm default); must run first. 23.11.2026.
    (&["dermaplast compress", "paul hartmann"], &["gel", "plus", "protect"], "35.01.01.03.1"),
    (&["dermaplast compress"], &[], "35.01.02.02.1"),
    // Sparablanc (transparent + textile) plaster spools → Heft-/Fixier-Pflaster.
    (&["sparablanc"], &[], "35.01.09.03.1"),
    // Combifix elastic cohesive gauze bandage → Gazebinden elastisch, kohäsiv.
    (&["combifix"], &["adapter"], "35.01.06.12.1"),
    // Coop Conviva Protect+ waterproof sterile dressing → Schnellverbände.
    (&["conviva protect"], &[], "35.01.10.12.1"),
    // Eurosirel "CLASSIC PLASTER FOR MEDICAL TREATMENT" Flawa retail strips
    // (Textil/Vlies/Aqua/Finger/Junior plast, EMDN M04010199 adhesive dressings
    // WITH absorbent pad, 11 rows) are Schnellverbände like the maker's CONVIVA
    // sister line, which already scores to 35.01.10.10. Unpinned, "Textil"/
    // "Vlies" drifted to 35.01.09.01 Heft-/Fixier-Pflaster (no wound pad) and
    // "Finger plast" to 23.20.01 Finger-Orthesen (05.10.2026). Both tokens are
    // required: bare "flawa" also sits on ASO hydrocolloid and IVF Hartmann
    // Blood Stop rows.
    (&["classic plaster", "flawa"], &[], "35.01.10.10.1"),
    // Franz Kalff first-aid bandages (19.10.2026) all share a few deviceNames
    // and scattered over five codes incl. 05.20.04 Tape, 17.30.01.32 2-Lagen-
    // Kompression and 23.20.01 Finger-Orthesen. Order matters: the adhesive
    // spool "Heftpflaster" carries the deviceName "Elastische Fixierbinde", and
    // one cohesive row carries the tradeName "Fixierbinde". Heftpflaster has no
    // stated width → narrowest position as accepted default.
    (&["heftpflaster", "franz kalff"], &[], "35.01.09.01.1"),
    (&["fingerschnellverband", "franz kalff"], &[], "35.01.07.20.1"),
    (&["fixierbandage", "franz kalff"], &[], "35.01.07.20.1"),
    (&["fixierbinde", "franz kalff"], &[], "35.01.07.01.1"),
    // --- HANS HEPP first-aid refills (audit §2b) ---
    // (Heft-)Pflasterspulen → Heft-/Fixier-Pflaster spools ("pflasterspule"
    // is a substring of "heftpflasterspule", one rule covers both).
    (&["pflasterspule"], &[], "35.01.09.03.1"),
    // TZMO Plastopore "Hypoallergenes Vliesheftpflaster" → 35.01.09 Heft-/
    // Fixier-Pflaster (Vlies). Scores only on the compound-suffix "pflaster"
    // (single keyword, below threshold) because "vlies" is fused into
    // "vliesheftpflaster" and the material "plastik" is absent. Pin the family
    // (17.07.2026); the size-routing refiner then places each roll by its stated
    // width (1.25cm→.01, 2.5cm→.03). "vliesheftpflaster" verified TZMO-exclusive
    // corpus-wide (2 rows, both genuine fixation plasters).
    (&["vliesheftpflaster"], &[], "35.01.09.03.1"),
    // Ningbo Medsun "Blood Lancet for single use" / "Sicherheitslanzette" is
    // verbatim 21.03.05.01 "Sicherheitslanzetten zur kapillaren Blutgewinnung",
    // but it landed on 03.07.09.12 "Sicherheits-Port-Kanüle" — the shared
    // "Sicherheits-" prefix plus the lancet/cannula piercing-device overlap
    // outscored the correct position, and a port cannula (implanted-port access)
    // is a different device entirely. Pin it. "lanzette"/"lancet" occur in
    // exactly these 4 corpus rows (verified 20.07.2026), all genuine capillary
    // blood-sampling lancets, so the pin cannot over-reach.
    (&["sicherheitslanzette"], &[], "21.03.05.01.1"),
    // --- SIGVARIS Inc. MAK wraps (audit §2b): 17.06 Medizinisch adaptives
    // Kompressionssystem is literally this product type. All trigger tokens
    // verified SIGVARIS-Inc.-exclusive (245 rows) and absent from the GTIN
    // override DB. Order matters: extender + Compreboot before the generic
    // Compreflex default. ---
    // Strap Extender → the Zubehör position (Extensionsbinde) names exactly this.
    (&["compreflex strap extender"], &[], "17.06.01.10.1"),
    // Compreboot → Fuss.
    (&["compreboot"], &[], "17.06.01.01.1"),
    // Coolflex Standard Calf → Wade (region provable from the name).
    (&["coolflex"], &["extender"], "17.06.01.02.1"),
    // Generic "Compreflex" rows carry zero body-region text (the line includes
    // arm/thigh/foot variants) → Wade as the accepted modal default. Worst
    // case = wrong sub-position inside the correct 17.06 chapter.
    (&["compreflex"], &["extender"], "17.06.01.02.1"),
    // --- Walker boots (audit §2b, maintainer decision 02.07.2026): prefab
    // ankle-immobilization walkers are FERTIGORTHESEN → 22.02.04 "Sprunggelenk-
    // Orthese zur Immobilisierung, definierte Position", NOT ch.23 MASSORTHESEN
    // (custom-made, SVOT/OSM tariff). Covers Span Link (Actimove/DonJoy/
    // Thuasne/b:joynz/ROM/Air Pump), Ruthner Smartwalker ("walker" is a
    // substring), and re-codes the Aspen TRAVERSE + Orthobroker BraceID rows
    // that previously sat in 23.02. Liners/wedges ride along with the system.
    // Guards: ABLE exoskeleton ("human motion"), GAUKE kit ("first aid"),
    // REBOTEC YANO-Walker ("yano") — plus defensive walking-frame tokens,
    // since US-English "walker" also means Gehwagen/Rollator.
    (
        &["walker"],
        // "lightwalker" = Fotona dental laser (03.10.2026).
        // "trionic" = Trionic Walker all-terrain rollator (09.10.2026).
        // "sunrise medical" = rollators with seat, EMDN Y120609 (23.10.2026).
        // "sara stedy" = Arjo standing / transfer aid (03.11.2026).
        &["human motion", "first aid", "yano", "gehwagen", "rollator", "gehgestell", "walking frame", "lightwalker", "trionic", "sunrise medical", "sara stedy", "shunkangda", "sitzstock", "keile set", "gehhilfe", "gehtrainer", "troja", "bison", "walker cover", "walker replacement", "walker retrofit", "walker extension pad", "ice pad, walker", "procare walkers"],
        "22.02.04.00.1",
    ),
    // --- Jul 10 2026 (intra-day) ---
    // Tobler & Co. "Trikotschlauch elastisch" = a knitted, stretchable tubular
    // stockinette bandage → 35.01.08 Schlauchverbände ("Gestrickte, dehnbare
    // Schlauchverbände zum Einmalgebrauch"). Without the pin it scores on the bare
    // shared word "elastisch" and mis-routes to 05.20.04 "Tape elastisch" (adhesive
    // kinesio tape — a different product). "trikotschlauch" is Tobler-exclusive
    // corpus-wide (19 rows, incl. the "(BW/KZ)" cotton/short-stretch variant); the
    // rows carry no width, so pin the family base position (2 cm) as representative.
    (&["trikotschlauch"], &[], "35.01.08.01.1"),
    // Tobler "Polsterschlauch superelastisch" (-> 05.20.04 Tape) and "Oberschenkel
    // mit Spickel Frottée-Stretch" (-> 23.05.01 Orthese) are tubular bandages too (06.11.2026).
    (&["polsterschlauch", "tobler"], &[], "35.01.08.01.1"),
    (&["spickel", "tobler"], &[], "35.01.08.01.1"),
    // Trulife "Breastcare" (07.11.2026, maintainer decision): silicone breast forms
    // carry only brand names (Silk, Luna, Impressions, …) → ch. 24 Brust-Exoprothese;
    // breast-form covers / Re-Cover shells → 24.02.01.01 "… und Zubehör".
    (&["breastcare", "trulife", "cover"], &[], "24.02.01.01.1"),
    (&["breastcare", "trulife"], &[], "24.02.01.00.1"),
    // Bauerfeind CoxaTrain hip support (11.11.2026): scored to 23.10.01 Rumpf.
    (&["coxatrain", "bauerfeind"], &[], "05.06.02.00.1"),
    // Bauerfeind bandages (13.11.2026, maintainer): soft supports belong on the
    // ch. 05 bandage positions, not the ch. 23 orthosis codes the scorer picked.
    (&["achill", "bauerfeind"], &[], "05.02.20.00.1"),
    (&["ankle support", "bauerfeind"], &[], "05.02.10.00.1"),
    (&["knee support", "bauerfeind"], &[], "05.04.10.00.1"),
    // Sports Elbow Strap (16.11.2026) = epicondylitis strap, ch. 22 like Mediroyal / Bota.
    (&["elbow strap", "bauerfeind"], &[], "22.08.06.00.1"),
    // Sports Knee Strap (16.11.2026): an infrapatellar strap, like Mediroyal's Knee Strap.
    (&["knee strap", "bauerfeind"], &[], "22.04.10.00.1"),
    // Sports Wrist Strap (16.11.2026): elastic wrist wrap, like Mediroyal's SRX Universal straps.
    (&["wrist strap", "bauerfeind"], &[], "05.07.10.00.1"),
    (&["elbow support", "bauerfeind"], &[], "05.08.05.00.1"),
    // "Train" medical bandage line: anatomical compression bandages with
    // silicone pad(s); "+ Funktionselement" where a strap / stabiliser is part
    // of the product (S, S Pro, P3, OA, Plus).
    (&["genutrain s", "bauerfeind"], &[], "05.04.13.00.1"),
    (&["genutrain p3", "bauerfeind"], &[], "05.04.13.00.1"),
    (&["genutrain oa", "bauerfeind"], &[], "05.04.13.00.1"),
    (&["genutrain", "bauerfeind"], &[], "05.04.12.00.1"),
    (&["malleotrain s", "bauerfeind"], &[], "05.02.14.00.1"),
    (&["malleotrain plus", "bauerfeind"], &[], "05.02.14.00.1"),
    (&["malleotrain", "bauerfeind"], &[], "05.02.12.00.1"),
    (&["epitrain", "bauerfeind"], &[], "05.08.07.00.1"),
    (&["manutrain", "bauerfeind"], &[], "05.07.14.00.1"),
    (&["omotrain", "bauerfeind"], &[], "05.09.05.00.1"),
    (&["lumbotrain", "bauerfeind"], &[], "05.14.02.00.1"),
    // 12.11.2026 wrong-code pins: Hollister male sheaths sat on 15.01.03
    // Inkontinenzvorlagen; Foryou charcoal dressings and GAUKE gauze on the
    // Superabsorber position. No size in the rows → 10x10 cm accepted default.
    (&["incontinence sheath", "hollister"], &[], "15.16.02.00.1"),
    (&["activated charcoal", "foryou"], &[], "35.03.01.03.1"),
    (&["absorbent gauze", "gauke"], &[], "35.01.01.03.1"),
    // Ottobock orthotic components (10.11.2026, maintainer decision): route by
    // body region where the scorer picked a wrong region (stirrups → shoes,
    // AFO/KAFO/spine parts → Hand-Orthese). Prosthetic knee joints filed under
    // knee-orthosis EMDN → 24.03.01. Both registrant spellings are needed.
    (&["prosth", "ottobock"], &[], "24.03.01.00.1"),
    (&["prosth", "otto bock"], &[], "24.03.01.00.1"),
    (&["hyperextensi", "ottobock"], &[], "22.13.02.00.1"),
    (&["hyperextensi", "otto bock"], &[], "22.13.02.00.1"),
    (&["omo immobil", "ottobock"], &[], "22.09.01.00.1"),
    (&["omo immobil", "otto bock"], &[], "22.09.01.00.1"),
    // Ch. 22 audit (13.11.2026, maintainer): Ottobock prefab orthoses and soft supports
    // off the ch. 23 Massorthesen codes; custom hip joints from Rumpf to Hüfte.
    (&["ankle foot orthosis", "ottobock"], &[], "22.03.05.00.1"),
    (&["ankle foot orthosis", "otto bock"], &[], "22.03.05.00.1"),
    (&["dyna ankle", "ottobock"], &[], "22.03.05.00.1"),
    (&["dyna ankle", "otto bock"], &[], "22.03.05.00.1"),
    (&["lumbo tristep", "ottobock"], &[], "22.14.06.00.1"),
    (&["tristep", "ottobock"], &[], "22.02.10.00.1"),
    (&["lumbo tristep", "otto bock"], &[], "22.14.06.00.1"),
    (&["tristep", "otto bock"], &[], "22.02.10.00.1"),
    (&["ankle support", "ottobock"], &[], "05.02.10.00.1"),
    (&["ankle support", "otto bock"], &[], "05.02.10.00.1"),
    (&["knee brace elastic", "ottobock"], &[], "05.04.10.00.1"),
    (&["knee brace elastic", "otto bock"], &[], "05.04.10.00.1"),
    (&["smartspine lso", "ottobock"], &[], "22.14.01.00.1"),
    (&["smartspine si", "ottobock"], &[], "22.11.01.00.1"),
    (&["smartspine universal collar", "ottobock"], &[], "22.12.01.00.1"),
    (&["smartspine", "ottobock"], &[], "22.15.02.00.1"),
    (&["smartspine lso", "otto bock"], &[], "22.14.01.00.1"),
    (&["smartspine si", "otto bock"], &[], "22.11.01.00.1"),
    (&["smartspine universal collar", "otto bock"], &[], "22.12.01.00.1"),
    (&["smartspine", "otto bock"], &[], "22.15.02.00.1"),
    (&["wrist splint manu", "ottobock"], &[], "22.07.03.00.1"),
    (&["wrist splint manu", "otto bock"], &[], "22.07.03.00.1"),
    (&["shoulder support", "ottobock"], &[], "05.09.05.00.1"),
    (&["shoulder support", "otto bock"], &[], "05.09.05.00.1"),
    (&["hip joint", "ottobock"], &[], "23.06.01.00.1"),
    (&["hip joint", "otto bock"], &[], "23.06.01.00.1"),
    (&["heel relief orthosis", "ottobock"], &[], "26.01.04.02.1"),
    (&["heel relief orthosis", "otto bock"], &[], "26.01.04.02.1"),
    (&["shoe stirrup", "ottobock"], &[], "23.02.01.00.1"),
    (&["shoe stirrup", "otto bock"], &[], "23.02.01.00.1"),
    (&["17ad300", "ottobock"], &[], "23.02.01.00.1"),
    (&["17ad300", "otto bock"], &[], "23.02.01.00.1"),
    (&["e-mag", "ottobock"], &[], "23.04.01.00.1"),
    (&["e-mag", "otto bock"], &[], "23.04.01.00.1"),
    (&["freewalk", "ottobock"], &[], "23.04.01.00.1"),
    (&["freewalk", "otto bock"], &[], "23.04.01.00.1"),
    (&["free walk", "ottobock"], &[], "23.04.01.00.1"),
    (&["free walk", "otto bock"], &[], "23.04.01.00.1"),
    // Mediroyal Nordic AB (13.11.2026, maintainer): serial prefab orthoses and
    // supports had scored onto the ch. 23 MASSORTHESEN codes. Prefab orthoses
    // go to ch. 22 by function, soft supports to the ch. 05 bandages. Order
    // matters: specific families before the bare body-region token.
    (&["post-op", "mediroyal"], &[], "22.04.04.00.1"),
    (&["knee immo", "mediroyal"], &[], "22.04.03.00.1"),
    (&["liga x rom", "mediroyal"], &[], "22.04.02.00.1"),
    (&["liga", "mediroyal"], &[], "22.04.01.00.1"),
    (&["hinged knee", "mediroyal"], &[], "22.04.01.00.1"),
    (&["patella lux", "mediroyal"], &[], "05.04.13.00.1"),
    (&["patella tendon", "mediroyal"], &[], "22.04.10.00.1"),
    (&["patellatendon", "mediroyal"], &[], "22.04.10.00.1"),
    (&["knee strap", "mediroyal"], &[], "22.04.10.00.1"),
    (&["patella", "mediroyal"], &[], "05.04.12.00.1"),
    (&["knee", "mediroyal"], &["hinge", "ice wrap"], "05.04.10.00.1"),
    (&["armis", "mediroyal"], &[], "22.02.02.00.1"),
    (&["crx", "ankle", "mediroyal"], &[], "22.02.02.00.1"),
    (&["ankle", "mediroyal"], &["ice wrap"], "05.02.10.00.1"),
    (&["finger", "spring", "mediroyal"], &["edema"], "22.06.05.00.1"),
    (&["finger", "mediroyal"], &["edema"], "22.06.01.00.1"),
    (&["srx", "universal wrist", "mediroyal"], &[], "05.07.10.00.1"),
    (&["tfcc", "mediroyal"], &[], "22.07.01.00.1"),
    (&["wrist", "mediroyal"], &[], "22.07.01.00.1"),
    (&["ulnar", "elbow", "mediroyal"], &[], "22.08.03.00.1"),
    (&["ulnar", "mediroyal"], &[], "22.07.01.00.1"),
    (&["epi elbow", "mediroyal"], &[], "22.08.06.00.1"),
    (&["tennis elbow", "mediroyal"], &[], "22.08.06.00.1"),
    (&["elbow", "mediroyal"], &["ice wrap"], "05.08.05.00.1"),
    (&["humerus fracture", "mediroyal"], &[], "23.24.01.00.1"),
    (&["shoulder immo", "mediroyal"], &[], "22.09.01.00.1"),
    (&["erix", "shoulder", "mediroyal"], &[], "22.09.02.00.1"),
    (&["shoulder", "mediroyal"], &["ice wrap"], "05.09.05.00.1"),
    // Ch. 22 audit (13.11.2026, maintainer): PRIM serial orthoses and supports off the
    // ch. 23 Massorthesen codes. Company token "prim, s.a." so PRIMecare & co. never fire.
    (&["swash", "joint set", "prim, s.a."], &[], "22.05.02.00.1"),
    (&["hyperextension", "prim, s.a."], &[], "22.13.02.00.1"),
    (&["spinair sp500", "prim, s.a."], &[], "22.15.01.00.1"),
    (&["dropfoot", "prim, s.a."], &[], "22.03.05.00.1"),
    (&["multipositional ankle", "prim, s.a."], &[], "22.03.04.00.1"),
    (&["immobilizing splint", "prim, s.a."], &[], "22.02.04.00.1"),
    (&["ankle brace splint", "prim, s.a."], &[], "22.02.01.00.1"),
    (&["medio lateral ankle", "prim, s.a."], &[], "22.02.01.00.1"),
    (&["ankle brace w/stays", "prim, s.a."], &[], "22.02.02.00.1"),
    (&["maleolar pad", "prim, s.a."], &[], "05.02.12.00.1"),
    (&["ankle", "prim, s.a."], &[], "05.02.10.00.1"),
    (&["rom knee", "prim, s.a."], &[], "22.04.02.00.1"),
    (&["semi open rom", "prim, s.a."], &[], "22.04.02.00.1"),
    (&["rom e-sense", "prim, s.a."], &[], "22.04.02.00.1"),
    (&["knee brace splint", "prim, s.a."], &[], "22.04.03.00.1"),
    (&["knee immobilizer", "prim, s.a."], &[], "22.04.03.00.1"),
    (&["knee", "centric", "prim, s.a."], &[], "22.04.01.00.1"),
    (&["genu-recurvatum", "prim, s.a."], &[], "22.04.01.00.1"),
    (&["mpk knee", "prim, s.a."], &["immobilizer"], "22.04.01.00.1"),
    (&["knee", "stays", "prim, s.a."], &[], "05.04.13.00.1"),
    (&["knee", "prim, s.a."], &[], "05.04.10.00.1"),
    (&["finger extensor", "prim, s.a."], &[], "22.06.05.00.1"),
    (&["hallux valgus", "prim, s.a."], &[], "22.01.01.00.1"),
    (&["toe aligner", "prim, s.a."], &[], "22.01.01.00.1"),
    (&["thumb abduction", "prim, s.a."], &[], "22.07.01.00.1"),
    (&["thumb inmobilizer", "prim, s.a."], &[], "22.07.01.00.1"),
    (&["wrist", "inmobilization", "prim, s.a."], &[], "22.07.03.00.1"),
    (&["wrist", "prim, s.a."], &["elastic", "bandage"], "22.07.01.00.1"),
    (&["post-op elbow", "prim, s.a."], &[], "22.08.04.00.1"),
    (&["elbow", "prim, s.a."], &[], "05.08.05.00.1"),
    (&["abduction", "prim, s.a."], &[], "22.09.03.00.1"),
    (&["immobilizing strap", "prim, s.a."], &[], "22.09.01.00.1"),
    (&["sling", "prim, s.a."], &["forearm sling"], "22.09.01.00.1"),
    (&["hsafe", "prim, s.a."], &[], "22.09.02.00.1"),
    (&["shoulder", "prim, s.a."], &[], "05.09.05.00.1"),
    // Ch. 22 audit, part 4 — Laboratoria Bota (16.11.2026, maintainer): Bota files its
    // supports as EMDN elastic compression bandages, so they go to the ch. 05 bandage
    // positions; only the splint-type products (Stabilising Orthosis, Digifix, the tennis-
    // elbow clasp) go to ch. 22. "+ velcro" / silicone pad read as Funktionselement / Pelotte.
    // Family tokens, not bare body regions, so unapproved Bota lines are not swept in.
    (&["stabilising orthosis ankle", "laboratoria bota"], &[], "22.02.01.00.1"),
    (&["stabilising orthosis knee", "laboratoria bota"], &[], "22.04.03.00.1"),
    (&["ankle", "velcro", "bota plus", "laboratoria bota"], &[], "05.02.13.00.1"),
    (&["botalastic", "velcro", "ankle", "laboratoria bota"], &[], "05.02.13.00.1"),
    (&["ankle 930", "laboratoria bota"], &[], "05.02.13.00.1"),
    (&["ankle brace", "bota plus", "laboratoria bota"], &[], "05.02.10.00.1"),
    (&["botasol ankle", "laboratoria bota"], &[], "05.02.10.00.1"),
    (&["knee support", "bota plus", "laboratoria bota"], &[], "05.04.10.00.1"),
    (&["botasol knee", "laboratoria bota"], &[], "05.04.10.00.1"),
    (&["df knee 4000", "laboratoria bota"], &[], "05.04.13.00.1"),
    (&["correction patella", "laboratoria bota"], &[], "05.04.13.00.1"),
    (&["digifix finger mallet", "laboratoria bota"], &[], "22.06.03.00.1"),
    (&["digifix finger cot", "laboratoria bota"], &[], "22.06.01.00.1"),
    (&["hand wrist brace", "thumb", "laboratoria bota"], &[], "05.07.11.00.1"),
    (&["hand wrist brace", "laboratoria bota"], &[], "05.07.10.00.1"),
    (&["tennis elbow sport", "laboratoria bota"], &[], "22.08.06.00.1"),
    (&["elbow 820", "laboratoria bota"], &[], "05.08.09.00.1"),
    (&["elbow brace", "pelotte", "bota plus", "laboratoria bota"], &[], "05.08.09.00.1"),
    (&["elbow 810", "laboratoria bota"], &[], "05.08.07.00.1"),
    (&["elbow 800", "laboratoria bota"], &[], "05.08.05.00.1"),
    (&["elbota", "laboratoria bota"], &[], "05.08.05.00.1"),
    (&["elbow brace", "bota plus", "laboratoria bota"], &[], "05.08.05.00.1"),
    (&["botasol elbow", "laboratoria bota"], &[], "05.08.05.00.1"),
    (&["shoulder 700", "laboratoria bota"], &[], "05.09.05.00.1"),
    (&["botasol shoulder", "laboratoria bota"], &[], "05.09.05.00.1"),
    // TensCare stimulators (16.11.2026) scored to the electrode position 09.02.01.02.
    (&["perfect tens", "tenscare"], &[], "09.02.01.01.1"),
    (&["sports tens", "tenscare"], &[], "09.02.01.01.1"),
    // Ch. 22 audit, part 5 — Aspen Medical Products (16.11.2026, maintainer).
    (&["m2 afo", "aspen medical products"], &[], "22.03.05.00.1"),
    (&["hinged knee", "aspen medical products"], &[], "22.04.01.00.1"),
    (&["rom knee", "aspen medical products"], &[], "22.04.02.00.1"),
    (&["ci knee", "aspen medical products"], &["accy", "stop frame"], "22.04.01.00.1"),
    (&["paladin xt", "aspen medical products"], &[], "22.04.01.00.1"),
    (&["oa knee", "aspen medical products"], &[], "22.04.02.00.1"),
    (&["hyperextension", "tlso", "aspen medical products"], &[], "22.13.02.00.1"),
    (&["tlso", "aspen medical products"], &["ctlso", "cto", "cervical", "upgrade", "replacement", "panel", "strap", "accy", "scolio"], "22.15.01.00.1"),
    (&["hinged wrist", "aspen medical products"], &[], "22.07.02.00.1"),
    // Ch. 22 audit, part 6 — Span Link (16.11.2026, maintainer); XcelTrax walkers per the walker policy.
    (&["xcel", "span link"], &["replacement"], "22.02.04.00.1"),
    (&["joynz ankle brace", "span link"], &[], "22.02.02.00.1"),
    (&["joynz ankle stirrup", "span link"], &[], "22.02.01.00.1"),
    (&["oa lite", "span link"], &[], "22.04.02.00.1"),
    (&["talarmade oa", "span link"], &[], "22.04.02.00.1"),
    (&["joynz knee rom", "span link"], &[], "22.04.02.00.1"),
    (&["joynz knee brace pro", "span link"], &[], "22.04.01.00.1"),
    (&["tlso", "span link"], &["ctlso", "cto", "cervical"], "22.15.01.00.1"),
    (&["alufoam", "span link"], &[], "22.06.03.00.1"),
    (&["joynz shoulder immobilizer", "span link"], &[], "22.09.01.00.1"),
    // Ch. 22 audit, part 7 — Orthobroker BraceID (16.11.2026, maintainer). Orthobroker files one
    // deviceName per product group (Ankle Stirrup-Junior Air, 0 deg Knee Immobiliser-40, Embrace
    // Wrist — Small Right, OrthoSling Single Unit) on every row of that group, so these pins key on
    // trade-name tokens, specific families before the group token, with stop-words for siblings.
    (&["tri-step", "orthobroker"], &[], "22.02.10.00.1"),
    (&["ortho wedge shoe", "orthobroker"], &[], "26.01.04.02.1"),
    (&["ankle wrap bandage", "orthobroker"], &[], "05.02.10.00.1"),
    (&["ankle stirrup", "orthobroker"], &["walker", "tri-step", "wedge", "wrap"], "22.02.01.00.1"),
    (&["cool rom", "orthobroker"], &[], "22.04.02.00.1"),
    (&["post-op rom", "orthobroker"], &[], "22.04.04.00.1"),
    (&["ptkd", "orthobroker"], &[], "22.04.03.00.1"),
    (&["functional knee", "orthobroker"], &[], "22.04.01.00.1"),
    (&["preserver knee", "orthobroker"], &[], "22.04.02.00.1"),
    (&["oa knee orthosis", "orthobroker"], &[], "22.04.02.00.1"),
    (&["spiral stay", "orthobroker"], &[], "05.04.13.00.1"),
    (&["with hinge", "orthobroker"], &[], "22.04.01.00.1"),
    (&["knee immobiliser", "orthobroker"], &["replacement"], "22.04.03.00.1"),
    (&["stack finger splint", "orthobroker"], &[], "22.06.03.00.1"),
    (&["embrace wrist", "orthobroker"], &["thumb", "d-ring", "spica", "carpi", "finger"], "22.07.01.00.1"),
    (&["epicondylitis elbow strap", "orthobroker"], &[], "22.08.06.00.1"),
    (&["rom elbow", "orthobroker"], &[], "22.08.04.00.1"),
    (&["pillow 15", "orthobroker"], &[], "22.09.03.00.1"),
    (&["shoulder immobiliser", "orthobroker"], &[], "22.09.01.00.1"),
    (&["lumbo sacral orthosis", "orthobroker"], &["panel"], "22.15.01.00.1"),
    // Ch. 22 audit, part 8 — BSN medical Actimove / Tricodur (17.11.2026, maintainer). All 73 rows
    // on ch. 23 were serial supports and immobilisers. BSN files the family in the deviceName
    // (trade name is just "Actimove"), so the pins key on it; pads / straps / stays are readings
    // from the product lines, not stated in the rows.
    (&["talocast", "bsn medical"], &[], "22.02.01.00.1"),
    (&["talomotion", "bsn medical"], &[], "05.02.14.00.1"),
    (&["criss-cross", "bsn medical"], &[], "05.02.13.00.1"),
    (&["ankle support", "bsn medical"], &[], "05.02.10.00.1"),
    (&["4 stays", "bsn medical"], &[], "05.04.13.00.1"),
    (&["genumotion", "bsn medical"], &[], "05.04.13.00.1"),
    (&["knee support", "bsn medical"], &["stabilizer", "thigh"], "05.04.10.00.1"),
    (&["wrist stabilizer", "bsn medical"], &[], "05.07.11.00.1"),
    (&["epimotion", "bsn medical"], &[], "05.08.09.00.1"),
    (&["pressur pad", "bsn medical"], &[], "05.08.09.00.1"),
    (&["es elbow support", "bsn medical"], &[], "05.08.05.00.1"),
    (&["gilchrist", "bsn medical"], &[], "22.09.01.00.1"),
    (&["umerus", "bsn medical"], &[], "22.09.01.00.1"),
    // BSN JOBST compression garments (17.11.2026, maintainer). The rows state class, Lower /
    // Upper, RTW (ready-made) vs MTM (made-to-measure) and the knit family, but never the length,
    // so round-knit stockings take the calf position as accepted default (the SIGVARIS Compreflex
    // precedent). Elvarex and Bellavar are flat-knit -> 17.15 (made-to-measure only, so Bellavar
    // RTW stays unmatched). CCL1 (not a Pflichtleistung) and the US-scale Relax line stay
    // unmatched via the stop-words.
    (&["ulcercare", "bsn jobst"], &[], "17.05.01.00.1"),
    // KOB "Short Stretch Compression Bandage" (17.11.2026) had scored to 17.15.03 (flat-knit arm, nach
    // Mass) -> Kurzzug compression bandage; no width stated, narrowest (6 cm) as accepted default.
    (&["short stretch compression bandage", "kob gmbh"], &[], "17.30.01.01.1"),
    // KOB long-stretch bandages 656 fine / 666 forte -> Langzug; no width stated, 8 cm as default.
    (&["long stretch compression bandage", "kob gmbh"], &[], "17.30.01.10.1"),
    // Bard hydrogel-coated Foley (indwelling) catheters had scored to a hydrogel wound dressing.
    // Lubri-Sil is an all-silicone Foley; the tray name also lists latex Biocath (12.12.2026).
    (&["foley catheter", "lubri-sil uriplan", "c. r. bard"], &[], "15.11.10.00.1"),
    (&["foley catheter", "all-silicone", "c. r. bard"], &[], "15.11.10.00.1"),
    (&["foley catheter", "latex", "c. r. bard"], &["silicone"], "15.11.01.00.1"),
    // Bard BIOCATH = hydrogel-coated latex Foley (latex not stated in the row — a reading from the product line), 19.11.2026.
    (&["foley catheter", "biocath", "c. r. bard"], &["silicone"], "15.11.01.00.1"),
    (&["bellavar", "mtm", "bsn jobst"], &["ccl1"], "17.15.01.00.1"),
    (&["elvarex", "glove", "bsn jobst"], &["ccl1"], "17.15.02.00.1"),
    (&["elvarex", "upper", "bsn jobst"], &["ccl1"], "17.15.03.00.1"),
    (&["elvarex", "lower", "bsn jobst"], &["ccl1"], "17.15.01.00.1"),
    (&["ccl3", "lower", "mtm", "bsn jobst"], &["bellavar", "elvarex"], "17.03.01.02.1"),
    (&["ccl2", "lower", "mtm", "bsn jobst"], &["bellavar", "elvarex"], "17.02.01.02.1"),
    (&["ccl2", "lower", "rtw", "bsn jobst"], &["bellavar", "elvarex"], "17.02.01.01.1"),
    // BSN FarrowWrap adjustable wrap systems -> 17.06.01 medizinisch adaptives Kompressionssystem.
    // "LG FT TH KN" names leg, foot, thigh and knee together -> Wade as accepted default.
    // Gauntlet (no hand position) and liners (included in the system position) stay unmatched.
    (&["farrowwrap", "arm", "bsn medical"], &["liner", "gauntlet"], "17.06.01.00.1"),
    (&["farrowwrap", "lg ft th", "bsn medical"], &["liner", "gauntlet"], "17.06.01.02.1"),
    // Ch. 22 audit, part 9 — Shanae Servicios Geriatricos (IVF Hartmann DermaPlast ACTIVE,
    // serial supports and orthoses; maintainer 18.11.2026). The deviceName is the generic
    // EMDN term, so the trade-name family decides; "plus" before the plain variant.
    // Readings from the product line: Soft = elastic, Soft plus = with pad(s).
    (&["dermaplast active", "malleo soft plus", "shanae"], &[], "05.02.12.00.1"),
    (&["dermaplast active", "malleo soft", "shanae"], &[], "05.02.10.00.1"),
    (&["dermaplast active", "malleo pro", "shanae"], &[], "22.02.01.00.1"),
    (&["dermaplast active", "genu soft plus", "shanae"], &[], "05.04.12.00.1"),
    (&["dermaplast active", "genu soft", "shanae"], &[], "05.04.10.00.1"),
    (&["dermaplast active", "epi soft plus", "shanae"], &[], "05.08.07.00.1"),
    (&["dermaplast active", "epi soft", "shanae"], &[], "05.08.05.00.1"),
    (&["dermaplast active", "epi spot", "shanae"], &[], "22.08.06.00.1"),
    (&["dermaplast active", "manu soft plus", "shanae"], &[], "05.07.11.00.1"),
    (&["dermaplast active", "manu soft universal", "shanae"], &[], "05.07.10.00.1"),
    (&["dermaplast active", "manu universal", "shanae"], &[], "22.07.01.00.1"),
    (&["dermaplast active", "manu easy", "shanae"], &[], "22.07.01.00.1"),
    (&["dermaplast active", "manu pro", "shanae"], &[], "22.07.01.00.1"),
    (&["dermaplast active", "rhizo soft", "shanae"], &[], "05.07.01.00.1"),
    (&["dermaplast active", "rhizo pro", "shanae"], &[], "22.07.01.00.1"),
    (&["dermaplast active", "uni belt abdomen", "shanae"], &[], "05.11.10.00.1"),
    (&["dermaplast active", "uni belt thorax", "shanae"], &[], "05.13.02.00.1"),
    // Ch. 22 audit, part 10 — BioSkin Cropper Medical (Skintech serial supports; maintainer
    // 18.11.2026). Re-route only: the families below were all on ch. 23; specific before generic.
    (&["hinged knee sleeve", "bioskin"], &[], "22.04.01.00.1"),
    (&["knee sleeve", "straps", "bioskin"], &["hinged"], "05.04.13.00.1"),
    (&["knee sleeve", "bioskin"], &["hinged"], "05.04.10.00.1"),
    (&["ankle sleeve wrap", "bioskin"], &[], "05.02.13.00.1"),
    (&["sto ankle brace", "bioskin"], &[], "22.02.02.00.1"),
    (&["tennis elbow band", "bioskin"], &[], "22.08.06.00.1"),
    (&["tennis elbow sleeve", "bioskin"], &[], "05.08.09.00.1"),
    (&["standard elbow sleeve", "bioskin"], &[], "05.08.05.00.1"),
    // Ch. 22 audit, part 11 — Breg DOC serial braces (maintainer 18.11.2026, no recall intended).
    (&["tscope hip", "breg"], &[], "22.05.02.00.1"),
    (&["elbow po tscope", "breg"], &[], "22.08.04.00.1"),
    (&["elbow brace hex", "breg"], &[], "22.08.04.00.1"),
    (&["wrist lacer", "breg"], &[], "22.07.01.00.1"),
    (&["shoulder abduction pillow", "breg"], &[], "22.09.03.00.1"),
    // Ch. 22 audit, part 12 — Achim Ruthner serial elbow splints (maintainer 18.11.2026):
    // ROM hinge -> adjustable immobilisation; "lang" (no hinge stated) -> fixed position.
    (&["ellenbogenschiene rom", "achim ruthner"], &[], "22.08.04.00.1"),
    (&["ellenbogenschiene lang", "achim ruthner"], &[], "22.08.03.00.1"),
    // Ch. 22 audit, part 13 — Catell AB arm slings (maintainer 18.11.2026). Standard sling
    // follows the corpus precedent on 05.10.01 (open question: 05.10.01 is the child position).
    (&["armsling abduction", "catell"], &[], "22.09.03.00.1"),
    (&["armsling standard", "catell"], &[], "05.10.01.00.1"),
    // Ch. 22 audit, part 14 — thuasne serial OA unloader knee brace (sizes 1A–4B), maintainer 18.11.2026.
    (&["knee osteoarthritis brace", "thuasne"], &[], "22.04.02.00.1"),
    // Ch. 22 audit, part 15 — Bauerfeind SofTec Dorso serial TLSO (adjustable back shell; Smartspine TLSO
    // precedent), off 23.10.01 Rumpf-Orthesen; also recall of the hip-loop-less Short / Long Titan rows. Maintainer 19.11.2026.
    (&["softec dorso", "bauerfeind"], &[], "22.15.02.00.1"),
    // Ch. 22 audit, part 16 — Camp Scandinavia VISSION shoulder orthosis (6 sizes), off 23.25.01; maintainer 19.11.2026
    // chose 22.09.03 (Schulterabduktionsorthese) over the immobilisation position 22.09.01.
    (&["vission shoulder orthosis", "camp scandinavia"], &[], "22.09.03.00.1"),
    // Ch. 22 audit, part 18 — Turtlebrace prefab rigid-shell braces, maintainer 19.11.2026: SMO ankle brace off 23.02.01,
    // infant / pediatric wrist braces off 05.07.10 (elastic bandage — these are thermoplastic shells).
    (&["smo ankle brace", "turtlebrace"], &[], "22.02.02.00.1"),
    (&["wrist brace", "turtlebrace"], &[], "22.07.01.00.1"),
    // NOBAMED Paul Danz AG first-aid / dressing catalogue, maintainer 19.11.2026: net and terry tubular bandages and
    // finger cots had scored to ch. 23 orthosis codes by their body-region size names; RUDAMED elastic to Tape elastisch.
    (&["nobanetz", "nobamed"], &[], "35.01.08.20.1"),
    (&["nobalinge", "nobamed"], &[], "35.01.14.10.1"),
    (&["nobafrott", "nobamed"], &[], "35.01.08.01.1"),
    (&["rudamed", "elastisch", "nobamed"], &[], "35.01.07.01.1"),
    // Daily 19.11.2026: Allenspach foam knee positioning splint (EMDN knee orthoses) had scored to 17.30.15 Pelotte
    // Schaumstoff; TZMO re-filed a Seni Active pants row without deviceName as "Elastische Einwegunterwäsche" -> elastic bandage.
    // stop-word "schutzh": the PUR protective covers for the splint (EMDN medical cushions) are accessories. 24.11.2026.
    (&["schaumstoff-lagerungsschiene", "allenspach"], &["schutzh"], "22.04.03.00.1"),
    (&["elastische einwegunterw", "tzmo"], &["mittlere"], "15.01.03.00.1"),
    // Daily 20.11.2026: Symmetric Designs "Headmaster Collar" (serial cervical collar, EMDN cervical spine orthoses,
    // deviceName "Truncal Orthoses") had scored to 23.21.01 Hand-Orthesen; Allenspach "Gilet-Orthopädie PRO" (shoulder
    // immobilisation vest, EMDN upper-extremity orthoses) to 23.21.01. Readings from the product names, maintainer-approved 24.11.2026.
    (&["headmaster collar", "symmetric designs"], &[], "22.12.01.00.1"),
    (&["gilet-orthop", "allenspach"], &[], "22.09.01.00.1"),
    // Daily 23.11.2026: 3M Nexcare finger plaster (adhesive dressing with pad) -> 23.20.01 Finger-Orthesen (the Flawa
    // precedent); KMINA post-op shoes -> 23.21.01 and walker boots (GloboPed / walker policy); Brownmed IMAK elastic
    // elbow sleeve -> 23.23.01 Massorthesen (Hartmann DermaPlast Compress gauze: see the DermaPlast block).
    (&["finger plaster", "3m deutschland"], &[], "35.01.10.10.1"),
    (&["postoperativer schuh", "improving mobility"], &[], "26.01.04.02.1"),
    (&["walker boot", "improving mobility"], &[], "22.02.04.00.1"),
    (&["arthritis elbow sleeve", "brownmed"], &[], "05.08.05.00.1"),
    // Anita Dr. Helbig (Anita care), 23.11.2026, maintainer decision (the Trulife ch. 24 precedent): external breast
    // prostheses (EMDN Y063018) -> definitive Brust-Exoprothese; the post-mastectomy bras filed as "Accessories" (incl.
    // Lymph O Fit inserts) and the prosthetic swimwear (EMDN Y063099) -> Brust-Exoprothesen-BH und Zubehör; BabyBelt /
    // BabyBelt+ maternity support belts -> 05.11.06. Compression bras, the other body bandages (Florence, Basic,
    // Ontario, Medical Garments) and the lymph garments stay unmatched.
    (&["breast prostheses, external", "helbig"], &[], "24.02.01.00.1"),
    (&["prosthetic swimwear", "helbig"], &[], "24.02.01.01.1"),
    (&["accessories", "helbig"], &["compression bra", "lymph drainage"], "24.02.01.01.1"),
    (&["babybelt", "helbig"], &[], "05.11.06.00.1"),
    // Daily 24.11.2026 (ch. 22 audit policy, serial products off the ch. 23 Massorthesen codes): Allenspach "Hip Spica AL
    // Hüftbandage" S–XXL (EMDN hip orthoses) 23.10.01 -> Hüft-Kompressionsbandage (the CoxaTrain precedent; ch. 22 has
    // only the adjustable hip orthosis 22.05.02); "Shoulder Immobiliser with Shape" 23.25.01 -> 22.09.01. Maintainer-approved.
    (&["hip spica", "allenspach"], &[], "05.06.02.00.1"),
    (&["shoulder immobiliser", "allenspach"], &[], "22.09.01.00.1"),
    // 25.11.2026, same policy: "Shoulder Abduction Pillow 30°-45°" -> 22.09.03 (the Breg / PRIM precedent) and the
    // "Shoulder NRS" arm-pocket shoulder orthosis -> 22.09.01; both had scored to 23.25.01. Readings.
    (&["shoulder abduction pillow", "allenspach"], &[], "22.09.03.00.1"),
    (&["shoulder nrs", "allenspach"], &[], "22.09.01.00.1"),
    // 26.11.2026, same policy: "Shoulder Sling PRO" / "PRO PED" (adult / child shoulder slings) 23.25.01 -> 22.09.01.
    // A reading. Its "Armtraggurte - Erwachsene" rows score to 05.10.02 by themselves and stay.
    (&["shoulder sling pro", "allenspach"], &[], "22.09.01.00.1"),
    // 26.11.2026, W. Söhngen (aluderm first-aid plasters, EMDN M040101 adhesive dressings with pad): the
    // "Pflasterverband elastisch / stabil / detectable" strips and finger dressings had scored to 17.30.01.01 Elastische
    // Binden Kompression, 22.06.01 / 23.20.01 Finger-Orthesen and 05.20.04 Tape elastisch; the children's elbow / knee
    // dressing to 23.23.01. All are Schnellverbände (the WUNDmed / Flawa precedent). Also recall for the same families.
    (&["pflaster/fingerverbaende/strips", "soehngen"], &[], "35.01.10.10.1"),
    (&["pflaster fingerverbaende/strips", "soehngen"], &[], "35.01.10.10.1"),
    (&["pflasterverband", "soehngen"], &[], "35.01.10.10.1"),
    (&["wundpflaster", "soehngen"], &[], "35.01.10.10.1"),
    (&["alufinger", "soehngen"], &[], "35.01.10.10.1"),
    (&["knieverband", "soehngen"], &[], "35.01.10.10.1"),
    // 26.11.2026, Meditrade (German dressings wholesaler, all "non-sterile"): BeeSana / Rogg / PARAM gauze compresses had
    // scored to 99.50.15 Tablettenmörser and 99.30.03.01 Set mit Schlitzkompresse, the Vlieskompressen to the sterile
    // 35.01.01.01 -> the unsterile Falt- und Vlieskompressen block (size refinement picks the sibling); cohesive
    // bandages -> 35.01.07.20 kohäsiv (the Kalff precedent); ABE Fixiervlies off 15.16.99.01 Urinalkondom-Klebestreifen
    // -> 35.01.09.30 Fixationsvlies; ABE Kurzzug compression bandages off 17.15.03 -> 17.30.01.01 (the KOB precedent).
    (&["mullkompresse", "meditrade"], &[], "35.01.01.20.1"),
    (&["schlitzkompresse", "meditrade"], &[], "35.01.01.20.1"),
    (&["vlieskompresse", "meditrade"], &[], "35.01.01.20.1"),
    (&["kohaesiv", "meditrade"], &[], "35.01.07.20.1"),
    (&["fixiervlies", "meditrade"], &[], "35.01.09.30.1"),
    (&["kurzzug", "meditrade"], &[], "17.30.01.01.1"),
    // 27.11.2026 (maintainer): EUROPEAN PHARMA GROUP "InsuJet" needle-free insulin injector,
    // its nozzles and adapters (held since 26.11., had scored to 03.07.09.11
    // Sicherheits-Injektionskanüle) -> 03.05.20 Injektionshilfegerät; accessories ride the
    // device position (the Omnipod / YpsoPump precedent).
    (&["insujet"], &[], "03.05.20.00.1"),
    // 30.11.2026: tic Medizintechnik SaneoTENS stimulator and its electrode cable had scored to
    // 09.02.01.02 (electrode); the device goes to the Gerät position (the TensCare precedent),
    // the cable to the Kabel position.
    (&["saneotens", "tic medizintechnik"], &["cable"], "09.02.01.01.1"),
    (&["cable for tens", "tic medizintechnik"], &[], "09.02.01.03.1"),
    // 01.12.2026: flawa iQ first-aid refill "Modul Pflaster" (elastic plaster strips) scored to
    // 05.20.04 Tape elastisch -> Schnellverband (the Flawa / WUNDmed precedent).
    (&["modul pflaster", "flawa iq"], &[], "35.01.10.10.1"),
    // 01.12.2026: TZMO Matopat unsterile gauze / nonwoven compresses sat on the sterile
    // 35.01.01.0x positions -> the unsterile block (the Meditrade precedent; size refinement
    // picks the sibling).
    (&["kompresse", "unsteril", "matopat"], &[], "35.01.01.20.1"),
    // 01.12.2026, Heinrich Caroli (orthotics catalogue, ~3,500 rows): "Peroneus-Orthese" scored
    // to 23.21.01 Hand-Orthesen -> 22.03.05 Fussheber-Orthese (verbatim, the Ottobock 28U90
    // precedent); "TorsoPostOp … Elastische Stützbandage" scored to 17.30.01.01 Elastische Binden
    // -> 05.11.10 Leib-/Rumpf-Bandage; "ManusPro SLING" wrist straps (EMDN wrist orthoses, 5 / 7 cm
    // width) scored to 23.10.01 Rumpf-Orthesen -> 05.07.10 elastische Handgelenk-Bandage (a
    // reading, the Bauerfeind wrist-strap precedent).
    (&["peroneus-orthese", "caroli"], &[], "22.03.05.00.1"),
    (&["peroneusorthese", "caroli"], &[], "22.03.05.00.1"), // Fusshebeschiene nach Eichler, Heidelberger Winkel
    (&["torsopostop", "caroli"], &[], "05.11.10.00.1"),
    (&["manuspro sling", "caroli"], &[], "05.07.10.00.1"),
    // 03.12.2026: Medical Specialties ASO W/STAYS / EVO lace-up ankle braces (EMDN passive AFO)
    // scored to 23.02.01 (Massorthesen) -> 22.02.02 (the PRIM "w/ stays" precedent, a reading);
    // arthroven "Arthrosan ORIGINAL Fussheberorthese" 23.21.01 -> 22.03.05 (verbatim); Perpedes
    // "CFO-Calcaneusfrakturorthese, komplett montiert" 23.21.01 -> 22.03.03 Fuss-Orthese zur
    // Immobilisierung (a reading); Dr. Paul Koch Stack- / Frosch-finger splints and Fingerhülsen
    // had scored to 99.01.01.01 Arm-Lagerungsschiene -> 22.06.03 / 22.06.01 (the Orthobroker Stack
    // and Mediroyal finger precedents); Thysol CureTape pre-cut kinesiology tapes sat on orthosis
    // codes -> 05.20.04 Tape elastisch.
    (&["foot and ankle braces", "medical specialties"], &[], "22.02.02.00.1"),
    (&["arthrosan", "arthroven"], &[], "22.03.05.00.1"),
    (&["calcaneusfrakturorthese", "perpedes"], &[], "22.03.03.00.1"),
    (&["stack", "paul koch"], &[], "22.06.03.00.1"),
    (&["froschfingerschiene", "paul koch"], &[], "22.06.03.00.1"),
    (&["fingerhuelse", "paul koch"], &[], "22.06.01.00.1"),
    (&["curetape", "thysol"], &["beauty", "sensorpatch", "sensor patch"], "05.20.04.00.1"), // facial "Beauty" tape and CGM over-patches are not therapy tape
    // 27.11.2026: Allenspach "Clavicle Brace PRO Rucksackverband" scored to 23.21.01
    // Hand-Orthesen; MiGeL names it verbatim. "Air Knee Brace PED 40 cm / 0°" (a
    // fixed-angle knee immobiliser, a reading) scored to 23.04.01 (Massorthesen).
    (&["clavicle brace", "allenspach"], &[], "22.09.05.00.1"),
    (&["air knee brace", "allenspach"], &[], "22.04.03.00.1"),
    // 04.12.2026: wrong codes in the day's filings (readings, the ch. 22 audit policy).
    // Medical Specialties "Wrist Lacer" 23.21.01 -> 22.07.01 (the Breg Wrist Lacer precedent);
    // Chrisofix "Daumenmetacarpal orthese" 23.21.01 -> 22.07.01 (the Rhizo Pro precedent);
    // Curan hydrogel-coated intermittent catheters sat on 35.05.09.01 Hydrogel (a wound
    // dressing) -> 15.10.05 einsatzbereiter Einmalkatheter / closed system with bag 15.10.06;
    // DermaPlast Aqua finger 23.20.01 -> 35.01.10.10 (the finger-plaster precedent);
    // MIXED.Industries bandage wraps on ch. 23 -> ch. 05 elastic bandages, its elbow crutch
    // 23.23.01 -> 10.01.01; Wernli Lundatex cohesive compression bandage / system 17.15.03
    // (made-to-measure arm) -> 17.30.01.32 / .30; TZMO Matofix kohäsive Bandage 17.30.01.03
    // (compression) -> 35.01.07.20 kohäsiv (the Kalff precedent); Fuhrmann unsterile compresses
    // sat on the sterile block and sterile slit compresses on the unsterile one (the Meditrade
    // precedent; size refinement picks the sibling); Medela Symphony (hospital-grade electric
    // rental pump) 01.01.01 handbetrieben -> 01.01.03.00.2 Miete.
    (&["wrist lacer", "medical specialties"], &[], "22.07.01.00.1"),
    (&["daumenmetacarpal orthese", "chrisofix"], &[], "22.07.01.00.1"),
    (&["hydrogel coated", "curan", "closed system"], &[], "15.10.06.00.1"),
    (&["hydrogel coated", "curan"], &[], "15.10.05.00.1"),
    (&["aqua finger", "paul hartmann"], &[], "35.01.10.10.1"),
    (&["bandage wrap ankle", "mixed.industries"], &[], "05.02.10.00.1"),
    (&["bandage wrap knee", "mixed.industries"], &[], "05.04.10.00.1"),
    (&["bandage wrap elbow", "mixed.industries"], &[], "05.08.05.00.1"),
    (&["elbow crutch", "mixed.industries"], &[], "10.01.01.00.1"),
    (&["lundatex compression system", "wernli"], &[], "17.30.01.30.1"),
    (&["lundatex compression bandage cohesive", "wernli"], &[], "17.30.01.32.1"),
    (&["matofix", "kohaesive", "tzmo"], &[], "35.01.07.20.1"),
    (&["kompresse", "unsteril", "fuhrmann"], &["mit roentgenkontrast", "intestinalbeutel", "rollrandkompresse", "saugkompresse"], "35.01.01.20.1"),
    (&["schlitzkompresse", "eo steril", "fuhrmann"], &[], "35.01.01.01.1"),
    (&["symphony breast pump", "medela"], &[], "01.01.03.00.2"),
    // 04.12.2026, Homed AG (HOMED / OMNIMED / TALE serial orthoses and bandages, ~440 rows)
    // scored to the ch. 23 Massorthesen codes. Readings from the product names, the ch. 22
    // audit policy, specific families before generic ones: Gilchrist / Gilet / Omo Davos /
    // Omo Deluxe -> 22.09.01, Clavicula -> 22.09.05, arm slings / arm strap / Mitella ->
    // 05.10.01 (the corpus convention for slings); abdominal supports -> 05.11.10, lumbar
    // bandage -> 05.14.01 (with pad 05.14.02), rib belt -> 05.13.02, hip bandage -> 05.06.02;
    // night splint -> 22.03.01, Omnishoe -> 26.01.04.02, ankle bandages -> 05.02.10 / crossed
    // panels 05.02.13; knee splints 0° / 15° and Post-OP Genu Fixation -> 22.04.03, knee
    // bandages -> 05.04.10, patella bandage -> 05.04.12; Intrinsic(-plus) splints -> 22.07.03,
    // Manu / RhizoFix / wrist bandage with splint -> 22.07.01, thumb support -> 05.07.01, wrist
    // cuff with thumb inclusion -> 05.07.11, other wrist bandages -> 05.07.10; Post-OP Epi ->
    // 22.08.03, tennis-elbow strap -> 22.08.06, epicondylitis bandage -> 05.08.07. Neck collars
    // (22.12.01) and ThoraFix (22.13.02) already score right.
    (&["gilchrist", "homed ag"], &[], "22.09.01.00.1"),
    (&["gilet", "homed ag"], &["addition"], "22.09.01.00.1"),
    (&["omo davos", "homed ag"], &[], "22.09.01.00.1"),
    (&["omo deluxe", "homed ag"], &[], "22.09.01.00.1"),
    (&["clavicula", "homed ag"], &[], "22.09.05.00.1"),
    (&["armsling", "homed ag"], &["replacement"], "05.10.01.00.1"),
    (&["arm strap", "homed ag"], &[], "05.10.01.00.1"),
    (&["mitella", "homed ag"], &[], "05.10.01.00.1"),
    (&["abdominal", "homed ag"], &[], "05.11.10.00.1"),
    (&["lumbosacral support with pad", "homed ag"], &[], "05.14.02.00.1"),
    (&["lumbofix", "homed ag"], &[], "05.14.01.00.1"),
    (&["protect back brace", "homed ag"], &[], "05.14.01.00.1"),
    (&["rib- belt", "homed ag"], &[], "05.13.02.00.1"),
    (&["hip bandage", "homed ag"], &[], "05.06.02.00.1"),
    (&["night splint", "homed ag"], &[], "22.03.01.00.1"),
    (&["omnishoe", "homed ag"], &[], "26.01.04.02.1"),
    (&["crossed panels", "homed ag"], &[], "05.02.13.00.1"),
    (&["protect ankle brace", "homed ag"], &[], "05.02.10.00.1"),
    (&["post-op genu", "homed ag"], &[], "22.04.03.00.1"),
    (&["knee support open", "homed ag"], &[], "05.04.10.00.1"),
    (&["knee splint", "homed ag"], &[], "22.04.03.00.1"),
    (&["patella bandage", "homed ag"], &[], "05.04.12.00.1"),
    (&["knee support closed", "homed ag"], &[], "05.04.10.00.1"),
    (&["knee bandage", "homed ag"], &[], "05.04.10.00.1"),
    (&["intrinsic", "homed ag"], &[], "22.07.03.00.1"),
    (&["ortho manu", "homed ag"], &[], "22.07.01.00.1"),
    (&["rhizofix", "homed ag"], &[], "22.07.01.00.1"),
    (&["wrist bandage with splint", "homed ag"], &[], "22.07.01.00.1"),
    (&["thumb support", "homed ag"], &[], "05.07.01.00.1"),
    (&["wrist cuff with thumb", "homed ag"], &[], "05.07.11.00.1"),
    (&["wrist", "homed ag"], &["with splint", "armsling", "intrinsic"], "05.07.10.00.1"),
    (&["post-op epi", "homed ag"], &[], "22.08.03.00.1"),
    (&["tennis elbow bandage", "homed ag"], &[], "22.08.06.00.1"),
    (&["epicondylitis bandage", "homed ag"], &[], "05.08.07.00.1"),
    // 08.12.2026 (readings, the ch. 22 audit policy): Chrisofix mouldable serial hand / finger /
    // elbow orthoses off the ch. 23 Massorthesen codes; Ottobock DTO dynamic trial orthosis
    // (a KAFO trial component, stays in ch. 23) off 23.21.01 Hand; CareMax knee bandage;
    // OneMed sterile adhesive non-woven dressings off Superabsorber; sterile Fuhrmann
    // Saugkompressen -> Absorptionsverbände; Fink & Walter fixation / short-stretch / ideal /
    // cohesive bandages and unsterile compresses (the Meditrade precedent).
    (&["fingerendgelenkorthese", "chrisofix"], &[], "22.06.03.00.1"),
    (&["fingerorthese", "chrisofix"], &[], "22.06.01.00.1"),
    (&["ruheorthese", "chrisofix"], &[], "22.07.03.00.1"),
    (&["notfall", "chrisofix"], &["aufrollbar"], "22.07.03.00.1"),
    (&["ellenbogen- und handgelenkorthese", "chrisofix"], &[], "22.08.03.00.1"),
    (&["paresen", "chrisofix"], &[], "22.07.01.00.1"),
    (&["skidaumen", "chrisofix"], &[], "22.07.01.00.1"),
    (&["mittelhandknochen", "chrisofix"], &[], "22.07.01.00.1"),
    (&["karpaltunnelsyndrom", "chrisofix"], &[], "22.07.01.00.1"),
    (&["daumen-sattelgelenk", "chrisofix"], &[], "22.07.01.00.1"),
    (&["ulnare handgelenk", "chrisofix"], &[], "22.07.01.00.1"),
    (&["volare handgelenk", "chrisofix"], &[], "22.07.01.00.1"),
    (&["arbeitsorthese", "chrisofix"], &[], "22.07.01.00.1"),
    (&["dynamic trial orthosis", "ottobock"], &[], "23.04.01.00.1"),
    (&["dynamic trial orthosis", "otto bock"], &[], "23.04.01.00.1"),
    (&["knee bandage", "caremax"], &[], "05.04.10.00.1"),
    (&["adhesive surgical nonwoven", "onemed"], &[], "35.01.10.10.1"),
    (&["saugkompresse", "steril", "fuhrmann"], &["unsteril"], "35.01.04.01.1"),
    (&["fixiervlies", "fink & walter"], &[], "35.01.09.30.1"),
    (&["kurzzugbinde", "fink & walter"], &[], "17.30.01.01.1"),
    (&["universalbinde", "fink & walter"], &[], "35.01.07.01.1"),
    (&["idealbinde", "fink & walter"], &[], "35.01.07.01.1"),
    (&["kohaesive", "fixierbinde", "fink & walter"], &[], "35.01.07.20.1"),
    (&["vlieskompresse", "unsteril", "fink & walter"], &[], "35.01.01.20.1"),
    // --- 09.12.2026 ---
    // Ofa Bamberg "Dynamics" serial orthoses and bandages had scored to the ch. 23
    // Massorthesen codes (readings, the ch. 22 audit policy).
    (&["dynamics carpalorthese", "ofa bamberg"], &[], "22.07.01.00.1"),
    (&["dynamics daumenorthese", "ofa bamberg"], &[], "22.07.01.00.1"),
    (&["dynamics handgelenkorthese", "ofa bamberg"], &[], "22.07.01.00.1"),
    (&["dynamics ellenbogenbandage", "ofa bamberg"], &[], "05.08.05.00.1"),
    (&["dynamics hallux valgus schuhe", "ofa bamberg"], &[], "26.01.04.02.1"),
    (&["dynamics knielagerungsschiene", "ofa bamberg"], &[], "22.04.03.00.1"),
    (&["dynamics knieorthese", "ofa bamberg"], &[], "22.04.01.00.1"),
    (&["dynamics osg schnuerorthese", "ofa bamberg"], &[], "22.02.10.00.1"),
    // Performance Health (Rolyan / Sammons Preston) prefab splints off ch. 23.
    // The product name (TAP splint, Kwik-Form resting / progressive splints) sits
    // only in additionalDescription; the matcher sees the generic trade name.
    (&["wrist based cmc", "performance health"], &[], "22.07.01.00.1"),
    (&["orthosis splints", "performance health"], &[], "22.07.03.00.1"),
    (&["elbow orthosis splint", "performance health"], &[], "22.08.04.00.1"),
    (&["shoulder immobilizer", "performance health"], &[], "22.09.01.00.1"),
    // Orkla Wound Care (Cederroth / Salvequick): cohesive foam bandage off
    // 35.05.03 Hydropolymere; finger plasters off the finger-orthosis codes.
    (&["soft foam bandage", "orkla"], &["dispenser"], "35.01.07.20.1"),
    (&["finger bandage", "salvequick"], &[], "35.01.10.10.1"),
    (&["salv+pl", "orkla"], &[], "35.01.10.10.1"),
    // PARI BABY nebuliser face masks had scored to 31.30.03 (tracheostoma mask).
    (&["pari baby mask"], &[], "14.01.30.10.3"),
    // HORIZONTE Projects (filed 09.12.): elastic knee / back supports with cooling
    // pads had scored to the ch. 23 knee / hand codes. Innova Vision daily hydrogel
    // contact lenses (name = water content only) had scored to the hydrogel dressing.
    (&["knee", "horizonte projects"], &[], "05.04.10.00.1"),
    (&["back brace", "horizonte projects"], &[], "05.14.01.00.1"),
    (&["knie", "horizonte projects"], &[], "05.04.10.00.1"),
    (&["ruecken", "horizonte projects"], &[], "05.14.01.00.1"),
    (&["water content", "innova vision"], &[], "25.01.01.00.1"),
    // 10.12.2026: HORIZONTE ankle / thumb supports had scored to ch. 23; 3-Point
    // Oval-8 ring splints to 23.20.01; PARI soft nebuliser masks to the tracheostoma
    // mask; Intersurgical aerosol masks to the nebuliser; medicap stationary O2
    // concentrators (Précise / 5000) to the portable position.
    (&["ankle", "horizonte projects"], &[], "05.02.10.00.1"),
    (&["fussgelenk", "horizonte projects"], &[], "05.02.10.00.1"),
    (&["thumb", "horizonte projects"], &[], "05.07.01.00.1"),
    (&["daumen", "horizonte projects"], &[], "05.07.01.00.1"),
    (&["oval-8", "3-point products"], &[], "22.06.01.00.1"),
    (&["pari masks soft"], &["vortex"], "14.01.30.10.3"),
    (&["aerosol and oxygen face mask", "intersurgical"], &[], "14.01.30.10.3"),
    (&["15000", "medicap homecare"], &["hypox", "beaute"], "14.10.20.01.1"),
    (&["oxygen concentrator", "medicap homecare"], &["hypox", "beaute"], "14.10.20.00.1"),
    // VYGON PVC Nelaton / coude vesical catheters had scored to 03.07.09.05
    // (Venenverweilkanüle); uncoated single-use catheters (a reading).
    (&["vesical catheter", "vygon"], &[], "15.10.01.00.1"),
    // LEINA elastic fixing bandage (05.20.04 Tape) and Allenspach Artroskin K knee
    // compression bandage (arm code), filed 10.12.
    (&["fixierbinde", "leina-werke"], &[], "35.01.07.01.1"),
    (&["artroskin k", "allenspach"], &[], "05.04.10.00.1"),
    // OKIN AG (filed 10.12., names only, no details yet) serial braces off ch. 23
    // — readings from the product names, approved by the maintainer.
    (&["shoulder sling", "okin ag"], &[], "22.09.01.00.1"),
    (&["shoulder brace", "okin ag"], &[], "22.09.03.00.1"),
    (&["knee brace one", "okin ag"], &[], "22.04.01.00.1"),
    (&["ankle brace one", "okin ag"], &[], "22.02.02.00.1"),
    (&["elbow brace", "okin ag"], &[], "22.08.04.00.1"),
    // --- 12.12.2026, serial products off the ch. 23 Massorthesen codes
    // (readings from the product names, ch. 22 audit policy) ---
    // ASP Global (Rolyan).
    (&["post-op shoe", "asp global"], &[], "26.01.04.02.1"),
    (&["abduction sling", "asp global"], &[], "22.09.03.00.1"),
    (&["shoulder immobilizer", "asp global"], &[], "22.09.01.00.1"),
    (&["stocking aid", "asp global"], &[], "17.12.01.01.1"),
    (&["stocking donner", "asp global"], &[], "17.12.01.01.1"),
    // Allenspach: wrist splints / lacers, ankle brace, knee braces, foot splint.
    // 15.12.2026: Allenspach re-filed the wrist range under deviceName
    // "Handtherapie" -- key on the trade names instead.
    (&["allcool", "allenspach"], &[], "22.07.01.00.1"),
    (&["wrist brace al", "allenspach"], &[], "22.07.01.00.1"),
    (&["wrist fast lacer", "allenspach"], &[], "22.07.01.00.1"),
    (&["daumeneinschluss", "allenspach"], &[], "22.07.01.00.1"),
    // 15.12.2026: F&P Evora CPAP nasal masks (scored to 14.03.01 PEP-Geraet)
    (&["evora", "fisher & paykel"], &[], "14.11.05.00.1"),
    // 15.12.2026: Hallufix forefoot bandage with pad (scored to 05.14.01 Lumbal)
    (&["mittelfussbandage", "ludwig bertram"], &[], "05.01.02.00.1"),
    // 15.12.2026: sterile folded gauze swabs (scored to 99.30.03.01 Schlitz-Set)
    (&["sterile gauze swabs", "yancheng zaichuang"], &[], "35.01.01.03.1"),
    // 16.12.2026: Schiebler bandages and orthoses (readings from the names; the
    // "Para Knieorthese" rows are custom-made and stay on 23.04.01)
    (&["easywrap strong unterschenkel", "heinz schiebler"], &[], "17.06.01.02.1"),
    (&["easywrap strong oberschenkel", "heinz schiebler"], &[], "17.06.01.04.1"),
    (&["para-epidur", "heinz schiebler"], &[], "22.08.06.00.1"),
    (&["para epicondylitis eco", "heinz schiebler"], &[], "05.08.07.00.1"),
    (&["epicondylitisbdg", "ellenbogenbandage", "heinz schiebler"], &[], "05.08.15.00.1"),
    (&["doktus", "ellenbogenbandage", "heinz schiebler"], &[], "05.08.15.00.1"),
    (&["ellenbogenbandagen", "heinz schiebler"], &["oberarm", "soft-bandage"], "05.08.06.00.1"),
    (&["schulter-fixbandage", "heinz schiebler"], &[], "22.09.01.00.1"),
    (&["isg-orthese", "heinz schiebler"], &[], "22.11.01.00.1"),
    (&["manu duplex", "heinz schiebler"], &[], "22.07.01.00.1"),
    (&["para manu", "heinz schiebler"], &[], "22.07.01.00.1"),
    (&["para-manu", "heinz schiebler"], &[], "22.07.01.00.1"),
    (&["para carpal", "heinz schiebler"], &[], "22.07.01.00.1"),
    (&["handgelenkbandage mit daumen", "heinz schiebler"], &[], "05.07.12.00.1"),
    // 16.12.2026: Wilhelm Julius Teufel serial orthoses off ch. 23
    (&["quantum", "knieorthese", "teufel"], &[], "22.04.01.00.1"),
    (&["tks knieorthese", "teufel"], &[], "22.04.01.00.1"),
    (&["knie-ex", "teufel"], &[], "24.03.01.00.1"),
    (&["socke grau", "teufel"], &[], "24.03.01.00.1"),
    (&["huefte", "oberschenkel", "teufel"], &[], "22.05.02.00.1"),
    (&["coxaflex", "teufel"], &[], "22.05.02.00.1"),
    (&["dreipunkt", "teufel"], &["pelottenbez"], "22.13.02.00.1"),
    (&["efo hueftgelenkbandage", "teufel"], &[], "05.06.02.00.1"),
    (&["fussheberorthese", "teufel"], &[], "22.03.05.00.1"),
    (&["schulter-immobilizer", "teufel"], &[], "22.09.01.00.1"),
    // 16.12.2026: forni medical vests, cast shoes and finger splints
    (&["weste confort", "forni"], &[], "22.09.01.00.1"),
    (&["schulterfixationsverband", "forni"], &[], "22.09.01.00.1"),
    (&["gehgipsschuh", "forni"], &[], "26.01.04.02.1"),
    (&["stax", "fingerschiene", "forni"], &[], "22.06.03.00.1"),
    // 16.12.2026: other wrong codes
    (&["prosthesis", "blatchford"], &[], "24.03.01.00.1"),
    (&["juzoflex manu", "julius zorn"], &[], "22.07.01.00.1"),
    (&["absorbent pants", "abena"], &[], "15.01.03.00.1"),
    (&["tape diapers", "abena"], &[], "15.01.03.00.1"),
    (&["vk-unsteril", "maimed"], &[], "35.01.01.20.1"),
    // 18.12.2026: Lohmann & Rauscher Cellacare / flawa supports and orthoses (the rows name only
    // the product group, so the pins key on it — readings), short-stretch bandages, dressings
    (&["knee supports, compression and relief of the patellar tendon", "lohmann"], &[], "05.04.13.00.1"),
    (&["knee supports", "lohmann"], &["patellar"], "05.04.10.00.1"),
    (&["ankle supports", "lohmann"], &[], "05.02.10.00.1"),
    (&["ankle orthoses", "lohmann"], &["adaptable"], "22.02.01.00.1"),
    (&["wrist supports", "lohmann"], &[], "05.07.10.00.1"),
    (&["wrist orthoses", "lohmann"], &[], "22.07.01.00.1"),
    (&["thumb orthoses", "lohmann"], &[], "22.07.01.00.1"),
    (&["shoulders orthoses", "lohmann"], &[], "22.09.01.00.1"),
    (&["elbow supports", "lohmann"], &[], "05.08.05.00.1"),
    (&["relief of the epicondilus tendon", "lohmann"], &[], "22.08.06.00.1"),
    (&["cellona shoe", "lohmann"], &[], "26.01.04.02.1"),
    (&["short stretch compression bandages", "lohmann"], &[], "17.30.01.01.1"),
    (&["vliwazell", "lohmann"], &[], "35.01.04.01.1"),
    (&["vliwaktiv", "lohmann"], &[], "35.03.01.03.1"),
    (&["metalline", "lohmann"], &[], "35.01.02.01.1"),
    // 18.12.2026: 3M FUTURO supports (readings)
    (&["futuro", "stabilisierende sprunggelenkbandage"], &[], "05.02.13.00.1"),
    (&["futuro", "sprunggelenk-bandage"], &[], "05.02.10.00.1"),
    (&["futuro", "seitlicher gelenkschiene"], &[], "22.04.01.00.1"),
    (&["futuro", "ultra performance knie"], &[], "22.04.01.00.1"),
    (&["futuro", "knie-bandage mit seitlicher"], &[], "05.04.13.00.1"),
    (&["futuro", "daumen-schiene"], &[], "22.07.01.00.1"),
    (&["futuro", "knie-bandage"], &[], "05.04.10.00.1"),
    (&["futuro", "handgelenk-schiene"], &[], "22.07.01.00.1"),
    (&["futuro", "tennis-ellenbogen"], &[], "22.08.06.00.1"),
    (&["futuro", "bauchbandage"], &[], "05.11.10.00.1"),
    (&["futuro", "ellenbogen-bandage"], &[], "05.08.05.00.1"),
    (&["futuro", "bauchunterstuetzung"], &[], "05.11.10.00.1"),
    // 18.12.2026: Brownmed IMAK / Spark / Joslin / Plastalume (readings)
    (&["kinetic ankle sleeve", "brownmed"], &[], "05.02.10.00.1"),
    (&["kinetic knee sleeve", "brownmed"], &[], "05.04.10.00.1"),
    (&["kinetic elbow sleeve", "brownmed"], &[], "05.08.05.00.1"),
    (&["compression arthritis knee", "brownmed"], &[], "05.04.10.00.1"),
    (&["compression copper knee", "brownmed"], &[], "05.04.10.00.1"),
    (&["rsi knee strap", "brownmed"], &[], "22.04.10.00.1"),
    (&["rsi elbow", "brownmed"], &[], "22.08.06.00.1"),
    (&["arm sling immobilizer", "brownmed"], &[], "22.09.01.00.1"),
    (&["joslin", "sling", "brownmed"], &[], "05.10.01.00.1"),
    (&["finger splints-baseballs", "brownmed"], &[], "22.06.03.00.1"),
    // 18.12.2026: dressings and bandages (Fuhrmann / Meditrade / Kalff / Holthaus precedents)
    (&["saugkompresse", "bastos viegas"], &["non-sterile"], "35.01.04.01.1"),
    (&["finger plaster", "changzhou major"], &[], "35.01.10.10.1"),
    (&["coesiva", "forni"], &[], "35.01.06.10.1"),
    (&["fornicrepe", "forni"], &[], "35.01.07.01.1"),
    (&["ideal", "mittelzugbinde", "forni"], &[], "35.01.07.01.1"),
    (&["transfix", "forni"], &[], "35.01.07.01.1"),
    (&["injektionspflaster", "miro verbandstoffe"], &[], "35.01.10.10.1"),
    (&["kohaesive", "fixierbinde", "miro verbandstoffe"], &[], "35.01.07.20.1"),
    (&["elastische gazebinde", "miro verbandstoffe"], &[], "35.01.06.01.1"),
    (&["gaze-faltkompresse, unsteril", "miro verbandstoffe"], &[], "35.01.01.20.1"),
    (&["unelastische pflasterbinde", "miro verbandstoffe"], &[], "05.20.01.00.1"),
    // 23.12.2026: Julius Zorn JuzoFlex supports / JuzoPro orthoses / ACS wraps (readings),
    // stump shrinkers as prosthesis accessories (the Teufel / Streifeneder stump-sock precedent)
    (&["juzoflex genu xtra"], &[], "05.04.12.00.1"),
    (&["juzoflex genuaktiv"], &[], "05.04.12.00.1"),
    (&["juzoflex patella"], &[], "05.04.13.00.1"),
    (&["juzoflex genu"], &[], "05.04.10.00.1"),
    (&["juzoflex malleo xtra"], &[], "05.02.12.00.1"),
    (&["juzoflex malleo"], &[], "05.02.10.00.1"),
    (&["juzoflex achill"], &[], "05.02.20.00.1"),
    (&["juzoflex epi"], &[], "05.08.07.00.1"),
    (&["juzopro malleo"], &[], "22.02.01.00.1"),
    (&["juzopro cervicalst", "verst"], &[], "22.12.02.00.1"),
    (&["juzopro cervicalst"], &[], "22.12.01.00.1"),
    (&["juzopro epi"], &[], "22.08.06.00.1"),
    (&["juzopro genu tt"], &[], "22.04.10.00.1"),
    (&["juzopro immo"], &[], "22.04.03.00.1"),
    (&["juzopro patella"], &[], "05.04.13.00.1"),
    (&["juzopro lumbal"], &[], "22.15.01.00.1"),
    (&["juzopro manu"], &[], "22.07.01.00.1"),
    (&["juzopro digitus"], &[], "22.07.01.00.1"),
    (&["juzopro palmar"], &[], "22.07.01.00.1"),
    (&["juzopro rhizo"], &[], "22.07.01.00.1"),
    (&["juzo acs light"], &[], "17.06.01.10.1"),
    (&["juzo acs"], &[], "17.06.01.02.1"),
    (&["juzo compression wrap"], &[], "17.06.01.02.1"),
    (&["stump shrinkers", "julius zorn"], &[], "24.03.01.00.1"),
    // 23.12.2026: Streifeneder, Nea Push, SIGVARIS AG Professional and smaller re-codes (readings)
    (&["bandage shoes", "streifeneder"], &[], "26.01.04.02.1"),
    (&["compression stump sock", "streifeneder"], &[], "24.03.01.00.1"),
    (&["ankle brace aequi", "nea international"], &[], "22.02.01.00.1"),
    (&["ankle foot orthosis", "nea international"], &[], "22.03.05.00.1"),
    (&["ankle brace", "nea international"], &[], "22.02.02.00.1"),
    (&["thumb brace", "nea international"], &[], "22.07.01.00.1"),
    (&["wrist brace", "nea international"], &[], "22.07.01.00.1"),
    (&["back brace", "nea international"], &[], "22.15.01.00.1"),
    (&["shoulder brace", "nea international"], &[], "22.09.02.00.1"),
    (&["patella brace", "nea international"], &[], "05.04.13.00.1"),
    (&["knee brace", "nea international"], &[], "22.04.01.00.1"),
    (&["elbow brace epi", "nea international"], &[], "22.08.06.00.1"),
    (&["elbow brace", "nea international"], &[], "05.08.07.00.1"),
    (&["neck brace", "nea international"], &[], "22.12.01.00.1"),
    (&["professional", "sigvaris ag"], &[], "17.02.01.01.1"),
    (&["myorbit", "mylife"], &[], "03.02.01.00.2"),
    (&["coban", "two-layer"], &[], "17.30.01.30.1"),
    (&["activated charcoal", "winner medical"], &[], "35.03.01.03.1"),
    (&["cohesive bandage", "beiersdorf"], &[], "35.01.07.20.1"),
    (&["supporto caviglia", "gima"], &[], "05.02.10.00.1"),
    (&["supporto ginocchio", "gima"], &[], "05.04.10.00.1"),
    (&["tens and muscle stimulator"], &[], "09.02.01.01.1"),
    (&["sauerstoffkonzentrator", "devilbiss"], &[], "14.10.20.00.1"),
    (&["orthopaedic padd", "bastos viegas"], &[], "17.30.05.10.1"),
    (&["sterile, gauze swabs", "bastos viegas"], &["non-sterile", "ordxray"], "35.01.01.03.1"),
    (&["non-sterile, gauze swabs", "bastos viegas"], &["ordxray"], "35.01.01.22.1"),
    (&["sterile, nonwoven swabs", "bastos viegas"], &["non-sterile", "ordxray"], "35.01.01.03.1"),
    (&["non-sterile, nonwoven swabs", "bastos viegas"], &["ordxray"], "35.01.01.22.1"),
    (&["eye pad", "zarys"], &[], "35.01.12.01.1"),
    (&["elastopor steril", "zarys"], &[], "35.01.10.10.1"),
    (&["elastokids steril", "zarys"], &[], "35.01.10.10.1"),
    (&["elastoderm pad", "zarys"], &[], "35.01.10.10.1"),
    (&["allsport ankle brace", "allenspach"], &["extension strap"], "22.02.02.00.1"),
    (&["airtx", "rom", "allenspach"], &[], "22.04.02.00.1"),
    (&["airtx", "allenspach"], &[], "22.04.01.00.1"),
    (&["jeans post-op", "allenspach"], &[], "22.04.03.00.1"),
    (&["jura knieschiene", "allenspach"], &[], "22.04.03.00.1"),
    (&["alu foot lagerungsschiene", "allenspach"], &[], "22.03.01.00.1"),
    // Gibaud.
    (&["gibortho a air", "gibaud"], &[], "22.02.01.00.1"),
    (&["stab cheville gibortho", "gibaud"], &[], "22.02.02.00.1"),
    (&["attelle poignet doigt", "gibaud"], &[], "22.07.03.00.1"),
    (&["tennis elbow", "gibaud"], &[], "22.08.06.00.1"),
    // Gibaud serial range (maintainer, 29.12.2026), anchored on the French trade name (`fr^`): the
    // deviceName is shared by a whole group. Constructions per Vidal and the Gibaud leaflets.
    (&["fr^lombogib maternity", "gibaud"], &[], "05.14.05.00.1"),
    (&["fr^lombogib bb", "gibaud"], &[], "05.14.05.00.1"),
    (&["fr^lombogib finesse", "gibaud"], &[], "22.14.02.00.1"),
    (&["fr^lombogib", "gibaud"], &[], "22.14.01.00.1"),
    (&["fr^action v", "gibaud"], &[], "22.14.01.00.1"),
    (&["fr^ceinture chaleur", "gibaud"], &[], "05.14.01.00.1"),
    (&["fr^ceinture gibaud abdominale", "gibaud"], &[], "05.11.10.00.1"),
    (&["fr^ceinture gibaud thoracique", "gibaud"], &[], "05.13.02.00.1"),
    (&["fr^collier c1", "gibaud"], &[], "22.12.01.00.1"),
    (&["fr^collier c2", "gibaud"], &[], "22.12.02.00.1"),
    (&["fr^collier gibortho c3", "gibaud"], &[], "22.12.02.00.1"),
    (&["fr^poignet conseil", "gibaud"], &[], "05.07.10.00.1"),
    (&["fr^poignet de force", "gibaud"], &[], "05.07.10.00.1"),
    (&["fr^maintien poignet pouce", "gibaud"], &[], "05.07.11.00.1"),
    (&["fr^manugib 3d", "gibaud"], &[], "05.07.11.00.1"),
    (&["fr^manugib", "gibaud"], &[], "22.07.01.00.1"),
    (&["fr^orthese de poignet", "gibaud"], &[], "22.07.01.00.1"),
    (&["fr^orthese poignet pouce", "gibaud"], &[], "22.07.01.00.1"),
    (&["fr^coudiere", "gibaud"], &[], "05.08.05.00.1"),
    (&["fr^elbowgib", "gibaud"], &[], "22.08.06.00.1"),
    (&["fr^bandouliere", "gibaud"], &[], "05.10.01.00.1"),
    (&["fr^blocage claviculaire", "gibaud"], &[], "22.09.05.00.1"),
    (&["fr^epauliere chaleur", "gibaud"], &[], "05.09.05.00.1"),
    (&["fr^gilet de serie", "gibaud"], &[], "22.09.01.00.1"),
    (&["fr^malleogib 3d strap", "gibaud"], &[], "05.02.13.00.1"),
    (&["fr^malleogib 3d", "gibaud"], &[], "05.02.10.00.1"),
    (&["fr^chevillere", "gibaud"], &[], "05.02.10.00.1"),
    (&["fr^attelle standard", "gibaud"], &[], "22.04.03.00.1"),
    (&["fr^attelle universelle", "gibaud"], &[], "22.04.03.00.1"),
    (&["fr^genugib 3d ligamentaire", "gibaud"], &[], "05.04.13.00.1"),
    (&["fr^genugib 3d rotulienne", "gibaud"], &[], "05.04.12.00.1"),
    (&["fr^genugib 3d articulee", "gibaud"], &[], "22.04.01.00.1"),
    (&["fr^genugib 3d", "gibaud"], &[], "05.04.10.00.1"),
    (&["fr^genugib arthrose", "gibaud"], &[], "22.04.02.00.1"),
    (&["fr^genugib open", "gibaud"], &[], "22.04.01.00.1"),
    (&["fr^genugib stab", "gibaud"], &[], "22.04.01.00.1"),
    (&["fr^genugib poly c", "gibaud"], &[], "22.04.02.00.1"),
    (&["fr^genugib postop", "gibaud"], &[], "22.04.04.00.1"),
    (&["fr^genugib patella", "gibaud"], &[], "05.04.13.00.1"),
    (&["fr^genugib rom", "gibaud"], &[], "22.04.02.00.1"),
    (&["fr^genou dv4", "gibaud"], &[], "05.04.10.00.1"),
    (&["fr^genouillere rotulienne", "gibaud"], &[], "05.04.12.00.1"),
    (&["fr^genouillere", "gibaud"], &[], "05.04.10.00.1"),
    (&["fr^soutien rotulien", "gibaud"], &[], "22.04.10.00.1"),
    (&["fr^post op dech", "gibaud"], &[], "26.01.04.02.1"),
    // PAVIS (Italian; the deviceName is only the product line).
    (&["aste policentriche", "pavis spa"], &[], "22.04.01.00.1"),
    (&["lca-lcp", "pavis spa"], &[], "22.04.01.00.1"),
    (&["lieve instabilita", "pavis spa"], &[], "22.04.01.00.1"),
    (&["stabilizzatore di rotula", "pavis spa"], &[], "05.04.13.00.1"),
    (&["sottorotuleo", "pavis spa"], &[], "22.04.10.00.1"),
    (&["ginocchiera", "pavis spa"], &[], "05.04.10.00.1"),
    (&["tutore per la caviglia", "pavis spa"], &[], "22.02.02.00.1"),
    (&["polsiera elastica", "pavis spa"], &[], "05.07.10.00.1"),
    // Second pass (maintainer, 29.12.2026): order matters, the shoulder brace is also the
    // group deviceName of the collars, slings and clavicle braces.
    (&["collare cervicale semirigido", "pavis spa"], &[], "22.12.02.00.1"),
    (&["immobilizzatore di clavicola", "pavis spa"], &[], "22.09.05.00.1"),
    (&["immobilizzatore di braccio e spalla", "pavis spa"], &[], "22.09.01.00.1"),
    (&["reggibraccio", "pavis spa"], &[], "05.10.01.00.1"),
    (&["tutore funzionale di spalla", "pavis spa"], &[], "22.09.02.00.1"),
    (&["immobilizzatore di gomito", "pavis spa"], &[], "22.08.03.00.1"),
    (&["immobilizzatore", "pavis spa"], &[], "22.07.01.00.1"),
    (&["rhizo", "pavis spa"], &[], "22.07.01.00.1"),
    (&["tutore per il polso", "pavis spa"], &[], "22.07.01.00.1"),
    (&["fascia per epicondilite", "pavis spa"], &[], "22.08.06.00.1"),
    (&["corsetto lombo-sacrale", "pavis spa"], &[], "22.14.01.00.1"),
    (&["corsetto ortho-e", "pavis spa"], &[], "22.14.01.00.1"),
    (&["fascia toracica", "pavis spa"], &[], "05.13.02.00.1"),
    (&["fascia addominale", "pavis spa"], &[], "05.11.10.00.1"),
    (&["fascia anatomica unisex", "pavis spa"], &[], "05.11.10.00.1"),
    (&["fascia per colostomia", "pavis spa"], &[], "29.01.01.00.1"),
    // Finger / injection plasters and an aluminised compress.
    (&["finger dressing", "leukoplast", "bsn medical"], &[], "35.01.10.10.1"),
    (&["injektionspflaster", "holthaus"], &[], "35.01.10.10.1"),
    (&["alumed", "wundkompresse", "holthaus"], &[], "35.01.02.01.1"),
    // 23.12.2026: BORT serial orthoses and supports off the ch. 23 Massorthesen codes (readings).
    // BORT files one deviceName per product group listing every sibling, so these pins
    // anchor (`^`) on the row's own trade name, which leads the matcher text.
    (&["^activecolor sport knoechelbandage", "bort gmbh"], &[], "05.02.10.00.1"),
    (&["^activecolor® knoechelbandage", "bort gmbh"], &[], "05.02.10.00.1"),
    (&["^bort zweizug knoechelstuetze", "bort gmbh"], &[], "05.02.10.00.1"),
    (&["^bort generation knoechelbandage", "bort gmbh"], &[], "05.02.10.00.1"),
    (&["^bort activmed knoechelbandage plus", "bort gmbh"], &[], "05.02.12.00.1"),
    (&["^bort activmed knoechelbandage", "bort gmbh"], &[], "05.02.10.00.1"),
    (&["^bort helix s", "bort gmbh"], &[], "05.02.13.00.1"),
    (&["^bort stabilo knoechelstuetze", "bort gmbh"], &[], "22.02.02.00.1"),
    (&["^bort kniebandage mit einstellbarem", "bort gmbh"], &[], "22.04.01.00.1"),
    (&["^bort kniebandage mit patella", "bort gmbh"], &[], "05.04.12.00.1"),
    (&["^bort kniebandage", "bort gmbh"], &[], "05.04.10.00.1"),
    (&["^activecolor sport kniebandage", "bort gmbh"], &[], "05.04.10.00.1"),
    (&["^activecolor® kniebandage", "bort gmbh"], &[], "05.04.10.00.1"),
    (&["^bort zweizug kniestuetze", "bort gmbh"], &[], "05.04.10.00.1"),
    (&["^bort activemed kniebandage", "bort gmbh"], &[], "05.04.10.00.1"),
    (&["^bort generation kniebandage plus", "bort gmbh"], &[], "05.04.12.00.1"),
    (&["^bort generation kniebandage", "bort gmbh"], &[], "05.04.10.00.1"),
    (&["^bort stabilogen", "bort gmbh"], &[], "05.04.12.00.1"),
    (&["^bort stabilo kniebandage spezialweit", "bort gmbh"], &[], "05.04.12.00.1"),
    (&["^bort stabilo kniebandage", "bort gmbh"], &[], "22.04.01.00.1"),
    (&["^bort stabilopro", "bort gmbh"], &[], "22.04.01.00.1"),
    (&["^bort generation knieorthese", "bort gmbh"], &[], "22.04.01.00.1"),
    (&["^bort generation soft oa", "bort gmbh"], &[], "22.04.02.00.1"),
    (&["^bort oa-xpress", "bort gmbh"], &[], "22.04.02.00.1"),
    (&["^bort osgood", "bort gmbh"], &[], "22.04.10.00.1"),
    (&["^bort fillawant", "bort gmbh"], &[], "05.04.12.00.1"),
    (&["^bort immob-schiene einstellbar", "bort gmbh"], &[], "22.04.04.00.1"),
    (&["^bort immob-schiene", "bort gmbh"], &[], "22.04.03.00.1"),
    (&["^activecolor sport ellenbogen", "bort gmbh"], &[], "05.08.05.00.1"),
    (&["^activecolor® ellenbogen", "bort gmbh"], &[], "05.08.05.00.1"),
    (&["^bort ellenbogenbandage", "bort gmbh"], &[], "05.08.05.00.1"),
    (&["^bort zweizug ellenbogen", "bort gmbh"], &[], "05.08.05.00.1"),
    (&["^bort activemed ellenbogen", "bort gmbh"], &[], "05.08.05.00.1"),
    (&["^bort kubital ellenbogen-polster-bandage mass", "bort gmbh"], &[], "05.08.15.00.1"),
    (&["^bort kubital", "bort gmbh"], &[], "05.08.07.00.1"),
    (&["^bort kubifx", "bort gmbh"], &[], "22.08.03.00.1"),
    (&["^bort ellenbogen- rom", "bort gmbh"], &[], "22.08.04.00.1"),
    (&["^bort select epiplus mass", "bort gmbh"], &[], "05.08.15.00.1"),
    (&["^bort select epiplus", "bort gmbh"], &[], "05.08.07.00.1"),
    (&["^activecolor sport daumen-hand", "bort gmbh"], &[], "05.07.01.00.1"),
    (&["^bort handgelenkstuetze mit alu", "bort gmbh"], &[], "22.07.01.00.1"),
    (&["^bort handgelenkstuetze mit", "bort gmbh"], &[], "05.07.10.00.1"),
    (&["^activecolor® handgelenkstuetze mit schiene", "bort gmbh"], &[], "22.07.01.00.1"),
    (&["^bort arm- und handgelenkschiene", "bort gmbh"], &[], "22.07.01.00.1"),
    (&["^bort generation handgelenkorthese", "bort gmbh"], &[], "22.07.01.00.1"),
    (&["^bort manubasic plus", "bort gmbh"], &[], "05.07.11.00.1"),
    (&["^bort sellaflex", "bort gmbh"], &[], "05.07.01.00.1"),
    (&["^bort selladur", "bort gmbh"], &[], "22.07.01.00.1"),
    (&["^bort sellafix", "bort gmbh"], &[], "22.07.01.00.1"),
    (&["^bort sellaxpress", "bort gmbh"], &[], "22.07.01.00.1"),
    (&["^bort rhizoflex", "bort gmbh"], &[], "22.07.01.00.1"),
    (&["^bort daumenschiene", "bort gmbh"], &[], "22.07.01.00.1"),
    (&["^bort generation daumen", "bort gmbh"], &[], "22.07.01.00.1"),
    (&["^bort soft daumen", "bort gmbh"], &[], "22.07.01.00.1"),
    (&["^bort daumen-handorthese", "bort gmbh"], &[], "22.07.01.00.1"),
    (&["^bort unterarm-handorthese", "bort gmbh"], &[], "22.07.03.00.1"),
    (&["^bort stack", "bort gmbh"], &[], "22.06.03.00.1"),
    (&["^bort digisoft", "bort gmbh"], &[], "22.06.01.00.1"),
    (&["^bort mobidig", "bort gmbh"], &[], "22.06.05.00.1"),
    (&["^bort generation rueckenorthese", "bort gmbh"], &[], "22.15.01.00.1"),
    (&["^bort dorsoxpress 1", "bort gmbh"], &[], "05.14.02.00.1"),
    // Sacroiliac orthosis (the Schiebler ISG precedent, 31.12.2026).
    (&["^bort dorsoxpress isg", "bort gmbh"], &[], "22.11.01.00.1"),
    (&["^bort dorsoxpress", "bort gmbh"], &[], "22.15.01.00.1"),
    (&["^bort stabiloplus ueberbrueckungsorthese", "bort gmbh"], &[], "22.15.01.00.1"),
    (&["^bort rueckenbandage fuer schwangere", "bort gmbh"], &[], "05.14.05.00.1"),
    (&["^bort abdominalstuetze fuer schwangere", "bort gmbh"], &[], "05.11.06.00.1"),
    (&["^bort rippenguertel", "bort gmbh"], &[], "05.13.02.00.1"),
    (&["^bort elastischer rippenguertel", "bort gmbh"], &[], "05.13.02.00.1"),
    (&["^bort stabilo basic", "bort gmbh"], &[], "05.14.02.00.1"),
    (&["^bort stabilobasic", "bort gmbh"], &[], "05.14.02.00.1"),
    (&["^bort vario basic rueckenbandage mit", "bort gmbh"], &[], "05.14.02.00.1"),
    (&["^bort vario rueckenbandage mit", "bort gmbh"], &[], "05.14.02.00.1"),
    (&["^bort select lady rueckenbandage mit", "bort gmbh"], &[], "05.14.02.00.1"),
    (&["^bort select rueckenbandage mit", "bort gmbh"], &[], "05.14.02.00.1"),
    (&["^bort select stabilogen mass", "bort gmbh"], &[], "05.04.15.00.1"),
    (&["^bort select stabilogen", "bort gmbh"], &[], "05.04.12.00.1"),
    (&["^bort select stabilo", "bort gmbh"], &[], "05.14.02.00.1"),
    (&["^bort generation schulterorthese", "bort gmbh"], &[], "22.09.02.00.1"),
    (&["^bort armtragegurt", "bort gmbh"], &[], "05.10.01.00.1"),
    (&["^bort coxapro", "bort gmbh"], &[], "22.05.02.00.1"),
    (&["^bort stabilo fa", "bort gmbh"], &[], "22.15.01.00.1"),
    (&["^bort", "rueckenbandage", "bort gmbh"], &[], "05.14.01.00.1"),
    (&["^activecolor® rueckenbandage", "bort gmbh"], &[], "05.14.01.00.1"),
    // 23.12.2026: Nimmu "Nimm Lift" drop-foot orthoses and Catell finger orthoses off ch. 23 (readings).
    (&["nimm lift orthosis", "nimmu"], &[], "22.03.05.00.1"),
    (&["buddy straps", "catell"], &[], "22.06.01.00.1"),
    (&["finger contracture", "catell"], &[], "22.06.03.00.1"),
    // 23.12.2026: Juzo SoftCompress bandages and foam pads (Softcompress; readings). Width sibling via route_dimension.
    (&["softcompress kurzzugbinde"], &[], "17.30.01.01.1"),
    (&["softcompress kompressionsbinde"], &[], "17.30.01.01.1"),
    (&["rapidelast v", "softcompress"], &[], "35.01.07.01.1"),
    (&["softcompress pelotten"], &[], "17.30.15.00.1"),
    (&["softcompress kompressionsplatte"], &[], "17.30.15.00.1"),
    // 23.12.2026 (second run): Herdegen elbow crutches rode "elbow" onto the elbow orthoses.
    (&["elbow crutch", "tiki", "herdegen"], &[], "10.01.01.02.1"),
    (&["elbow crutch", "herdegen"], &[], "10.01.01.00.1"),
    // Salter demand (dual-lumen) oxygen cannulas -> oxygen-therapy consumables.
    (&["pediatric. demand nasal cannula", "salter"], &[], "14.10.62.00.1"),
    (&["demand nasal cannula", "salter"], &[], "14.10.60.00.1"),
    // TENS device, not its electrode.
    (&["tens eco", "pierenkemper"], &[], "09.02.01.01.1"),
    // Cotton-filled / non-adherent absorbent dressings, not superabsorber or honey.
    (&["sterile cotton filled gauze", "allmed"], &["non-sterile"], "35.01.04.01.1"),
    (&["absorbent pads", "kingphar"], &[], "35.01.04.01.1"),
    // 24.12.2026 (readings): elastomeric single-use pumps -> disposable infusion pump, not the
    // infusion set. The volume is not stated, so the smallest position is the default.
    (&["autoselector", "ace medical"], &[], "03.06.02.04.1"),
    (&["elastomeric infusion pump", "ace medical"], &[], "03.06.02.01.1"),
    // Manfred Sauer urine bags: Funktions-/Bettbeutel = bed bags, all others leg bags with drain.
    (&["funktionsbeutel", "urinbeutel steril", "manfred sauer"], &[], "15.15.04.00.1"),
    (&["funktionsbeutel", "manfred sauer"], &[], "15.15.03.00.1"),
    (&["bettbeutel", "manfred sauer"], &[], "15.15.03.00.1"),
    (&["urinbeutel steril", "manfred sauer"], &[], "15.14.05.00.1"),
    (&["beutel", "urinbeutel", "manfred sauer"], &["verlaengerungsschlauch"], "15.14.03.00.1"),
    (&["ortho aequi", "nea international"], &[], "22.02.01.00.1"),
    (&["absorbent bed pads", "ontex"], &[], "15.01.03.00.1"),
    (&["wound plaster", "sailaisi"], &[], "35.01.10.10.1"),
    // 23.12.2026, for the 01.01.2027 edition (positions absent before, so these fall through until then; readings):
    (&["gastrotube", "danumed"], &[], "03.01.06.00.1"),
    (&["compat adapter", "cedic"], &[], "03.01.05.04.1"),
    (&["tubaflex", "vygon"], &["aspiration"], "03.01.04.00.1"),
    (&["suction catheter", "vygon"], &[], "01.02.10.00.1"),
    (&["orthokeratolog", "precilens"], &[], "25.01.01.00.1"),
    (&["enteral feeding tube", "vygon"], &[], "03.01.04.00.1"),
    (&["nutrisafe2", "feeding tube", "vygon"], &[], "03.01.04.00.1"),
    (&["xro silicone gastric tube", "vygon"], &[], "03.01.04.00.1"),
    (&["nutrisafe2", "bottle cap", "vygon"], &[], "03.01.07.09.1"),
    (&["nutrisafe2", "sampling", "vygon"], &[], "03.01.07.10.1"),
    (&["nutrisafe2", "adaptor", "vygon"], &[], "03.01.05.06.1"),
    // 01.01.2027 AMT: buttons, button extension sets and pre-loaded G-tubes ("gastrost": one line is filed
    // as "Gastrostromy"). Ahead of the generic gastrostomy pins, which would take the buttons as long tubes.
    (&["low profile", "gastrost", "applied medical technology"], &[], "03.01.06.01.1"),
    (&["enteral extension set", "applied medical technology"], &[], "03.01.06.04.1"),
    (&["replacement gastrostomy tube", "applied medical technology"], &[], "03.01.06.00.1"),
    (&["60ml enfit", "medicina"], &[], "03.01.07.05.1"),
    (&["100ml enfit", "medicina"], &[], "03.01.07.06.1"),
    // 01.01.2027: TIDI PICC / CVC / midline fixation (the VYGON Grip-Lok precedent). Stop-word: Italian "piccola".
    (&["picc", "tidi products"], &["piccol"], "03.07.04.02.1"),
    // Sterisets syringes prefilled with NaCl 0.9 % had scored to the empty Luer syringes.
    (&["syringe", "nacl", "sterisets"], &[], "03.07.03.03.1"),
    // Medeco sterile absorbent and aluminium-coated dressings off Superabsorber (Kingphar / Alumed precedents).
    (&["klinipress alupad", "medeco"], &[], "35.01.02.01.1"),
    (&["klinipress absorbent wound dressing", "medeco"], &[], "35.01.04.01.1"),
    (&["klinipress exsupad", "medeco"], &[], "35.01.04.01.1"),
    (&["klinipress novopad", "medeco"], &[], "35.01.04.01.1"),
    (&["daumenorthese", "chw-technik"], &[], "22.07.01.00.1"),
    (&["gastrostomy", "extension set"], &[], "03.01.06.04.1"),
    (&["gastrostomy feeding tube extension"], &[], "03.01.06.04.1"),
    (&["low-profile gastrostomy"], &[], "03.01.06.01.1"),
    (&["gastrostomy replacement tube"], &[], "03.01.06.00.1"),
    (&["gastrostomy feeding tube"], &[], "03.01.06.00.1"),
    (&["balloon g-tube", "applied medical technology"], &[], "03.01.06.00.1"),
    (&["balloon stoma measurement device", "applied medical technology"], &[], "03.01.06.02.1"),
    // 28.12.2026: forni-flac urine bags (Changshu Taining) had scored to 03.07.02.04 Rueckschlagventil
    // or lost sterile / bed vs. leg. Readings: 750 ml and Bein = leg bag, 1500 / 2000 ml = bed bag.
    (&["panda", "changshu taining"], &[], "15.14.05.00.1"),
    (&["bein-urinbeutel", "changshu taining"], &["unsteril"], "15.14.05.00.1"),
    (&["bein-urinbeutel", "changshu taining"], &[], "15.14.03.00.1"),
    (&["750 ml", "changshu taining"], &["unsteril"], "15.14.05.00.1"),
    (&["750 ml", "changshu taining"], &[], "15.14.03.00.1"),
    (&["urinbeutel", "changshu taining"], &["unsteril", "konnektor"], "15.15.04.00.1"),
    (&["urinbeutel", "ablauf", "changshu taining"], &["konnektor"], "15.15.03.00.1"),
    (&["urinbeutel", "auslauf", "changshu taining"], &["konnektor"], "15.15.03.00.1"),
    (&["urinbeutel", "changshu taining"], &["konnektor"], "15.15.01.00.1"),
    (&["stack finger splint", "1m4"], &[], "22.06.03.00.1"),
    // Non-sterile knitted gauze compresses off the sterile Schlitzkompressen set; width via route_dimension.
    (&["strickkompressen", "unsteril", "medical gaze"], &[], "35.01.01.20.1"),
    // --- 29.12.2026: medi SE & Co. KG. deviceName is the EMDN term, the trade name the brand
    // only, so the pins are anchored on it (ch. 22 audit policy, readings from the names).
    // Left on their scored code until decided: medi orthocox, Shoulder action, Epico active,
    // Ankle RTS, M.step, protect.St.
    (&["circaid juxta", "medi se & co"], &[], "17.06.01.02.1"),
    (&["circaid reduction kit", "medi se & co"], &[], "17.06.01.02.1"),
    // Constructions per the medi brochure and product pages: four dorsal stays, stays
    // with straps, modular, pad only (29.12.2026). Spinomed keeps 22.15.01.
    (&["^lumbamed basic", "medi se & co"], &[], "22.14.01.00.1"),
    (&["^lumbamed active", "medi se & co"], &[], "22.14.01.00.1"),
    (&["^lumbamed facet", "medi se & co"], &[], "22.14.01.00.1"),
    (&["^lumbamed stabil", "medi se & co"], &[], "22.14.02.00.1"),
    (&["^lumbamed disc", "medi se & co"], &[], "22.14.06.00.1"),
    (&["^lumbamed plus", "medi se & co"], &[], "05.14.02.00.1"),
    (&["^medi 3 c", "medi se & co"], &["collar"], "22.13.02.00.1"),
    (&["^medi 4c", "medi se & co"], &[], "22.13.02.00.1"),
    (&["^lumbamed sacro", "medi se & co"], &[], "22.11.01.00.1"),
    (&["^lumbamed maternity", "medi se & co"], &[], "05.14.05.00.1"),
    (&["^protect.maternity", "medi se & co"], &[], "05.14.05.00.1"),
    (&["^protect.collar soft with bar", "medi se & co"], &[], "22.12.02.00.1"),
    (&["^rhizomed soft", "medi se & co"], &[], "05.07.01.00.1"),
    (&["^manumed rfx", "medi se & co"], &[], "22.07.03.00.1"),
    (&["^manumed active", "medi se & co"], &[], "05.07.14.00.1"),
    (&["^manumed", "medi se & co"], &[], "22.07.01.00.1"),
    (&["^medi cts", "medi se & co"], &[], "22.07.01.00.1"),
    (&["^medi wrist support", "medi se & co"], &[], "05.07.10.00.1"),
    (&["^epicomed", "medi se & co"], &[], "05.08.07.00.1"),
    (&["^medi epibrace", "medi se & co"], &[], "22.08.06.00.1"),
    (&["^medi epico rom", "medi se & co"], &[], "22.08.04.00.1"),
    (&["^medi elastic elbow", "medi se & co"], &[], "05.08.05.00.1"),
    (&["^medi arm fix", "medi se & co"], &[], "22.09.01.00.1"),
    (&["^medi armschlinge", "medi se & co"], &[], "05.10.01.00.1"),
    (&["^medi humeral fracture", "medi se & co"], &[], "23.24.01.00.1"),
    (&["^medi sak", "medi se & co"], &[], "22.09.03.00.1"),
    (&["^medi sas", "medi se & co"], &[], "22.09.03.00.1"),
    (&["^medi slk", "medi se & co"], &[], "22.09.03.00.1"),
    (&["^levamed stabili-tri", "medi se & co"], &[], "22.02.10.00.1"),
    (&["^levamed active", "medi se & co"], &[], "05.02.14.00.1"),
    (&["^levamed", "medi se & co"], &[], "05.02.12.00.1"),
    (&["^medi ankle sport brace", "medi se & co"], &[], "22.02.02.00.1"),
    (&["^medi elastic ankle", "medi se & co"], &[], "05.02.10.00.1"),
    (&["^medi zweizug-knoechelbandage", "medi se & co"], &[], "05.02.10.00.1"),
    (&["^genumedi pss", "medi se & co"], &[], "22.04.10.00.1"),
    (&["^genumedi pt", "medi se & co"], &[], "05.04.13.00.1"),
    (&["^genumedi pro", "medi se & co"], &[], "05.04.13.00.1"),
    (&["^genumedi", "medi se & co"], &[], "05.04.12.00.1"),
    (&["^medi pt control", "medi se & co"], &[], "05.04.13.00.1"),
    (&["^medi elastic knee", "medi se & co"], &[], "05.04.10.00.1"),
    (&["^m.4s oa", "medi se & co"], &[], "22.04.02.00.1"),
    (&["^medi smartfit oa", "medi se & co"], &[], "22.04.02.00.1"),
    (&["^medi soft oa", "medi se & co"], &[], "22.04.02.00.1"),
    (&["^protect.4 oa", "medi se & co"], &[], "22.04.02.00.1"),
    (&["^protect.4 evo", "medi se & co"], &[], "22.04.01.00.1"),
    (&["^m.4", "medi se & co"], &[], "22.04.01.00.1"),
    (&["^collamed", "medi se & co"], &[], "22.04.02.00.1"),
    (&["^stabimed", "medi se & co"], &[], "22.04.01.00.1"),
    (&["^medi rom", "medi se & co"], &["walker"], "22.04.04.00.1"),
    (&["^medi classic", "medi se & co"], &[], "22.04.03.00.1"),
    (&["^medi pts", "medi se & co"], &[], "22.04.03.00.1"),
    // medi, constructions per search excerpts of the product pages; M.step inferred (maintainer, 29.12.2026).
    (&["^medi shoulder action", "medi se & co"], &[], "22.09.02.00.1"),
    (&["^medi orthocox", "medi se & co"], &[], "05.06.02.00.1"),
    (&["^medi ankle rts", "medi se & co"], &[], "22.02.02.00.1"),
    (&["^protect.st", "medi se & co"], &[], "22.04.02.00.1"),
    (&["^medi epico active", "medi se & co"], &[], "22.08.04.00.1"),
    (&["^m.step", "medi se & co"], &[], "22.02.01.00.1"),
    // --- 29.12.2026: Össur Iceland ehf., trade name only (modelName is a BU number).
    // The knitted Formfit Pro line is read like Bauerfeind's Train bandages (with pads).
    (&["^miami tlso", "oessur"], &[], "22.15.01.00.1"),
    (&["^formfit® pro knee oa", "oessur"], &[], "22.04.02.00.1"),
    (&["^formfit® pro knee", "oessur"], &[], "05.04.12.00.1"),
    (&["^formfit® pro ankle", "oessur"], &[], "05.02.12.00.1"),
    (&["^formfit® pro elbow", "oessur"], &[], "05.08.07.00.1"),
    (&["^formfit® pro wrist", "oessur"], &[], "05.07.14.00.1"),
    (&["^formfit® wrist", "oessur"], &[], "22.07.01.00.1"),
    (&["^formfit® universal wrist", "oessur"], &[], "22.07.01.00.1"),
    (&["^exoform® wrist", "oessur"], &[], "22.07.01.00.1"),
    (&["^exoform® carpal tunnel", "oessur"], &[], "22.07.01.00.1"),
    (&["^spectra® wrist brace", "oessur"], &[], "22.07.01.00.1"),
    (&["^wrist brace", "oessur"], &[], "22.07.01.00.1"),
    (&["^wrist / thumb brace", "oessur"], &[], "22.07.01.00.1"),
    (&["^formfit® tennis elbow", "oessur"], &[], "22.08.06.00.1"),
    (&["^rebound® post-op elbow", "oessur"], &[], "22.08.04.00.1"),
    (&["^formfit® shoulder brace", "oessur"], &[], "22.09.02.00.1"),
    (&["shoulder immobili", "oessur"], &[], "22.09.01.00.1"),
    (&["^sling and swathe", "oessur"], &[], "22.09.01.00.1"),
    (&["^shoulder abduction sling", "oessur"], &[], "22.09.03.00.1"),
    (&["ankle stirrup", "oessur"], &[], "22.02.01.00.1"),
    (&["^formfit® ankle", "oessur"], &[], "22.02.02.00.1"),
    (&["^rebound® ankle brace", "oessur"], &[], "22.02.02.00.1"),
    (&["^neoprene knee sleeve", "oessur"], &[], "05.04.10.00.1"),
    (&["^neoprene knee support with stabilized patella", "oessur"], &[], "05.04.12.00.1"),
    (&["^neoprene hinged knee", "oessur"], &[], "22.04.01.00.1"),
    (&["^neoprene wraparound hinged knee", "oessur"], &[], "22.04.01.00.1"),
    (&["^formfit® knee hinged", "oessur"], &[], "22.04.01.00.1"),
    (&["^rebound® knee", "oessur"], &["immobilizer"], "22.04.01.00.1"),
    // Filed under a limb-prosthesis EMDN by mistake (see details.rs); the custom one is a Massorthese.
    (&["^rebound® acl custom", "oessur"], &[], "23.04.01.00.1"),
    (&["^rebound® acl", "oessur"], &[], "22.04.01.00.1"),
    (&["post-op knee", "oessur"], &[], "22.04.04.00.1"),
    (&["^rebound® hip", "oessur"], &[], "22.05.02.00.1"),
    (&["^unloader® hip", "oessur"], &[], "22.05.02.00.1"),
    // Covers of prosthetic knees, filed under EMDN Y090399 instead of a limb-prosthesis code.
    (&["^knee cap", "oessur"], &[], "24.03.01.00.1"),
    (&["^shin ferrule for balance", "oessur"], &[], "24.03.01.00.1"),
    // Second pass (maintainer go-ahead): custom-made braces are Massorthesen and stay in ch. 23.
    // NecLoc / Patriot (rescue collars), Extreme, Papoose, Occian Back and accessories stay out.
    (&["^cti® custom", "oessur"], &[], "23.04.01.00.1"),
    (&["^cti® oa", "oessur"], &[], "23.04.01.00.1"),
    (&["^paradigm® custom", "oessur"], &[], "23.04.01.00.1"),
    (&["^rebound® dual custom", "oessur"], &[], "23.04.01.00.1"),
    (&["^rebound® dual st custom", "oessur"], &[], "23.04.01.00.1"),
    (&["^rebound® pcl custom", "oessur"], &[], "23.04.01.00.1"),
    (&["^rebound® cartilage custom", "oessur"], &[], "23.04.01.00.1"),
    (&["^unloader one® cartilage custom", "oessur"], &[], "23.04.01.00.1"),
    (&["^unloader one® x custom", "oessur"], &[], "23.04.01.00.1"),
    (&["^unloader one® custom", "oessur"], &[], "23.04.01.00.1"),
    (&["^unloader® custom", "oessur"], &[], "23.04.01.00.1"),
    (&["^unloader one®", "oessur"], &[], "22.04.02.00.1"),
    (&["^rebound® cartilage", "oessur"], &[], "22.04.02.00.1"),
    (&["^oa ease", "oessur"], &[], "22.04.02.00.1"),
    (&["^oa move", "oessur"], &[], "22.04.02.00.1"),
    (&["^formfit® rom knee", "oessur"], &[], "22.04.02.00.1"),
    (&["^cti®3", "oessur"], &["kit", "guard"], "22.04.01.00.1"),
    (&["^rebound® dual", "oessur"], &[], "22.04.01.00.1"),
    (&["^rebound® pcl", "oessur"], &[], "22.04.01.00.1"),
    (&["^c180™ rocket", "oessur"], &[], "22.04.01.00.1"),
    (&["^flex®", "oessur"], &[], "22.04.01.00.1"),
    (&["^formfit® hinged knee", "oessur"], &[], "22.04.01.00.1"),
    (&["^formfit® tracker", "oessur"], &[], "22.04.01.00.1"),
    (&["^afo leaf spring", "oessur"], &[], "22.03.05.00.1"),
    (&["^afo dynamic", "oessur"], &[], "22.03.05.00.1"),
    (&["^afo light", "oessur"], &[], "22.03.05.00.1"),
    (&["^foot-up®", "oessur"], &[], "22.03.05.00.1"),
    (&["^rebound foot-up®", "oessur"], &[], "22.03.05.00.1"),
    (&["^airform® night splint", "oessur"], &[], "22.03.01.00.1"),
    (&["^exoform® dorsal night splint", "oessur"], &[], "22.03.01.00.1"),
    (&["^formfit® night splint", "oessur"], &[], "22.03.01.00.1"),
    (&["^elastic thumb spica", "oessur"], &[], "05.07.01.00.1"),
    (&["^thumb spica", "oessur"], &[], "22.07.01.00.1"),
    (&["^formfit® thumb", "oessur"], &[], "22.07.01.00.1"),
    (&["^formfit® universal thumb", "oessur"], &[], "22.07.01.00.1"),
    (&["^universal thumb splint", "oessur"], &[], "22.07.01.00.1"),
    (&["^tennis elbow support", "oessur"], &[], "22.08.06.00.1"),
    (&["^miami lso", "oessur"], &[], "22.15.01.00.1"),
    (&["^miami j®", "oessur"], &[], "22.12.02.00.1"),
    (&["^miami jr®", "oessur"], &[], "22.12.02.00.1"),
    (&["^philadelphia® ", "oessur"], &[], "22.12.02.00.1"),
    (&["^universal elastic rib belt", "oessur"], &[], "05.13.02.00.1"),
    (&["^formfit® pro back", "oessur"], &[], "05.14.02.00.1"),
    (&["^formfit® back vs", "oessur"], &[], "05.14.01.00.1"),
    // Prosthesis covers, cosmeses and stump socks filed outside the limb-prosthesis EMDN (maintainer, 29.12.2026).
    (&["foot cover", "oessur"], &[], "24.03.01.00.1"),
    (&["calf cosmesis", "oessur"], &[], "24.03.01.00.1"),
    (&["cosmetic foam", "oessur"], &[], "24.03.01.00.1"),
    (&["shin fairing", "oessur"], &[], "24.03.01.00.1"),
    (&["shin foam", "oessur"], &[], "24.03.01.00.1"),
    (&["junior shin ferrule", "oessur"], &[], "24.03.01.00.1"),
    (&["relax night care", "oessur"], &[], "24.03.01.00.1"),
    // --- 29.12.2026: CIZETA MEDICALI France, serial orthoses; the model name carries the family.
    (&["a2t", "cizeta medicali france"], &[], "22.02.02.00.1"),
    (&["cistab", "cizeta medicali france"], &[], "22.02.01.00.1"),
    (&["talo strapp", "cizeta medicali france"], &[], "05.02.13.00.1"),
    (&["perfo bras", "cizeta medicali france"], &[], "22.09.01.00.1"),
    (&["gilet d", "cizeta medicali france"], &[], "22.09.01.00.1"),
    (&["sl maternity", "cizeta medicali france"], &[], "05.14.05.00.1"),
    (&["sl activite", "cizeta medicali france"], &[], "22.14.01.00.1"),
    (&["sl 500", "cizeta medicali france"], &[], "22.14.01.00.1"),
    (&["sl thermo", "cizeta medicali france"], &[], "05.14.01.00.1"),
    (&["cirom", "cizeta medicali france"], &[], "22.04.01.00.1"),
    (&["perfo uni 3", "cizeta medicali france"], &[], "22.04.03.00.1"),
    // CIZETA France, second pass (maintainer, 29.12.2026): "anato c2" first, the C1-C2 collar carries both.
    (&["anato c2", "cizeta medicali france"], &[], "22.12.02.00.1"),
    (&["anato c1", "cizeta medicali france"], &[], "22.12.01.00.1"),
    (&["atl seamless", "cizeta medicali france"], &[], "22.07.01.00.1"),
    (&["perfo poignet", "cizeta medicali france"], &[], "22.07.01.00.1"),
    (&["chut decharge", "cizeta medicali france"], &[], "26.01.04.02.1"),
    (&["gl 120", "cizeta medicali france"], &[], "22.04.01.00.1"),
    (&["gl strapp", "cizeta medicali france"], &[], "05.04.13.00.1"),
    (&["patella stab", "cizeta medicali france"], &[], "05.04.13.00.1"),
    (&["gl stab", "cizeta medicali france"], &[], "05.04.11.00.1"),
    (&["talo active", "cizeta medicali france"], &[], "22.02.02.00.1"),
    (&["talo protect", "cizeta medicali france"], &[], "05.02.12.00.1"),
    (&["talo stab", "cizeta medicali france"], &[], "05.02.11.00.1"),
    (&["varitec", "cizeta medicali france"], &[], "17.12.01.01.1"),
    // CIZETA WRAP adaptive wraps (maintainer, 29.12.2026): region stated in the trade name.
    (&["cizeta medicali spa", "cizeta wrap", "wrap fuss"], &[], "17.06.01.01.1"),
    (&["cizeta medicali spa", "cizeta wrap", "wrap wade"], &[], "17.06.01.02.1"),
    // Varisan round-knit stockings (CIZETA SpA, maintainer 29.12.2026): class 2 = 23-32 mmHg,
    // class 3 = 34-46 mmHg (manufacturer). One-leg tights count as A-G (the Bauerfeind "AG waist"
    // precedent), A-TM (men) as A-T. Class 1, ATE, flat-knit, Lipocare capris and gloves stay out.
    (&["cizeta medicali spa", "kkl2", "schwangerschaftsstrumpfhose"], &["varisan flat"], "17.02.01.09.1"),
    (&["cizeta medicali spa", "kkl2", " a-d "], &["varisan flat", "ulcus", "ulcer", "armstrumpf"], "17.02.01.01.1"),
    (&["cizeta medicali spa", "kkl2", " a-gh "], &["varisan flat", "ulcus", "ulcer", "armstrumpf"], "17.02.01.05.1"),
    (&["cizeta medicali spa", "kkl2", " a-gtl "], &["varisan flat", "ulcus", "ulcer", "armstrumpf"], "17.02.01.05.1"),
    (&["cizeta medicali spa", "kkl2", " a-gtr "], &["varisan flat", "ulcus", "ulcer", "armstrumpf"], "17.02.01.05.1"),
    (&["cizeta medicali spa", "kkl2", " einbein-strumpfhose a-t "], &["varisan flat", "ulcus", "ulcer", "armstrumpf"], "17.02.01.05.1"),
    (&["cizeta medicali spa", "kkl2", " a-g "], &["varisan flat", "ulcus", "ulcer", "armstrumpf"], "17.02.01.05.1"),
    (&["cizeta medicali spa", "kkl2", " a-tu "], &["varisan flat", "ulcus", "ulcer", "armstrumpf"], "17.02.01.09.1"),
    (&["cizeta medicali spa", "kkl2", " a-tm "], &["varisan flat", "ulcus", "ulcer", "armstrumpf"], "17.02.01.07.1"),
    (&["cizeta medicali spa", "kkl2", " a-t "], &["varisan flat", "ulcus", "ulcer", "armstrumpf"], "17.02.01.07.1"),
    (&["cizeta medicali spa", "kkl3", " a-d "], &["varisan flat", "ulcus", "ulcer", "armstrumpf"], "17.03.01.01.1"),
    (&["cizeta medicali spa", "kkl3", " a-gh "], &["varisan flat", "ulcus", "ulcer", "armstrumpf"], "17.03.01.05.1"),
    (&["cizeta medicali spa", "kkl3", " a-gtl "], &["varisan flat", "ulcus", "ulcer", "armstrumpf"], "17.03.01.05.1"),
    (&["cizeta medicali spa", "kkl3", " a-gtr "], &["varisan flat", "ulcus", "ulcer", "armstrumpf"], "17.03.01.05.1"),
    (&["cizeta medicali spa", "kkl3", " einbein-strumpfhose a-t "], &["varisan flat", "ulcus", "ulcer", "armstrumpf"], "17.03.01.05.1"),
    (&["cizeta medicali spa", "kkl3", " a-g "], &["varisan flat", "ulcus", "ulcer", "armstrumpf"], "17.03.01.05.1"),
    (&["cizeta medicali spa", "kkl3", " a-tm "], &["varisan flat", "ulcus", "ulcer", "armstrumpf"], "17.03.01.07.1"),
    (&["cizeta medicali spa", "kkl3", " a-t "], &["varisan flat", "ulcus", "ulcer", "armstrumpf"], "17.03.01.07.1"),
    (&["cizeta medicali spa", "varisan armsleeve", "kkl2"], &[], "17.02.01.11.1"),
    // Dr. Arabin silicone pessaries; the cerclage pessary (pregnancy) and the vaginal expander are none.
    (&["pessar", "dr. arabin gmbh"], &["cerclage", "scheidendehner"], "15.30.01.00.1"),
    // Milex silicone pessaries (Cooper Surgical): "alle Formen und Grössen".
    (&["incontinence dish and ring pessaries"], &[], "15.30.01.00.1"),
    // ZOLL LifeVest: the Class III monitor itself; its accessories already score there.
    (&["lifevest wearable defibrillator"], &[], "09.03.01.00.2"),
    // Zhende island dressings off the Superabsorber (the OneMed precedent of 08.12.).
    (&["absorbent adhesive dressing", "zhende"], &[], "35.01.10.10.1"),
    (&["transparent film dressing with absorbent pad", "zhende"], &[], "35.05.10.01.1"),
    // Fabrifoam finger strap (the Catell Buddy Strap precedent).
    (&["finger strap", "fabrifoam"], &[], "22.06.01.00.1"),
];

/// Check the curated forced-match rules against the raw (pre-enrichment)
/// combined text. Returns the pinned MiGeL item if a rule fires and its
/// position exists in the current XLSX (else falls through to the heuristic).
fn find_forced_match(
    raw_combined: &str,
    raw_fr: &str,
    migel_items: &[MigelItem],
) -> Option<usize> {
    // A token starting with `^` must sit at the very start of the text (23.12.2026).
    // The matcher text begins with the row's own trade name, so `^bort sellafix`
    // pins only the SellaFix row, not its siblings whose shared group deviceName
    // ("BORT SellaDur / BORT SellaFix K / …") repeats every sibling's name.
    // `fr^` anchors on the French text instead (29.12.2026): for a registrant that files
    // only French trade names (Gibaud), the combined text starts with the deviceName.
    let head = raw_combined.trim_start();
    let head_fr = raw_fr.trim_start();
    let has = |t: &&str| {
        if let Some(p) = t.strip_prefix("fr^") {
            head_fr.starts_with(p)
        } else if let Some(p) = t.strip_prefix('^') {
            head.starts_with(p)
        } else {
            raw_combined.contains(t)
        }
    };
    for &(all_of, none_of, position_nr) in FORCED_MATCHES {
        if all_of.iter().all(has)
            && !none_of.iter().any(has)
        {
            if let Some(idx) = migel_items.iter().position(|m| m.position_nr == position_nr) {
                return Some(idx);
            }
        }
    }
    None
}

// ===========================================================================
// Size-aware routing refiner
// ===========================================================================
// After the heuristic matcher picks a winning position, this layer moves the
// match to the correctly-sized sibling WITHIN the same clinical sub-group when
// the product states a matching dimension. It can never create or destroy a
// match, nor cross a clinical distinction — only relocate a match among true
// same-product size siblings. If the product states no parseable dimension, or
// the dimension is ambiguous / matches no sibling, the original winner stands.

/// Measurement unit that can immediately follow a number in product/position text.
#[derive(Clone, Copy, PartialEq)]
enum Unit {
    Cm,
    Mm,
    Ml,
    M,
    L,
    G,
}

/// A number token parsed out of text, with the unit that immediately follows it
/// (if any) and byte offsets used to detect `x`-separated area pairs.
struct NumTok {
    val: f64,
    unit: Option<Unit>,
    num_start: usize,
    end: usize,
}

/// Which dimension axis distinguishes the siblings of a routing sub-group.
#[derive(Clone, Copy, PartialEq)]
enum Axis {
    Area,
    Width,
    Volume,
    VolRange,
    Weight,
}

/// A set of MiGeL positions that are identical except for one dimension axis.
struct RouteGroup {
    axis: Axis,
    /// item indices into the `MigelItem` slice
    members: Vec<usize>,
}

/// Canonical string for a numeric value ("10", "7.5", "1.25" — no trailing zeros).
fn canon_num(v: f64) -> String {
    format!("{}", v)
}

/// Try to match a measurement unit at byte offset `k`, requiring a word boundary
/// after it (so "liter" is not read as unit "l"). Returns the unit and its end.
fn match_unit(b: &[u8], k: usize, n: usize) -> (Option<Unit>, usize) {
    let boundary = |end: usize| end >= n || !b[end].is_ascii_alphanumeric();
    // two-char units first so "ml"/"cm"/"mm" win over "m"
    for (s, u) in [
        (b"cm".as_slice(), Unit::Cm),
        (b"mm".as_slice(), Unit::Mm),
        (b"ml".as_slice(), Unit::Ml),
    ] {
        if k + 2 <= n && &b[k..k + 2] == s && boundary(k + 2) {
            return (Some(u), k + 2);
        }
    }
    for (ch, u) in [(b'm', Unit::M), (b'l', Unit::L), (b'g', Unit::G)] {
        if k < n && b[k] == ch && boundary(k + 1) {
            return (Some(u), k + 1);
        }
    }
    (None, k)
}

/// Scan all numbers (with optional decimal comma/point) and their trailing units.
fn scan_nums(text: &str) -> Vec<NumTok> {
    let b = text.as_bytes();
    let n = b.len();
    let mut out = Vec::new();
    let mut i = 0;
    while i < n {
        if !b[i].is_ascii_digit() {
            i += 1;
            continue;
        }
        let num_start = i;
        let mut j = i + 1;
        while j < n && b[j].is_ascii_digit() {
            j += 1;
        }
        if j + 1 < n && (b[j] == b'.' || b[j] == b',') && b[j + 1].is_ascii_digit() {
            j += 1;
            while j < n && b[j].is_ascii_digit() {
                j += 1;
            }
        }
        let val: f64 = text[num_start..j].replace(',', ".").parse().unwrap_or(f64::NAN);
        let mut k = j;
        while k < n && b[k] == b' ' {
            k += 1;
        }
        let (unit, uend) = match_unit(b, k, n);
        let end = if unit.is_some() { uend } else { j };
        out.push(NumTok {
            val,
            unit,
            num_start,
            end,
        });
        i = end;
    }
    out
}

/// True if the gap between two adjacent number tokens is an `x`/`×` separator and
/// both sides carry a cm-or-unitless unit (so "6cm x 4m" is NOT an area pair).
fn is_area_pair(text: &str, a: &NumTok, b: &NumTok) -> bool {
    let unit_ok = |u: Option<Unit>| matches!(u, None | Some(Unit::Cm));
    if !unit_ok(a.unit) || !unit_ok(b.unit) {
        return false;
    }
    if a.end > b.num_start {
        return false;
    }
    let sep = text[a.end..b.num_start].trim();
    sep.eq_ignore_ascii_case("x") || sep == "×"
}

fn product_area_keys(text: &str) -> Vec<String> {
    let toks = scan_nums(text);
    let mut keys = Vec::new();
    for w in toks.windows(2) {
        if is_area_pair(text, &w[0], &w[1]) {
            let (lo, hi) = (w[0].val.min(w[1].val), w[0].val.max(w[1].val));
            keys.push(format!("{}x{}", canon_num(lo), canon_num(hi)));
        }
    }
    keys
}

fn product_width_keys(text: &str) -> Vec<String> {
    let toks = scan_nums(text);
    let mut paired = vec![false; toks.len()];
    for i in 0..toks.len().saturating_sub(1) {
        if is_area_pair(text, &toks[i], &toks[i + 1]) {
            paired[i] = true;
            paired[i + 1] = true;
        }
    }
    toks.iter()
        .enumerate()
        .filter(|(i, t)| !paired[*i] && t.unit == Some(Unit::Cm))
        .map(|(_, t)| canon_num(t.val))
        .collect()
}

fn product_volume_points(text: &str) -> Vec<f64> {
    scan_nums(text)
        .iter()
        .filter(|t| t.unit == Some(Unit::Ml))
        .map(|t| t.val)
        .collect()
}

fn product_weight_keys(text: &str) -> Vec<String> {
    scan_nums(text)
        .iter()
        .filter(|t| t.unit == Some(Unit::G))
        .map(|t| canon_num(t.val))
        .collect()
}

/// Parse a volume range from position text: "bis N ml" → (0,N); "ab N ml" →
/// (N,+inf); "a-b ml" / "a bis b ml" → (a,b).
fn parse_vrange(low: &str) -> Option<(f64, f64)> {
    let toks = scan_nums(low);
    for w in toks.windows(2) {
        let (a, b) = (&w[0], &w[1]);
        if b.unit == Some(Unit::Ml) && a.end <= b.num_start {
            let sep = low[a.end..b.num_start].trim().to_lowercase();
            if sep == "-" || sep == "–" || sep == "bis" {
                return Some((a.val.min(b.val), a.val.max(b.val)));
            }
        }
    }
    if let Some(t) = toks.iter().find(|t| t.unit == Some(Unit::Ml)) {
        let before = low[..t.num_start].trim_end();
        if before.ends_with("bis") {
            return Some((0.0, t.val));
        }
        if before.ends_with("ab") {
            return Some((t.val, f64::INFINITY));
        }
    }
    None
}

/// Bezeichnung with dimension tokens removed, for grouping siblings. Strips
/// numbers, bare units, and pure-dimension labels (bis/ab/breite/länge/ø); keeps
/// every other word so clinical variants stay in separate groups.
fn strip_dim_head(bez: &str) -> String {
    let low = bez.replace('\n', " ").to_lowercase();
    low.split(|c: char| !c.is_alphanumeric())
        .filter(|w| {
            !w.is_empty()
                && !w.chars().any(|c| c.is_ascii_digit())
                && !matches!(
                    *w,
                    "bis" | "ab" | "breite" | "länge" | "laenge" | "ø" | "cm" | "mm" | "ml" | "m"
                        | "l" | "g"
                )
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// Parse the full (multi-line) Bezeichnung into a dimension signature.
fn compute_dims(bez: &str) -> Dims {
    let low = bez.replace('\n', " ").to_lowercase();
    Dims {
        head: strip_dim_head(bez),
        area: product_area_keys(&low),
        width: product_width_keys(&low),
        volume: product_volume_points(&low),
        weight: product_weight_keys(&low),
        vrange: parse_vrange(&low),
    }
}

/// Parent prefix of a position number (drops the constant ".1" suffix and the
/// varying leaf segment): "35.01.09.03.1" → "35.01.09".
fn dim_parent(pos: &str) -> String {
    let p = pos.strip_suffix(".1").unwrap_or(pos);
    match p.rfind('.') {
        Some(i) => p[..i].to_string(),
        None => p.to_string(),
    }
}

/// Per-axis member signatures as canonical strings, for axis detection.
fn axis_keys(d: &Dims, axis: Axis) -> Vec<String> {
    match axis {
        Axis::Area => d.area.clone(),
        Axis::Width => d.width.clone(),
        Axis::Volume => d.volume.iter().map(|v| canon_num(*v)).collect(),
        Axis::Weight => d.weight.clone(),
        Axis::VolRange => vec![],
    }
}

/// Does the sub-group vary on `axis` (>=2 members with a signature, >=2 distinct)?
fn varies_on(idxs: &[usize], items: &[MigelItem], axis: Axis) -> bool {
    use std::collections::BTreeSet;
    let sets: Vec<BTreeSet<String>> = idxs
        .iter()
        .map(|&i| axis_keys(&items[i].dims, axis).into_iter().collect())
        .collect();
    let nonempty = sets.iter().filter(|s| !s.is_empty()).count();
    let distinct: HashSet<&BTreeSet<String>> = sets.iter().collect();
    nonempty >= 2 && distinct.len() >= 2
}

/// Detect the discriminating axis of a candidate sub-group, if any.
fn detect_axis(idxs: &[usize], items: &[MigelItem]) -> Option<Axis> {
    if idxs
        .iter()
        .filter(|&&i| items[i].dims.vrange.is_some())
        .count()
        >= 2
    {
        return Some(Axis::VolRange);
    }
    for axis in [Axis::Area, Axis::Volume, Axis::Weight, Axis::Width] {
        if varies_on(idxs, items, axis) {
            return Some(axis);
        }
    }
    None
}

/// Build the routing sub-groups: bucket positions by (parent, dimension-stripped
/// head), keep buckets of >=2 that vary on exactly one dimension axis.
fn build_route_groups(items: &[MigelItem]) -> (Vec<RouteGroup>, HashMap<usize, usize>) {
    let mut buckets: HashMap<(String, String), Vec<usize>> = HashMap::new();
    for (i, it) in items.iter().enumerate() {
        if it.dims.head.is_empty() {
            continue;
        }
        buckets
            .entry((dim_parent(&it.position_nr), it.dims.head.clone()))
            .or_default()
            .push(i);
    }
    let mut groups = Vec::new();
    let mut item_group = HashMap::new();
    // deterministic order (HashMap iteration is unordered)
    let mut keys: Vec<_> = buckets.keys().cloned().collect();
    keys.sort();
    for key in keys {
        let idxs = &buckets[&key];
        if idxs.len() < 2 {
            continue;
        }
        if let Some(axis) = detect_axis(idxs, items) {
            let gid = groups.len();
            for &i in idxs {
                item_group.insert(i, gid);
            }
            groups.push(RouteGroup {
                axis,
                members: idxs.clone(),
            });
        }
    }
    (groups, item_group)
}

/// Refine the winning match to the correctly-sized sibling. Returns the winner
/// unchanged unless the product states a dimension that uniquely selects one
/// other member of the winner's routing group.
fn route_dimension(
    winner: usize,
    text: &str,
    items: &[MigelItem],
    index: &MigelSearchIndex,
) -> usize {
    let gid = match index.item_group.get(&winner) {
        Some(g) => *g,
        None => return winner,
    };
    let group = &index.route_groups[gid];
    let overlaps = |a: &[String], b: &[String]| a.iter().any(|x| b.contains(x));
    let matched: HashSet<usize> = match group.axis {
        Axis::Area => {
            let k = product_area_keys(text);
            group
                .members
                .iter()
                .copied()
                .filter(|&m| overlaps(&items[m].dims.area, &k))
                .collect()
        }
        Axis::Width => {
            let k = product_width_keys(text);
            group
                .members
                .iter()
                .copied()
                .filter(|&m| overlaps(&items[m].dims.width, &k))
                .collect()
        }
        Axis::Weight => {
            let k = product_weight_keys(text);
            group
                .members
                .iter()
                .copied()
                .filter(|&m| overlaps(&items[m].dims.weight, &k))
                .collect()
        }
        Axis::Volume => {
            let k = product_volume_points(text);
            group
                .members
                .iter()
                .copied()
                .filter(|&m| {
                    items[m]
                        .dims
                        .volume
                        .iter()
                        .any(|v| k.iter().any(|w| (v - w).abs() < 1e-9))
                })
                .collect()
        }
        Axis::VolRange => {
            let vals = product_volume_points(text);
            group
                .members
                .iter()
                .copied()
                .filter(|&m| match items[m].dims.vrange {
                    Some((lo, hi)) => vals.iter().any(|&v| {
                        if lo == 0.0 {
                            v > 0.0 && v <= hi
                        } else {
                            v >= lo && v <= hi
                        }
                    }),
                    None => false,
                })
                .collect()
        }
    };
    if matched.len() == 1 {
        matched.into_iter().next().unwrap()
    } else {
        winner
    }
}

/// Find the best-matching MiGeL item for a product.
/// CRITICAL: Each language's keywords are scored ONLY against the same language's
/// product description. This prevents cross-language false positives (e.g.,
/// French "pression" matching inside German "Kompressionsschraube").
pub fn find_best_migel_match<'a>(
    desc_de: &str,
    desc_fr: &str,
    desc_it: &str,
    brand: &str,
    device_type: &str,
    risk_class: &str,
    migel_items: &'a [MigelItem],
    search_index: &MigelSearchIndex,
) -> Option<&'a MigelItem> {
    // Step -1: curated forced matches on the RAW text (pre-enrichment, so the
    // rules can't be triggered by enrichment side effects). Highest priority:
    // these are verified brand/category-exclusive pins and deliberately outrank
    // the metadata gate below (e.g. Omnipod 5 is CLASS_III yet genuine MiGeL).
    let raw_combined =
        normalize_german(&format!("{} {} {} {}", desc_de, desc_fr, desc_it, brand)).to_lowercase();
    let raw_fr = normalize_german(desc_fr).to_lowercase();
    if let Some(idx) = find_forced_match(&raw_combined, &raw_fr, migel_items) {
        // Forced pins name a single position, but many dressing/plaster/bandage
        // pins (pflasterspule, sparablanc, combifix, conviva) target a size
        // family — refine the pin to the correctly-sized sibling when the raw
        // text states a matching dimension (no-op when the target isn't a size
        // family or no dimension is stated).
        let routed = route_dimension(idx, &raw_combined, migel_items, search_index);
        return Some(&migel_items[routed]);
    }

    // Step -0.5: hard metadata gate — IVD and Class III devices never reach
    // the heuristic matcher, immunizing them against keyword drift.
    if is_metadata_excluded(device_type, risk_class) {
        return None;
    }

    // Enrich with German translations of English medical terms before normalizing
    let de_enriched = enrich_with_german(&format!("{} {}", desc_de, brand));
    let de_lower = normalize_german(&de_enriched).to_lowercase();
    let fr_lower = normalize_german(&format!("{} {}", desc_fr, brand)).to_lowercase();
    let it_lower = normalize_german(&format!("{} {}", desc_it, brand)).to_lowercase();

    // If all language fields are identical, the product likely has English-only text.
    // Skip FR/IT scoring to prevent cross-language false positives (e.g., English
    // "catheter" matching FR keyword "cathéter" for a completely different device type).
    let fr_is_distinct = desc_fr != desc_de;
    let it_is_distinct = desc_it != desc_de;

    // Combined text only for candidate finding (broad pre-filter)
    let combined = format!("{} {} {}", de_lower, fr_lower, it_lower);

    // Pre-split text into words for word-level matching in scoring
    let de_words = split_words(&de_lower);
    let fr_words = split_words(&fr_lower);
    let it_words = split_words(&it_lower);

    // Step 0: Check universal exclusions (interventional/surgical devices)
    if is_universally_excluded(&combined, migel_items) {
        return None;
    }

    // Step 1: Find candidate items via Aho-Corasick automaton (single overlapping scan)
    let mut candidates: HashSet<usize> = HashSet::new();
    let input = Input::new(&combined);
    for mat in search_index.automaton.find_overlapping_iter(input) {
        for &idx in &search_index.pattern_items[mat.pattern().as_usize()] {
            candidates.insert(idx);
        }
    }

    // Step 2: Score each candidate using WORD-LEVEL matching against per-language text
    // DE uses fuzzy word matching (handles German plural/case: Orthese/Orthesen)
    // FR/IT use exact word matching only
    // Secondary keywords from additional lines count as bonus matches
    let mut passing: Vec<(usize, f64, usize, f64)> = candidates
        .iter()
        .filter_map(|&idx| {
            let item = &migel_items[idx];
            // Primary scores (first-line keywords)
            // Skip FR/IT scoring if the product has identical text in all fields
            // Check negative keywords before scoring
            if is_excluded_by_negative_keywords(&combined, &item.position_nr) {
                return None; // filtered out; tracked via passing count vs candidate count
            }

            let idf = &search_index.idf_weights;
            let (score_de, max_len_de, count_de, idf_de) =
                keyword_score(&de_words, &item.keywords_de, true, true, idf);
            let (score_fr, max_len_fr, count_fr, idf_fr) = if fr_is_distinct {
                keyword_score(&fr_words, &item.keywords_fr, false, false, idf)
            } else {
                (0.0, 0, 0, 0.0)
            };
            let (score_it, max_len_it, count_it, idf_it) = if it_is_distinct {
                keyword_score(&it_words, &item.keywords_it, false, false, idf)
            } else {
                (0.0, 0, 0, 0.0)
            };

            // Secondary bonus matches: only count if at least 1 primary keyword matched
            let (_, sec_max_de, sec_count_de, _) = if count_de > 0 {
                keyword_score(&de_words, &item.secondary_de, true, true, idf)
            } else {
                (0.0, 0, 0, 0.0)
            };
            let (_, sec_max_fr, sec_count_fr, _) = if count_fr > 0 && fr_is_distinct {
                keyword_score(&fr_words, &item.secondary_fr, false, false, idf)
            } else {
                (0.0, 0, 0, 0.0)
            };
            let (_, sec_max_it, sec_count_it, _) = if count_it > 0 && it_is_distinct {
                keyword_score(&it_words, &item.secondary_it, false, false, idf)
            } else {
                (0.0, 0, 0, 0.0)
            };

            // Category hierarchy bonus (DE only): boosts IDF ranking but does NOT
            // count toward the match count threshold (to prevent generic category
            // terms from pushing weak matches over the threshold)
            let (_, cat_max_de, _, cat_idf_de) = if count_de > 0 {
                keyword_score(&de_words, &item.category_de, true, true, idf)
            } else {
                (0.0, 0, 0, 0.0)
            };

            // Total count = primary + secondary (category NOT included in count)
            let total_de = count_de + sec_count_de;
            let total_fr = count_fr + sec_count_fr;
            let total_it = count_it + sec_count_it;
            let max_de = max_len_de.max(sec_max_de).max(cat_max_de);
            let max_fr = max_len_fr.max(sec_max_fr);
            let max_it = max_len_it.max(sec_max_it);

            // Pick the best-scoring language (by primary score for threshold)
            let (best_score, best_max_len, best_count) = [
                (score_de, max_de, total_de),
                (score_fr, max_fr, total_fr),
                (score_it, max_it, total_it),
            ]
            .iter()
            .copied()
            .max_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal))
            .unwrap_or((0.0, 0, 0));

            // Best IDF score across languages (for ranking among passing candidates)
            // Category IDF bonus rewards matches where product text aligns with
            // the MiGeL item's parent category (e.g., "Injektions-" for needle items)
            let best_idf = idf_de.max(idf_fr).max(idf_it) + cat_idf_de * 0.5;

            // Bidirectional bonus: reward matches where the matched keyword(s)
            // cover a large fraction of the product's significant words.
            // A product named "Katheterventil" matching MiGeL "Katheterventil" gets
            // high coverage (1.0), while a 30-word surgical instrument description
            // matching one keyword gets low coverage (~0.03).
            let significant_words = de_words.iter().filter(|w| w.len() >= 4).count().max(1) as f64;
            let coverage = best_count as f64 / significant_words;
            let best_idf = best_idf + coverage * 0.3;

            // Phrase matching bonus: if the MiGeL Bezeichnung (first line) appears
            // as a substring in the product text, it's a very strong signal.
            let bez_lower = normalize_german(&item.bezeichnung).to_lowercase();
            let phrase_bonus = if bez_lower.len() >= 8 && de_lower.contains(&bez_lower) {
                1.0 // strong boost for exact phrase match
            } else {
                0.0
            };
            let best_idf = best_idf + phrase_bonus;

            // DE significant word count (for length penalty on verbose descriptions)
            let de_sig_words = de_words.iter().filter(|w| w.len() >= 4).count();

            // Match criteria (length-based score for stable thresholds):
            // - 2+ matched keywords: score >= 0.3, max keyword len >= 6
            // - 1 matched keyword: score >= 0.5, keyword len >= 8
            // - Very long DE descriptions (15+ significant words) with single keyword:
            //   require higher score (>= 0.7) to reduce random keyword overlap in
            //   verbose surgical instrument descriptions
            let passes = if best_count >= 2 {
                best_score >= 0.3 && best_max_len >= 6
            } else if de_sig_words >= 15 {
                best_score >= 0.7 && best_max_len >= 8
            } else {
                best_score >= 0.5 && best_max_len >= 8
            };

            if passes {
                // Use IDF score for ranking (prefers matches on rare, specific keywords)
                Some((idx, best_idf, best_max_len, best_score))
            } else {
                None
            }
        })
        .collect::<Vec<_>>();

    // Sort by IDF score descending, then max_len descending, then position_nr
    // ascending. The final tiebreak is essential for determinism: candidates
    // come from a HashSet, so exact score ties (common between sibling
    // positions like Kauf/Miete variants) would otherwise flip randomly
    // between runs, producing phantom diffs in the daily output.
    passing.sort_by(|a, b| {
        b.1.partial_cmp(&a.1)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then(b.2.cmp(&a.2))
            .then(
                migel_items[a.0]
                    .position_nr
                    .cmp(&migel_items[b.0].position_nr),
            )
    });

    // Return the best-ranked candidate, refined to the correctly-sized sibling
    // when the product states a matching dimension (size-aware routing).
    passing.first().map(|&(idx, _, _, _)| {
        let routed = route_dimension(idx, &combined, migel_items, search_index);
        &migel_items[routed]
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Golden-set regression test: ~310 rows sampled from the audited &
    /// verified 02.07.2026 matcher output (2 exemplars per company × code
    /// family), plus every adversarially-confirmed false-positive cluster as
    /// expected-NONE, the excluded-company list, deliberate never-match
    /// exemplars (hearing aids, surgical, dental, imaging, IVD, stents, MRI
    /// coils), and the curated forced-match pins. Runs against the pinned
    /// MiGeL XLSX in tests/fixtures/ so BAG list updates can't shift results.
    ///
    /// GTIN-override-layer rows (SIGVARIS shop DB) are deliberately absent —
    /// they never reach `find_best_migel_match`.
    ///
    /// If this test fails after an intentional rule change: inspect every
    /// listed row, confirm each delta is intended, and regenerate the fixture
    /// from a verified run.
    #[test]
    fn golden_set() {
        golden_set_against(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/migel.xlsx"), "");
    }

    /// The same golden set against the pre-published 01.01.2027 edition (23.12.2026),
    /// so the switch on 01.01.2027 is tested before it happens. Rows whose expected
    /// code differs in 2027 carry it in `golden_set_2027.tsv` (udiDi-free: keyed by the
    /// note column), which overrides the main file.
    #[test]
    fn golden_set_2027() {
        golden_set_against(
            concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/migel_2027.xlsx"),
            include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/golden_set_2027.tsv")),
        );
    }

    fn golden_set_against(xlsx: &str, overrides_2027: &str) {
        let overrides: std::collections::HashMap<&str, &str> = overrides_2027
            .lines()
            .filter(|l| !l.starts_with('#') && !l.trim().is_empty())
            .filter_map(|l| l.split_once('\t').map(|(note, code)| (note, code)))
            .collect();
        let items = parse_migel_items(xlsx).expect("parse pinned MiGeL XLSX fixture");
        let index = build_search_index(&items).expect("build search index");
        let tsv = include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/golden_set.tsv"
        ));

        let mut failures: Vec<String> = Vec::new();
        let mut total = 0;
        for line in tsv.lines().skip(1) {
            if line.trim().is_empty() {
                continue;
            }
            let f: Vec<&str> = line.split('\t').collect();
            assert!(f.len() >= 8, "malformed golden row: {}", line);
            let (de, fr, it, brand, dtype, risk, expected, note) =
                (f[0], f[1], f[2], f[3], f[4], f[5], f[6], f[7]);
            let expected = overrides.get(note).copied().unwrap_or(expected);
            total += 1;

            // Replicate the company-exclusion gate applied by run_migel/gui
            // before the matcher is invoked.
            let got_code = if EXCLUDED_COMPANIES.contains(&brand) {
                "NONE".to_string()
            } else {
                find_best_migel_match(de, fr, it, brand, dtype, risk, &items, &index)
                    .map(|m| m.position_nr.clone())
                    .unwrap_or_else(|| "NONE".to_string())
            };

            if got_code != expected {
                let snippet: String = de.chars().take(90).collect();
                failures.push(format!(
                    "[{}] brand={} expected={} got={} | {}",
                    note, brand, expected, got_code, snippet
                ));
            }
        }

        assert!(
            failures.is_empty(),
            "{} of {} golden rows failed:\n{}",
            failures.len(),
            total,
            failures.join("\n")
        );
    }

}
