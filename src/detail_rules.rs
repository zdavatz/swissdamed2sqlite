//! Rules on the details DB for registrants whose list rows do not name the
//! product (26.12.2026). DJO files "DONJOY PLAYMAKER II" for braces, strap kits
//! and hinge parts alike; only `additionalDescription` tells them apart, and
//! the list endpoint the matcher runs on does not carry it.
//!
//! The rules live in `detail_rules.txt`. The result has the shape of the
//! SIGVARIS overrides (code, or `None` = never a match) and is consulted at the
//! same place, before the pins. Rows without details yet (filed today) fall
//! through to the normal matcher and are seen here from the next run on.

use std::collections::HashMap;

const RULES: &str = include_str!("detail_rules.txt");

struct Rule {
    company: &'static str,
    code: Option<&'static str>,
    tokens: Vec<&'static str>,
}

fn rules() -> Vec<Rule> {
    RULES
        .lines()
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
        .filter_map(|l| {
            let mut p = l.splitn(3, ';');
            let (company, code, tokens) = (p.next()?, p.next()?, p.next()?);
            Some(Rule {
                company,
                code: (code != "-").then_some(code),
                tokens: tokens.split('|').map(|t| t.trim_end_matches('\r')).collect(),
            })
        })
        .collect()
}

/// `Some(Some(code))` = pinned, `Some(None)` = never a match, `None` = no rule.
fn decide(
    rules: &[Rule],
    company: &str,
    emdn: &str,
    model: &str,
    description: &str,
    reference: &str,
) -> Option<Option<&'static str>> {
    let desc = description.trim().to_lowercase();
    let reference = reference.trim().to_lowercase();
    let all = format!("{} / {} / {}", emdn.to_lowercase(), model.trim().to_lowercase(), desc);
    rules
        .iter()
        .filter(|r| r.company == company)
        .find(|r| {
            r.tokens.iter().any(|t| {
                if let Some(p) = t.strip_prefix('^') {
                    desc.starts_with(p)
                } else if let Some(p) = t.strip_prefix('@') {
                    desc.contains(p)
                } else if let Some(p) = t.strip_prefix('=') {
                    reference.starts_with(p)
                } else {
                    all.contains(t)
                }
            })
        })
        .map(|r| r.code)
}

/// Decisions per udiDiCode for every company named in the rules. Best-effort:
/// empty when there is no details DB.
pub fn load(db_dir: &std::path::Path) -> HashMap<String, Option<String>> {
    let mut out = HashMap::new();
    let Some(path) = crate::details::find_latest_db(db_dir) else {
        return out;
    };
    let Ok(conn) = rusqlite::Connection::open_with_flags(
        &path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    ) else {
        return out;
    };
    let rules = rules();
    let mut companies: Vec<&str> = rules.iter().map(|r| r.company).collect();
    companies.sort_unstable();
    companies.dedup();
    for company in companies {
        let Ok(mut stmt) = conn.prepare(
            "SELECT udiDiCode, COALESCE(emdnCode,''), COALESCE(json_extract(rawJson,'$.basicUdi.modelName'),''), \
             COALESCE(additionalDescription,''), \
             COALESCE(json_extract(rawJson,'$.udiDi.referenceNumber'),'') FROM udi_details WHERE companyName = ?1",
        ) else {
            continue;
        };
        let Ok(rows) = stmt.query_map([company], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
            ))
        }) else {
            continue;
        };
        for (udi, emdn, model, desc, reference) in rows.flatten() {
            if let Some(d) = decide(&rules, company, &emdn, &model, &desc, &reference) {
                out.insert(udi, d.map(str::to_string));
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rules_are_well_formed() {
        let r = rules();
        let lines = RULES.lines().filter(|l| !l.is_empty() && !l.starts_with('#')).count();
        assert_eq!(r.len(), lines);
        for x in &r {
            assert!(x.tokens.iter().all(|t| t.len() > 2), "empty token in {:?}", x.tokens);
            assert!(x.tokens.iter().all(|t| *t == t.to_lowercase()), "upper case in {:?}", x.tokens);
        }
        // Every position exists in the MiGeL edition in force since 01.01.2027.
        let items = crate::migel::parse_migel_items("tests/fixtures/migel_2027.xlsx").unwrap();
        for c in r.iter().filter_map(|x| x.code) {
            assert!(items.iter().any(|m| m.position_nr == c), "no position {c}");
        }
    }

    #[test]
    fn rows_of_01_01_2027() {
        let r = rules();
        let pin = |c: &'static str| Some(Some(c));
        let none = Some(None);
        let o = |t: &str| decide(&r, "ORLIMAN S.L.U.", "Y061209", "", t, "");
        // same product group, construction only in the description
        assert_eq!(o("KNEE SUPPORT OPEN KNEECAP WITH STAY, size 1"), pin("05.04.13.00.1"));
        assert_eq!(o("KNEE SUPPORT W/OPENED PATELLA, size 1"), pin("05.04.12.00.1"));
        assert_eq!(o("POLYCENTRIC HINGED KNEE SUPPORT, size 1"), pin("22.04.01.00.1"));
        assert_eq!(o("LONG ROM HINGED KNEE SUPPORT, size 1"), pin("22.04.04.00.1"));
        assert_eq!(o("LUMBAR SUPPORT BELT (GREY), size 2"), pin("05.14.01.00.1"));
        assert_eq!(o("REINFORCED LUMBAR SUPPORT BELT, size 2"), pin("22.14.01.00.1"));
        assert_eq!(o("ANKLE SUPPORT, size 2"), pin("22.02.02.00.1"));
        assert_eq!(o("BLACK ANKLE BRACE, size 2"), pin("05.02.10.00.1"));
        assert_eq!(o("HUMERUS BRACE IN THERMOPLASTIC, size 2"), pin("23.24.01.00.1"));
        assert_eq!(o("WEDGES FOR WALKER, size 2"), none);
        assert_eq!(o("ADULT-SIZE ORTHOTICS AND PLASTER COVER - LONG ARM, one size"), none);
        // no rule: walkers, arm slings and abdominal bands stay with the matcher
        assert_eq!(o("FIX AIR WALKER, size 2"), None);
        assert_eq!(o("ARM SLING, size 2"), None);
        // TIDI names the PICC only in the description; Medeco states sterility only in the details
        let t = |t: &str| decide(&r, "TIDI Products, LLC", "M04010299", "", t, "");
        assert_eq!(t("for Bard® PICC and CVC"), pin("03.07.04.02.1"));
        assert_eq!(t("for Medcomp® Dialysis Catheter"), None);
        let m = |n: &str| decide(&r, "Medeco B.V.", "M040204", "", "", n);
        assert_eq!(m("170072"), none);
        assert_eq!(m("170002"), None);
        let b = |n: &str| decide(&r, "B. Braun Melsungen AG", "A020108", "", "", n);
        assert_eq!(b("4618010-07"), pin("03.01.07.03.1"));
        assert_eq!(b("4618020-07"), pin("03.01.07.04.1"));
    }

    #[test]
    fn djo_products_and_spare_parts() {
        let r = rules();
        let d = |e: &str, m: &str, t: &str| decide(&r, "DJO, LLC", e, m, t, "");
        let pin = |c: &'static str| Some(Some(c));
        let none = Some(None);
        // same model, brace vs. spare part
        assert_eq!(d("Y061209", "DONJOY PLAYMAKER II", "SPL,DRTX PLAYMAKER DONUT POP"), pin("22.04.01.00.1"));
        assert_eq!(d("Y061209", "DONJOY PLAYMAKER II", "DROPLOCK HINGE KIT"), none);
        assert_eq!(d("Y061209", "DONJOY OA NANO, 4TITUDE OA NANO, OA ADJUSTER", "OA NANO, MEDIAL, RT, L"), pin("22.04.02.00.1"));
        assert_eq!(d("Y061280", "DONJOY OA NANO, 4TITUDE OA NANO, OA ADJUSTER", "KIT, LINER REPLACEMENT, OA NANO, LAT"), none);
        assert_eq!(d("Y061280", "DONJOY ROTULAX", "ROTULAX KNEE, SIZE 1"), pin("22.04.01.00.1"));
        assert_eq!(d("Y061280", "DONJOY 4-TITUDE", "STRAP TAB WIRE,7,L"), none);
        assert_eq!(d("Y060621", "DONJOY ULTRASLING III", "ULTRASLING III, AB, BLK, S"), pin("22.09.03.00.1"));
        assert_eq!(d("Y060621", "DONJOY ULTRASLING III", "SLING ASSY,LARGE"), none);
        // the model names another product
        assert_eq!(d("Y06120601", "DONJOY ACHILLOFORCE AIR", "Aircast Airfree Size S Right"), pin("22.02.01.00.1"));
        assert_eq!(d("Y060308", "PROCARE PREMIUM PANEL ELASTIC BINDER", "UNIVERSAL RIB BELT / MALE"), pin("05.13.02.00.1"));
        assert_eq!(d("Y060308", "PROCARE PREMIUM PANEL ELASTIC BINDER", "12\" ABDOMINAL BINDER,L"), pin("05.11.10.00.1"));
        // French compression classes are not the MiGeL classes
        assert_eq!(d("M030405", "AIRCAST VEINAX", "KNEE MICROFIBRE - CLASS 2 LONG - BEIGE - SZ 1"), none);
        // no rule: normal matcher; other companies are untouched
        assert_eq!(d("Y063303", "DR. COMFORT RUTH", "Ruth Black 9.5 XW"), None);
        assert_eq!(decide(&r, "Other", "Y061209", "DONJOY PLAYMAKER II", "PLAYMAKER, L", ""), None);
    }

    #[test]
    fn elastomeric_pumps_by_volume() {
        let r = rules();
        let d = |c: &str, e: &str, m: &str, t: &str, n: &str| decide(&r, c, e, m, t, n);
        let (small, large, variable) =
            (Some(Some("03.06.02.01.1")), Some(Some("03.06.02.02.1")), Some(Some("03.06.02.04.1")));
        let fixed = "A05010101";
        assert_eq!(d("Adria Med S.r.l.", fixed, "EASYFLOW", "", "LF0200"), small);
        assert_eq!(d("Adria Med S.r.l.", fixed, "EASYFLOW", "", "BM004"), large);
        assert_eq!(d("ADRIA MED S.r.l", fixed, "", "", "AMF0050R"), small);
        assert_eq!(d("ADRIA MED S.r.l", fixed, "", "", "ABF0050R"), large);
        let bb = "B. Braun Melsungen AG";
        assert_eq!(d(bb, fixed, "", "EASYPUMP II ST 100-1-S", "1"), small);
        assert_eq!(d(bb, fixed, "", "EASYPUMP II LT 125-25-S", "1"), large);
        assert_eq!(d(bb, "A0101010201", "", "OMNICAN FINE", "1"), None);
        assert_eq!(d("Baxter Healthcare SA", "A05010102", "", "", "2C1154KP"), variable);
        assert_eq!(d("Baxter Healthcare SA", fixed, "", "", "2C2109K"), small);
        assert_eq!(d("H.S. Hospital Service S.P.A.", "A05010201", "", "", "MF1BLU"), variable);
        assert_eq!(d("H.S. Hospital Service S.P.A.", fixed, "", "", "INF330-10"), large);
        assert_eq!(d("Nipro Corporation", fixed, "", "", "SFS-1001DP-EJ"), small);
        assert_eq!(d("Nipro Corporation", fixed, "", "", "SFS-10-25P-EJ"), large);
        assert_eq!(d("S&S Med Co.,Ltd.", "A05010201", "VL17", "", "VL17"), variable);
        assert_eq!(d("S&S Med Co.,Ltd.", fixed, "X80", "", "X80"), large);
        assert_eq!(d("S&S Med Co.,Ltd.", fixed, "L50", "", "L50"), None);
    }

    #[test]
    fn orthoservice_sat_and_accessories() {
        let r = rules();
        let d = |t: &str| decide(&r, "Orthoservice AG", "Y060308", "1322", t, "1322");
        assert_eq!(d("LOW ORTHOSIS FOR STABILISING AND SUPPORTING THE LUMBAR SPINE, WITH RIGID AND THERMOFORMABLE PADS (REGULAR) "), Some(Some("22.14.01.00.1")));
        assert_eq!(d("PADDED ORTHOSIS FOR STABILISING AND SUPPORTING THE DORSO-LUMBAR RACHIS, WITH RIGID AND THERMOFORMABLE PADS (MAN) "), Some(Some("22.15.01.00.1")));
        assert_eq!(d("HIGH ORTHOSIS FOR FRAME DLS 2701 OR ILICROX 2702 (MAN) "), Some(None));
        assert_eq!(d("PADDING "), Some(None));
        assert_eq!(d("ELBOW BRACE WITH R.O.M HINGE "), None);
        assert_eq!(d("LOW ELASTIC ORTHOSIS FOR STABILISING AND SUPPORTING THE LUMBAR SPINE, WITH THERMOFORMABLE PAD "), None);
    }

    #[test]
    fn zhende_film_and_fleece_dressings() {
        let r = rules();
        let d = |e: &str, n: &str| decide(&r, "Zhende Medical Co Ltd", e, "", "", n);
        assert_eq!(d("M04010102", "719005"), Some(Some("35.05.10.01.1")));
        assert_eq!(d("M04010101", "718005"), Some(Some("35.01.10.10.1")));
        assert_eq!(d("M04010101", "SSDN1010A"), None);
        assert_eq!(d("M04010101", "4457"), None);
        assert_eq!(d("M04010202", "220947"), Some(Some("35.05.10.10.1")));
        assert_eq!(d("M04010201", "138941"), Some(Some("35.01.09.30.1")));
        assert_eq!(d("M04010201", "401620"), Some(Some("35.01.09.01.1")));
    }
}
