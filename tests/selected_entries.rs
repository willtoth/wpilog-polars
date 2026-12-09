//! `from_bytes_selected` decodes only the chosen entries.

use polars::prelude::*;
use wpilog_polars::WpilogParser;

fn lp(s: &[u8]) -> Vec<u8> {
    [&(s.len() as u32).to_le_bytes()[..], s].concat()
}

fn record(buf: &mut Vec<u8>, entry: u32, us: u64, data: &[u8]) {
    buf.push(0x7f);
    buf.extend(entry.to_le_bytes());
    buf.extend((data.len() as u32).to_le_bytes());
    buf.extend(us.to_le_bytes());
    buf.extend(data);
}

fn start(buf: &mut Vec<u8>, id: u32, name: &str, ty: &str) {
    let mut d = vec![0u8];
    d.extend(id.to_le_bytes());
    for s in [name, ty, ""] {
        d.extend(lp(s.as_bytes()));
    }
    record(buf, 0, 0, &d);
}

fn sample_log() -> Vec<u8> {
    let mut b = b"WPILOG\x00\x01".to_vec();
    b.extend(lp(b""));
    start(&mut b, 1, "/.schema/struct:Pt", "structschema");
    record(&mut b, 1, 1, b"double x;double y");
    start(&mut b, 2, "/A", "double");
    start(&mut b, 3, "/B", "int64");
    start(&mut b, 4, "/P", "struct:Pt");
    for i in 0..5u64 {
        record(&mut b, 2, 100 + i, &(i as f64).to_le_bytes());
        record(&mut b, 3, 200 + i, &(i as i64).to_le_bytes());
        let mut p = (i as f64).to_le_bytes().to_vec();
        p.extend((2.0 * i as f64).to_le_bytes());
        record(&mut b, 4, 300 + i, &p);
    }
    b
}

#[test]
fn selects_subset_and_skips_other_timestamps() {
    let df = WpilogParser::from_bytes_selected(&sample_log(), |n| n == "/A").unwrap();
    let names: Vec<&str> = df.get_column_names().iter().map(|n| n.as_str()).collect();
    assert_eq!(names, ["timestamp", "/A"]);
    // Only /A's timestamps produce rows.
    assert_eq!(df.height(), 5);
    assert_eq!(df.column("/A").unwrap().f64().unwrap().sum(), Some(10.0));
}

#[test]
fn selected_struct_still_decodes() {
    let df = WpilogParser::from_bytes_selected(&sample_log(), |n| n == "/P").unwrap();
    assert!(matches!(
        df.column("/P").unwrap().dtype(),
        DataType::Struct(_)
    ));
    assert_eq!(df.height(), 5);
}

#[test]
fn matches_full_parse_for_selected_columns() {
    let full = WpilogParser::from_bytes(sample_log()).unwrap();
    let sel = WpilogParser::from_bytes_selected(&sample_log(), |n| n == "/A" || n == "/B").unwrap();
    let full = full
        .lazy()
        .select([col("timestamp"), col("/A"), col("/B")])
        .filter(col("/A").is_not_null().or(col("/B").is_not_null()))
        .collect()
        .unwrap();
    assert!(full.equals_missing(&sel));
}

#[test]
fn empty_selection_yields_timestamp_only() {
    let df = WpilogParser::from_bytes_selected(&sample_log(), |_| false).unwrap();
    assert_eq!(df.width(), 1);
    assert_eq!(df.height(), 0);
}
