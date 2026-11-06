//! Standalone (no criterion/pprof) comparison of struct-column parsing vs.
//! an equivalent flat scalar schema, to isolate the cost of struct support.
//!
//! Run with: cargo run --release --example struct_overhead

use std::time::Instant;
use wpilog_polars::WpilogParser;

fn write_header(data: &mut Vec<u8>) {
    data.extend_from_slice(b"WPILOG");
    data.extend_from_slice(&[0x00, 0x01]);
    data.extend_from_slice(&[0x00, 0x00, 0x00, 0x00]);
}

const HEADER_BYTE: u8 = 0x10; // entry_len=1, size_len=1, timestamp_len=2

fn push_control_start(data: &mut Vec<u8>, entry: u32, ts: u16, name: &str, type_name: &str) {
    let mut payload = Vec::new();
    payload.push(0x00);
    payload.extend_from_slice(&entry.to_le_bytes());
    payload.extend_from_slice(&(name.len() as u32).to_le_bytes());
    payload.extend_from_slice(name.as_bytes());
    payload.extend_from_slice(&(type_name.len() as u32).to_le_bytes());
    payload.extend_from_slice(type_name.as_bytes());
    payload.extend_from_slice(&[0x00, 0x00, 0x00, 0x00]);

    data.push(HEADER_BYTE);
    data.push(0x00);
    data.push(payload.len() as u8);
    data.extend_from_slice(&ts.to_le_bytes());
    data.extend_from_slice(&payload);
}

fn push_data_record(data: &mut Vec<u8>, entry: u32, ts: u16, payload: &[u8]) {
    data.push(HEADER_BYTE);
    data.push(entry as u8);
    data.push(payload.len() as u8);
    data.extend_from_slice(&ts.to_le_bytes());
    data.extend_from_slice(payload);
}

fn build_flat(num_records: usize) -> Vec<u8> {
    let mut data = Vec::new();
    write_header(&mut data);
    push_control_start(&mut data, 1, 0, "x", "double");
    push_control_start(&mut data, 2, 0, "y", "double");
    push_control_start(&mut data, 3, 0, "theta", "double");

    for i in 0..num_records {
        let ts = i as u16;
        let x = (i as f64) * 1.5;
        let y = (i as f64) * 2.5;
        let theta = (i as f64) * 0.01;
        push_data_record(&mut data, 1, ts, &x.to_le_bytes());
        push_data_record(&mut data, 2, ts, &y.to_le_bytes());
        push_data_record(&mut data, 3, ts, &theta.to_le_bytes());
    }
    data
}

fn build_struct(num_records: usize) -> Vec<u8> {
    let mut data = Vec::new();
    write_header(&mut data);
    push_control_start(&mut data, 1, 0, "/.schema/struct:Pose2d", "structschema");
    push_data_record(&mut data, 1, 0, b"double x;double y;double theta");
    push_control_start(&mut data, 2, 0, "pose", "struct:Pose2d");

    for i in 0..num_records {
        let ts = i as u16;
        let x = (i as f64) * 1.5;
        let y = (i as f64) * 2.5;
        let theta = (i as f64) * 0.01;
        let mut payload = Vec::with_capacity(24);
        payload.extend_from_slice(&x.to_le_bytes());
        payload.extend_from_slice(&y.to_le_bytes());
        payload.extend_from_slice(&theta.to_le_bytes());
        push_data_record(&mut data, 2, ts, &payload);
    }
    data
}

fn time_it<F: Fn() -> Vec<u8>>(label: &str, n: usize, build: F, iters: u32) {
    let data = build();
    let mut durations = Vec::with_capacity(iters as usize);

    for _ in 0..iters {
        let d = data.clone();
        let start = Instant::now();
        let df = WpilogParser::from_bytes(d).unwrap();
        let elapsed = start.elapsed();
        std::hint::black_box(&df);
        durations.push(elapsed);
    }

    durations.sort();
    let median = durations[durations.len() / 2];
    let min = durations[0];
    let per_row_ns = median.as_nanos() as f64 / n as f64;

    println!(
        "{:>8} n={:<7} median={:>9.3}ms  min={:>9.3}ms  {:.0} ns/row",
        label,
        n,
        median.as_secs_f64() * 1000.0,
        min.as_secs_f64() * 1000.0,
        per_row_ns
    );
}

fn main() {
    for &n in &[1_000usize, 10_000, 50_000] {
        let iters = if n >= 50_000 { 5 } else { 20 };
        time_it("flat", n, || build_flat(n), iters);
        time_it("struct", n, || build_struct(n), iters);
        println!();
    }
}
