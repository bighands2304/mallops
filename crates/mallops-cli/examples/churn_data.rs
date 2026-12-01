//! Generates the synthetic churn dataset of `examples/churn` (std only, fixed seed).
//!
//! Usage: `cargo run -p mallops-cli --example churn_data -- <dir>` writes
//! `<dir>/customers.csv` (400 rows, with `churned`) and `<dir>/holdout.csv` (50 rows, without it).
//! Floats always carry two decimals with a non-zero cents part, so the CSV type inference gives
//! Float64 in both files. The committed CSVs are checked against [`generate`] by
//! `tests/churn_smartcore_e2e.rs`.

use std::path::Path;

const SEED: u64 = 20_260_101;
const TRAIN_ROWS: usize = 400;
const HOLDOUT_ROWS: usize = 50;
const HEADER: &str = "customer_id,tenure_months,monthly_charges,support_calls,contract";

/// splitmix64: tiny, deterministic, good enough for synthetic data.
struct Rng(u64);

impl Rng {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Uniform in [0, 1).
    fn unit(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64
    }

    /// Standard normal (Box-Muller).
    fn gauss(&mut self) -> f64 {
        let u = 1.0 - self.unit();
        let v = self.unit();
        (-2.0 * u.ln()).sqrt() * (std::f64::consts::TAU * v).cos()
    }
}

struct Row {
    line: String,
    churned: bool,
}

fn row(rng: &mut Rng, i: usize) -> Row {
    let month = rng.unit() < 0.6;
    let tenure = 1 + (rng.next_u64() % 72) as i64;
    let mut cents = 2000 + (rng.unit() * 9000.0) as i64; // 20.00 .. 109.99
    if cents % 100 == 0 {
        cents += 7; // keep a non-zero fractional part
    }
    let calls = ((-(1.0 - rng.unit()).ln() / 0.6) as i64).min(8);
    let charges = cents as f64 / 100.0;
    let z = -0.4 - 0.045 * (tenure as f64 - 30.0)
        + 0.03 * (charges - 65.0)
        + 0.45 * (calls as f64 - 1.5)
        + if month { 0.9 } else { -0.9 }
        + rng.gauss() * 0.8;
    let churned = rng.unit() < 1.0 / (1.0 + (-z).exp());
    let contract = if month { "month" } else { "year" };
    Row {
        line: format!(
            "C{i:04},{tenure},{}.{:02},{calls},{contract}",
            cents / 100,
            cents % 100
        ),
        churned,
    }
}

/// Returns the contents of `(customers.csv, holdout.csv)`.
pub fn generate() -> (String, String) {
    let mut rng = Rng(SEED);
    let mut train = format!("{HEADER},churned\n");
    for i in 1..=TRAIN_ROWS {
        let r = row(&mut rng, i);
        train.push_str(&format!("{},{}\n", r.line, u8::from(r.churned)));
    }
    let mut hold = format!("{HEADER}\n");
    for i in TRAIN_ROWS + 1..=TRAIN_ROWS + HOLDOUT_ROWS {
        hold.push_str(&row(&mut rng, i).line);
        hold.push('\n');
    }
    (train, hold)
}

fn main() -> std::io::Result<()> {
    let Some(dir) = std::env::args_os().nth(1) else {
        eprintln!("usage: churn_data <dir>");
        std::process::exit(2);
    };
    let dir = Path::new(&dir);
    let (train, hold) = generate();
    let rate =
        train.lines().skip(1).filter(|l| l.ends_with(",1")).count() as f64 / TRAIN_ROWS as f64;
    std::fs::write(dir.join("customers.csv"), train)?;
    std::fs::write(dir.join("holdout.csv"), hold)?;
    println!("churn rate: {rate:.3}");
    Ok(())
}
