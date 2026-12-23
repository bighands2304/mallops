//! Pure drift statistics: PSI, two-sample Kolmogorov-Smirnov and Pearson chi², with p-values.

use std::f64::consts::PI;

/// Floor of a bin proportion in [`psi`], so an empty bin does not make the index infinite.
pub(crate) const PSI_EPSILON: f64 = 1e-4;

/// Population Stability Index `Σ (q - p) ln(q / p)` over the bins, `p` from `reference` counts and
/// `q` from `current` counts, each proportion floored at [`PSI_EPSILON`].
pub(crate) fn psi(reference: &[u64], current: &[u64]) -> f64 {
    let total = |c: &[u64]| c.iter().sum::<u64>().max(1) as f64;
    let (n, m) = (total(reference), total(current));
    reference
        .iter()
        .zip(current)
        .map(|(&r, &c)| {
            let p = (r as f64 / n).max(PSI_EPSILON);
            let q = (c as f64 / m).max(PSI_EPSILON);
            (q - p) * (q / p).ln()
        })
        .sum()
}

/// Two-sample KS statistic `D = sup |F_a - F_b|` of two sorted, NaN-free samples.
///
/// `0` when both are empty, `1` when only one is.
pub(crate) fn ks_statistic(a: &[f64], b: &[f64]) -> f64 {
    if a.is_empty() || b.is_empty() {
        return if a.len() == b.len() { 0.0 } else { 1.0 };
    }
    let (n, m) = (a.len() as f64, b.len() as f64);
    let (mut i, mut j, mut d) = (0, 0, 0.0_f64);
    while i < a.len() && j < b.len() {
        let x = a[i].min(b[j]);
        while i < a.len() && a[i] <= x {
            i += 1;
        }
        while j < b.len() && b[j] <= x {
            j += 1;
        }
        d = d.max((i as f64 / n - j as f64 / m).abs());
    }
    d
}

/// Asymptotic p-value of [`ks_statistic`] for samples of `n` and `m` values: the Kolmogorov
/// distribution at `sqrt(n m / (n + m)) D` (as R's `ks.test(exact = FALSE)`).
///
/// `1` when both samples are empty, `0` when only one is.
pub(crate) fn ks_p_value(d: f64, n: usize, m: usize) -> f64 {
    if n == 0 || m == 0 {
        return if n == m { 1.0 } else { 0.0 };
    }
    let en = n as f64 * m as f64 / (n + m) as f64;
    kolmogorov_sf(en.sqrt() * d)
}

/// Survival function of the Kolmogorov distribution.
fn kolmogorov_sf(x: f64) -> f64 {
    // Below this `p` is 1, and `1 / x` could overflow.
    if x <= 1e-10 {
        return 1.0;
    }
    // Each of the two equivalent series converges fast on one side of ~1.18.
    let p = if x < 1.18 {
        let t = (-PI * PI / (8.0 * x * x)).exp();
        1.0 - (2.0 * PI).sqrt() / x * (t + t.powi(9) + t.powi(25) + t.powi(49))
    } else {
        let t = (-2.0 * x * x).exp();
        2.0 * (t - t.powi(4) + t.powi(9) - t.powi(16))
    };
    p.clamp(0.0, 1.0)
}

/// Pearson chi² of the `2 × k` table (`reference`, `current`) without continuity correction, and
/// its p-value with `k - 1` degrees of freedom; categories empty in both rows are ignored.
///
/// `(0, 1)` with fewer than two categories or an empty row.
pub(crate) fn chi2(reference: &[u64], current: &[u64]) -> (f64, f64) {
    let n: u64 = reference.iter().sum();
    let m: u64 = current.iter().sum();
    let cols = reference.iter().zip(current).filter(|&(&r, &c)| r + c > 0);
    let k = cols.clone().count();
    if k < 2 || n == 0 || m == 0 {
        return (0.0, 1.0);
    }
    let (n, m) = (n as f64, m as f64);
    let stat: f64 = cols
        .map(|(&r, &c)| {
            let share = (r + c) as f64 / (n + m);
            let (er, ec) = (n * share, m * share);
            (r as f64 - er).powi(2) / er + (c as f64 - ec).powi(2) / ec
        })
        .sum();
    (stat, chi2_sf(stat, k - 1))
}

/// Survival function of the chi² distribution: the regularized upper incomplete gamma
/// `Q(df / 2, x / 2)`.
fn chi2_sf(x: f64, df: usize) -> f64 {
    let (a, x) = (df as f64 / 2.0, x / 2.0);
    if x <= 0.0 {
        return 1.0;
    }
    // `x^a e^-x / Γ(a)`, computed in log space.
    let front = (a * x.ln() - x - ln_gamma(a)).exp();
    let p = if x < a + 1.0 {
        // Series of the lower function P, Q = 1 - P.
        let (mut term, mut sum, mut k) = (1.0 / a, 1.0 / a, a);
        for _ in 0..100_000 {
            k += 1.0;
            term *= x / k;
            sum += term;
            if term < sum * 1e-16 {
                break;
            }
        }
        1.0 - sum * front
    } else {
        // Continued fraction of Q (modified Lentz).
        const TINY: f64 = 1e-300;
        let guard = |v: f64| if v.abs() < TINY { TINY } else { v };
        let mut b = x + 1.0 - a;
        let (mut c, mut d) = (1.0 / TINY, 1.0 / guard(b));
        let mut h = d;
        for i in 1..100_000 {
            let i = f64::from(i);
            let an = -i * (i - a);
            b += 2.0;
            d = 1.0 / guard(an * d + b);
            c = guard(b + an / c);
            h *= d * c;
            if (d * c - 1.0).abs() < 1e-16 {
                break;
            }
        }
        h * front
    };
    p.clamp(0.0, 1.0)
}

/// `ln Γ(x)` for `x > 0` (Lanczos, g = 7).
fn ln_gamma(x: f64) -> f64 {
    const C: [f64; 8] = [
        676.520_368_121_885_1,
        -1_259.139_216_722_402_8,
        771.323_428_777_653_1,
        -176.615_029_162_140_6,
        12.507_343_278_686_905,
        -0.138_571_095_265_720_12,
        9.984_369_578_019_572e-6,
        1.505_632_735_149_311_6e-7,
    ];
    if x < 1.0 {
        return ln_gamma(x + 1.0) - x.ln();
    }
    let z = x - 1.0;
    let sum = C
        .iter()
        .zip(1..)
        .fold(0.999_999_999_999_809_9, |s, (c, i)| {
            s + c / (z + f64::from(i))
        });
    let t = z + 7.5;
    0.5 * (2.0 * PI).ln() + (z + 0.5) * t.ln() - t + sum.ln()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn close(got: f64, want: f64) {
        assert!(
            (got - want).abs() <= 1e-10 * want.abs().max(1e-3),
            "got {got}, want {want}"
        );
    }

    // Reference values of this module: SciPy 1.18.1 / NumPy.

    #[test]
    fn psi_known_values() {
        // numpy: sum((q - p) * log(q / p)), p = [.25] * 4, q = [.1, .2, .3, .4]
        close(
            psi(&[25, 25, 25, 25], &[10, 20, 30, 40]),
            0.228_217_409_573_391_82,
        );
        assert_eq!(psi(&[5, 5], &[50, 50]), 0.0);
        // same formula with the empty bins set to 1e-4: p = [.5, .5, 1e-4], q = [.5, 1e-4, .5]
        close(psi(&[1, 1, 0], &[1, 0, 1]), 8.515_489_752_777_954);
    }

    #[test]
    fn ks_statistic_and_p_value_known_values() {
        // D: scipy.stats.ks_2samp(a, b).statistic
        // p: scipy.special.kolmogorov(sqrt(n * m / (n + m)) * D)
        let a: Vec<f64> = (1..=10).map(f64::from).collect();
        let b = [3.5, 4.5, 5.5, 6.5, 7.5, 11.0, 12.0, 13.0];
        let d = ks_statistic(&a, &b);
        close(d, 0.375);
        close(ks_p_value(d, a.len(), b.len()), 0.559_559_710_195_263_6);
        // current below reference: the difference is negative everywhere
        assert_eq!(ks_statistic(&b, &a), d);
        // ties on both sides at the same value
        let t = [1.0, 1.0, 2.0];
        assert_eq!(ks_statistic(&t, &t), 0.0);
        // ties
        let d = ks_statistic(&[1.0, 1.0, 2.0, 2.0, 3.0], &[1.0, 2.0, 2.0, 3.0, 3.0, 3.0]);
        close(d, 0.3);
        close(ks_p_value(d, 5, 6), 0.966_790_760_493_268_2);
        assert_eq!(ks_statistic(&a, &a), 0.0);
        assert_eq!(ks_p_value(0.0, 10, 10), 1.0);
        assert_eq!((ks_statistic(&[], &[]), ks_p_value(0.0, 0, 0)), (0.0, 1.0));
        assert_eq!((ks_statistic(&a, &[]), ks_p_value(1.0, 10, 0)), (1.0, 0.0));
    }

    #[test]
    fn kolmogorov_known_values() {
        // scipy.special.kolmogorov(x), on both sides of the series switch
        for (x, want) in [
            (0.2, 0.999_999_999_999_495),
            (0.5, 0.963_945_243_664_875_1),
            (0.9, 0.392_730_707_940_654_3),
            (1.17, 0.129_390_042_185_618_84),
            (1.19, 0.117_742_292_879_771_66),
            (2.0, 0.000_670_925_255_779_695_3),
        ] {
            close(kolmogorov_sf(x), want);
        }
    }

    #[test]
    fn chi2_sf_known_values() {
        // scipy.stats.chi2.sf(x, df), on both sides of x / 2 = df / 2 + 1
        for (x, df, want) in [
            (0.5, 1, 0.479_500_122_186_953_37),
            (3.84, 1, 0.050_043_521_248_705_085),
            (10.0, 4, 0.040_427_681_994_512_79),
            (2.0, 7, 0.959_840_368_730_101_6),
            (30.0, 10, 0.000_856_641_210_775_300_2),
            (200.0, 150, 0.003_973_185_970_821_635_5),
            (150.0, 200, 0.996_647_558_501_813),
        ] {
            close(chi2_sf(x, df), want);
        }
    }

    #[test]
    fn chi2_two_sample_known_values() {
        // scipy.stats.chi2_contingency([[50, 30, 20], [30, 30, 40]], correction=False)
        let (stat, p) = chi2(&[50, 30, 20, 0], &[30, 30, 40, 0]);
        close(stat, 11.666_666_666_666_668);
        close(p, 0.002_928_299_694_818_185_3);
        assert_eq!(chi2(&[5, 0], &[9, 0]), (0.0, 1.0));
        assert_eq!(chi2(&[5, 5], &[0, 0]), (0.0, 1.0));
    }
}
