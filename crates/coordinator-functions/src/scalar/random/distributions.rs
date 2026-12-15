/*! Pure-Rust statistical distribution samplers backed by [`FnContext`]. */

use std::f64::consts::TAU;

use coordinator_expr::FnContext;
use coordinator_types::{Error, ErrorCode, Result};

/** Upper bound on integer counts (`n`, `lambda`) representable exactly in `f64`. */
const MAX_EXACT_COUNT: f64 = 1e15;
const MAX_EXACT_COUNT_U64: u64 = 1_000_000_000_000_000;
const SCALE_53: f64 = 1.0 / ((1u64 << 53) as f64);

/** Uniform `Float64` in `[0.0, 1.0)` with 53 bits of significand precision. */
pub(super) fn next_unit_f64(ctx: &mut dyn FnContext) -> f64 {
    let bits = (ctx.random_i64() as u64) >> 11;
    bits as f64 * SCALE_53
}

/** Uniform `Float64` strictly in `(0.0, 1.0)`, safe for `ln()` without zero draws. */
pub(super) fn next_open01_f64(ctx: &mut dyn FnContext) -> f64 {
    let bits = (ctx.random_i64() as u64) >> 11;
    (bits as f64 + 0.5) * SCALE_53
}

fn out_of_bound(msg: &'static str) -> Error {
    Error::new(ErrorCode::ArgumentOutOfBound, msg)
}

/** Validated parameters for `random_uniform(min, max)`. */
#[derive(Clone, Copy)]
pub(super) struct UniformParams {
    min: f64,
    max: f64,
    span: f64,
}

impl UniformParams {
    pub(super) fn new(min: f64, max: f64) -> Result<Self> {
        if !min.is_finite() || !max.is_finite() {
            return Err(out_of_bound("random_uniform bounds must be finite numbers"));
        }
        if min > max {
            return Err(out_of_bound("random_uniform requires min <= max"));
        }
        Ok(Self {
            min,
            max,
            span: max - min,
        })
    }

    pub(super) fn sample(self, ctx: &mut dyn FnContext) -> f64 {
        if self.min == self.max {
            return self.min;
        }
        for _ in 0..8 {
            let u = next_unit_f64(ctx);
            let value = if self.span.is_finite() {
                self.min + u * self.span
            } else {
                self.min * (1.0 - u) + self.max * u
            };
            if value < self.max {
                return value;
            }
        }
        self.min
    }
}

/** Validated parameters for `random_normal(mean, stddev)`. */
#[derive(Clone, Copy)]
pub(super) struct NormalParams {
    mean: f64,
    stddev: f64,
}

impl NormalParams {
    pub(super) const STANDARD: Self = Self {
        mean: 0.0,
        stddev: 1.0,
    };

    pub(super) fn new(mean: f64, stddev: f64) -> Result<Self> {
        if !mean.is_finite() || !stddev.is_finite() {
            return Err(out_of_bound(
                "random_normal parameters must be finite numbers",
            ));
        }
        if stddev < 0.0 {
            return Err(out_of_bound("random_normal requires stddev >= 0"));
        }
        Ok(Self { mean, stddev })
    }

    pub(super) fn sample(self, ctx: &mut dyn FnContext) -> f64 {
        if self.stddev == 0.0 {
            return self.mean;
        }
        let u1 = next_open01_f64(ctx);
        let u2 = next_open01_f64(ctx);
        let z = (-2.0 * u1.ln()).sqrt() * (TAU * u2).cos();
        self.mean + self.stddev * z
    }
}

/** Validated parameters for `random_exponential(lambda)`. */
#[derive(Clone, Copy)]
pub(super) struct ExponentialParams {
    inv_lambda: f64,
}

impl ExponentialParams {
    pub(super) fn new(lambda: f64) -> Result<Self> {
        if !lambda.is_finite() || lambda <= 0.0 {
            return Err(out_of_bound(
                "random_exponential requires finite lambda > 0",
            ));
        }
        Ok(Self {
            inv_lambda: 1.0 / lambda,
        })
    }

    pub(super) fn sample(self, ctx: &mut dyn FnContext) -> f64 {
        -next_open01_f64(ctx).ln() * self.inv_lambda
    }
}

/** Validated parameters for `random_bernoulli(p)`. */
#[derive(Clone, Copy)]
pub(super) struct BernoulliParams {
    p: f64,
}

impl BernoulliParams {
    pub(super) fn new(p: f64) -> Result<Self> {
        if !p.is_finite() || !(0.0..=1.0).contains(&p) {
            return Err(out_of_bound(
                "random_bernoulli requires probability p in [0, 1]",
            ));
        }
        Ok(Self { p })
    }

    pub(super) fn sample(self, ctx: &mut dyn FnContext) -> u8 {
        u8::from(next_unit_f64(ctx) < self.p)
    }
}

/** Lanczos approximation of `ln(Gamma(x))` for `x > 0`, accurate to ~1e-15. */
pub(super) fn ln_gamma(x: f64) -> f64 {
    const G: f64 = 7.0;
    const COEFFS: [f64; 9] = [
        0.999_999_999_999_809_9,
        676.520_368_121_885_1,
        -1_259.139_216_722_402_8,
        771.323_428_777_653_1,
        -176.615_029_162_140_6,
        12.507_343_278_686_905,
        -0.138_571_095_265_720_12,
        9.984_369_578_019_572e-6,
        1.505_632_735_149_311_6e-7,
    ];
    let z = x - 1.0;
    let mut sum = COEFFS[0];
    for (i, &c) in COEFFS.iter().enumerate().skip(1) {
        sum += c / (z + i as f64);
    }
    let t = z + G + 0.5;
    0.5 * TAU.ln() + (z + 0.5) * t.ln() - t + sum.ln()
}

/** Validated parameters for `random_poisson(lambda)`. */
#[derive(Clone, Copy)]
pub(super) enum PoissonParams {
    Zero,
    Knuth {
        exp_neg_lambda: f64,
    },
    /** Hörmann's PTRS transformed rejection algorithm for `lambda >= 30`. */
    Ptrs {
        lambda: f64,
        ln_lambda: f64,
        a: f64,
        b: f64,
        inv_alpha: f64,
        v_r: f64,
    },
}

impl PoissonParams {
    pub(super) fn new(lambda: f64) -> Result<Self> {
        if !lambda.is_finite() || lambda < 0.0 || lambda > MAX_EXACT_COUNT {
            return Err(out_of_bound(
                "random_poisson requires finite lambda in [0, 1e15]",
            ));
        }
        if lambda == 0.0 {
            return Ok(Self::Zero);
        }
        if lambda < 30.0 {
            return Ok(Self::Knuth {
                exp_neg_lambda: (-lambda).exp(),
            });
        }
        let smu = lambda.sqrt();
        let b = 0.931 + 2.53 * smu;
        let a = -0.059 + 0.02483 * b;
        let inv_alpha = 1.1239 + 1.1328 / (b - 3.4);
        let v_r = 0.9277 - 3.6224 / (b - 2.0);
        Ok(Self::Ptrs {
            lambda,
            ln_lambda: lambda.ln(),
            a,
            b,
            inv_alpha,
            v_r,
        })
    }

    pub(super) fn sample(self, ctx: &mut dyn FnContext) -> u64 {
        match self {
            Self::Zero => 0,
            Self::Knuth { exp_neg_lambda } => {
                let mut k = 0u64;
                let mut prod = 1.0;
                loop {
                    prod *= next_open01_f64(ctx);
                    if prod <= exp_neg_lambda {
                        return k;
                    }
                    k += 1;
                }
            }
            Self::Ptrs {
                lambda,
                ln_lambda,
                a,
                b,
                inv_alpha,
                v_r,
            } => loop {
                let u = next_open01_f64(ctx) - 0.5;
                let v = next_open01_f64(ctx);
                let u_shifted = 0.5 - u.abs();
                let k_f = ((2.0 * a / u_shifted + b) * u + lambda + 0.43).floor();
                if k_f < 0.0 {
                    continue;
                }
                let k = k_f as u64;
                if u_shifted >= 0.07 && v <= v_r {
                    return k;
                }
                let lhs = (v * inv_alpha / (a / (u_shifted * u_shifted) + b)).ln();
                let rhs = -lambda + k_f * ln_lambda - ln_gamma(k_f + 1.0);
                if lhs <= rhs {
                    return k;
                }
            },
        }
    }
}

/** Validated parameters for `random_binomial(n, p)`. */
#[derive(Clone, Copy)]
pub(super) enum BinomialParams {
    Constant(u64),
    /** Exact inverse-CDF sequential search for `n * min(p, 1 - p) < 10`. */
    InverseCdf {
        n: u64,
        flipped: bool,
        p0: f64,
        r: f64,
        g: f64,
    },
    /** Kachitvichyanukul & Schmeiser (1988) BTPE algorithm for `n * min(p, 1 - p) >= 10`. */
    Btpe {
        n: u64,
        nf: f64,
        flipped: bool,
        mf: f64,
        ln_mode: f64,
        ln_r: f64,
        p1: f64,
        p2: f64,
        p3: f64,
        p4: f64,
        x_m: f64,
        x_l: f64,
        x_r: f64,
        c: f64,
        lambda_l: f64,
        lambda_r: f64,
    },
}

impl BinomialParams {
    pub(super) fn new(n: u64, p: f64) -> Result<Self> {
        if n > MAX_EXACT_COUNT_U64 {
            return Err(out_of_bound("random_binomial requires n in [0, 1e15]"));
        }
        if !p.is_finite() || !(0.0..=1.0).contains(&p) {
            return Err(out_of_bound(
                "random_binomial requires probability p in [0, 1]",
            ));
        }
        if n == 0 || p == 0.0 {
            return Ok(Self::Constant(0));
        }
        if p == 1.0 {
            return Ok(Self::Constant(n));
        }
        let flipped = p > 0.5;
        let p = if flipped { 1.0 - p } else { p };
        let q = 1.0 - p;
        let nf = n as f64;
        let r = p / q;
        let g = r * (nf + 1.0);
        if nf * p < 10.0 {
            return Ok(Self::InverseCdf {
                n,
                flipped,
                p0: q.powf(nf),
                r,
                g,
            });
        }
        let f_m = nf * p + p;
        let mf = f_m.floor();
        let p1 = (2.195 * (nf * p * q).sqrt() - 4.6 * q).floor() + 0.5;
        let x_m = mf + 0.5;
        let x_l = x_m - p1;
        let x_r = x_m + p1;
        let c = 0.134 + 20.5 / (15.3 + mf);
        let a_l = (f_m - x_l) / (f_m - x_l * p);
        let lambda_l = a_l * (1.0 + 0.5 * a_l);
        let a_r = (x_r - f_m) / (x_r * q);
        let lambda_r = a_r * (1.0 + 0.5 * a_r);
        let p2 = p1 * (1.0 + 2.0 * c);
        let p3 = p2 + c / lambda_l;
        let p4 = p3 + c / lambda_r;
        let ln_mode = ln_gamma(mf + 1.0) + ln_gamma(nf - mf + 1.0);
        Ok(Self::Btpe {
            n,
            nf,
            flipped,
            mf,
            ln_mode,
            ln_r: r.ln(),
            p1,
            p2,
            p3,
            p4,
            x_m,
            x_l,
            x_r,
            c,
            lambda_l,
            lambda_r,
        })
    }

    pub(super) fn sample(self, ctx: &mut dyn FnContext) -> u64 {
        match self {
            Self::Constant(k) => k,
            Self::InverseCdf {
                n,
                flipped,
                p0,
                r,
                g,
            } => {
                let mut u = next_unit_f64(ctx);
                let mut pk = p0;
                let mut k = 0u64;
                while u > pk && k < n {
                    u -= pk;
                    k += 1;
                    pk *= g / (k as f64) - r;
                    if pk <= 0.0 {
                        break;
                    }
                }
                if flipped { n - k } else { k }
            }
            Self::Btpe {
                n,
                nf,
                flipped,
                mf,
                ln_mode,
                ln_r,
                p1,
                p2,
                p3,
                p4,
                x_m,
                x_l,
                x_r,
                c,
                lambda_l,
                lambda_r,
            } => {
                let y = loop {
                    let u = next_unit_f64(ctx) * p4;
                    let mut v = next_open01_f64(ctx);
                    if u <= p1 {
                        break (x_m - p1 * v + u).floor() as u64;
                    }
                    let yf = if u <= p2 {
                        let x = x_l + (u - p1) / c;
                        v = v * c + 1.0 - (x_m - x).abs() / p1;
                        if v > 1.0 || v <= 0.0 {
                            continue;
                        }
                        x.floor()
                    } else if u <= p3 {
                        let yf = (x_l + v.ln() / lambda_l).floor();
                        if yf < 0.0 {
                            continue;
                        }
                        v *= (u - p2) * lambda_l;
                        yf
                    } else {
                        let yf = (x_r - v.ln() / lambda_r).floor();
                        if yf > nf {
                            continue;
                        }
                        v *= (u - p3) * lambda_r;
                        yf
                    };
                    if yf < 0.0 || yf > nf || v <= 0.0 {
                        continue;
                    }
                    let lhs = v.ln();
                    let rhs =
                        ln_mode - ln_gamma(yf + 1.0) - ln_gamma(nf - yf + 1.0) + (yf - mf) * ln_r;
                    if lhs <= rhs {
                        break yf as u64;
                    }
                };
                if flipped { n - y } else { y }
            }
        }
    }
}

/** Antiderivative `h(x) = (x^(1-s) - 1) / (1 - s)`, smoothly extended to `ln(x)` at `s = 1`. */
fn zipf_h(x: f64, s: f64) -> f64 {
    let t = 1.0 - s;
    let lx = x.ln();
    let p = t * lx;
    if p.abs() < 1e-6 {
        lx * (1.0 + p * (0.5 + p * (1.0 / 6.0 + p / 24.0)))
    } else {
        p.exp_m1() / t
    }
}

/** Exact inverse of [`zipf_h`] for `y >= zipf_h(1.5, s)`. */
fn zipf_h_inv(y: f64, s: f64, fallback_max: f64) -> f64 {
    let t = 1.0 - s;
    let q = t * y;
    if q <= -1.0 {
        return fallback_max;
    }
    if q.abs() < 1e-6 {
        (y * (1.0 + q * (-0.5 + q * (1.0 / 3.0 - q * 0.25)))).exp()
    } else {
        (q.ln_1p() / t).exp()
    }
}

/**
 * Validated parameters for `random_zipf(s, n)` using Hörmann & Derflinger's (1996)
 * O(1)-time, O(1)-memory rejection-inversion sampler over ranks `1..=n`.
 */
#[derive(Clone, Copy)]
pub(super) enum ZipfParams {
    Single,
    General {
        s: f64,
        n: u64,
        nf: f64,
        h_15: f64,
        total: f64,
    },
}

impl ZipfParams {
    pub(super) fn new(s: f64, n: u64) -> Result<Self> {
        if !s.is_finite() || s <= 0.0 {
            return Err(out_of_bound("random_zipf requires finite exponent s > 0"));
        }
        if n == 0 || n > MAX_EXACT_COUNT_U64 {
            return Err(out_of_bound("random_zipf requires n in [1, 1e15]"));
        }
        if n == 1 {
            return Ok(Self::Single);
        }
        let nf = n as f64;
        let h_15 = zipf_h(1.5, s);
        let h_n = zipf_h(nf + 0.5, s);
        let total = 1.0 + (h_n - h_15).max(0.0);
        Ok(Self::General {
            s,
            n,
            nf,
            h_15,
            total,
        })
    }

    pub(super) fn sample(self, ctx: &mut dyn FnContext) -> u64 {
        match self {
            Self::Single => 1,
            Self::General {
                s,
                n,
                nf,
                h_15,
                total,
            } => loop {
                let u = next_unit_f64(ctx) * total;
                if u < 1.0 {
                    return 1;
                }
                let y = h_15 + (u - 1.0);
                let x = zipf_h_inv(y, s, nf + 0.5);
                let k_f = (x + 0.5).floor().clamp(2.0, nf);
                if y - zipf_h(k_f - 0.5, s) <= k_f.powf(-s) {
                    return (k_f as u64).min(n);
                }
            },
        }
    }
}
