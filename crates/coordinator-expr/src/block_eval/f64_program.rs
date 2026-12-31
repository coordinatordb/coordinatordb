/*!
 * L1-chunked zero-allocation Float64 expression, predicate, and sum/count reduction engine.
 */

use super::numeric::{dense_float_with_nulls, exact_f64_literal};
use super::*;

/* ============================================================================
 * L1-chunked zero-allocation Float64 expression and predicate engine.
 * ============================================================================ */

const F64_CHUNK: usize = 256;
const MAX_F64_OPS: usize = 14;
const MAX_BOOL_OPS: usize = 12;

#[derive(Clone, Copy)]
enum F64Src<'a> {
    Reg(u8),
    Col(&'a [f64]),
    Const(f64),
}

#[derive(Clone, Copy)]
enum F64Op<'a> {
    Add(F64Src<'a>, F64Src<'a>),
    Sub(F64Src<'a>, F64Src<'a>),
    Mul(F64Src<'a>, F64Src<'a>),
    Div(F64Src<'a>, F64Src<'a>),
    Least2(F64Src<'a>, F64Src<'a>),
    Greatest2(F64Src<'a>, F64Src<'a>),
    Abs(F64Src<'a>),
    Floor(F64Src<'a>),
    Ceil(F64Src<'a>),
    Trunc(F64Src<'a>),
}

#[derive(Clone, Copy)]
enum BoolOp<'a> {
    Cmp(ComparisonOp, F64Src<'a>, F64Src<'a>),
    And(u8, u8),
    Or(u8, u8),
    Not(u8),
}

struct F64Program<'a> {
    fops: Vec<F64Op<'a>>,
    bops: Vec<BoolOp<'a>>,
}

impl<'a> F64Program<'a> {
    fn new() -> Self {
        Self {
            fops: Vec::with_capacity(8),
            bops: Vec::with_capacity(6),
        }
    }

    fn push_fop(&mut self, op: F64Op<'a>) -> Option<F64Src<'a>> {
        if self.fops.len() >= MAX_F64_OPS {
            return None;
        }
        let reg = self.fops.len() as u8;
        self.fops.push(op);
        Some(F64Src::Reg(reg))
    }

    fn push_bop(&mut self, op: BoolOp<'a>) -> Option<u8> {
        if self.bops.len() >= MAX_BOOL_OPS {
            return None;
        }
        let reg = self.bops.len() as u8;
        self.bops.push(op);
        Some(reg)
    }

    fn compile_f64(&mut self, expr: &EvalExpr, block: &'a Block) -> Option<F64Src<'a>> {
        match expr {
            EvalExpr::Column(reg) => {
                let col = block.column(*reg).ok()?;
                let (slice, None) = dense_float_with_nulls(col)? else {
                    return None;
                };
                Some(F64Src::Col(slice))
            }
            EvalExpr::Literal(lit) => Some(F64Src::Const(exact_f64_literal(lit)?)),
            EvalExpr::Arith {
                op,
                call,
                left,
                right,
            } if *call.result_type() == DataType::Float64
                && matches!(
                    op,
                    ArithmeticOp::Plus
                        | ArithmeticOp::Minus
                        | ArithmeticOp::Multiply
                        | ArithmeticOp::Divide
                ) =>
            {
                let types = call.arg_types();
                if types.len() != 2 {
                    return None;
                }
                let ok_arg = |ty: &DataType, e: &EvalExpr| {
                    *ty == DataType::Float64
                        || (ty.is_integer() && matches!(e, EvalExpr::Literal(_)))
                };
                if !ok_arg(&types[0], left) || !ok_arg(&types[1], right) {
                    return None;
                }
                let a = self.compile_f64(left, block)?;
                let b = self.compile_f64(right, block)?;
                let fop = match op {
                    ArithmeticOp::Plus => F64Op::Add(a, b),
                    ArithmeticOp::Minus => F64Op::Sub(a, b),
                    ArithmeticOp::Multiply => F64Op::Mul(a, b),
                    ArithmeticOp::Divide => F64Op::Div(a, b),
                    _ => return None,
                };
                self.push_fop(fop)
            }
            EvalExpr::Func { kernel, args, .. } => {
                let (name, types, _) = kernel.signature()?;
                if args.len() == 1 && types == [DataType::Float64] {
                    let a = self.compile_f64(&args[0], block)?;
                    let fop = if name.eq_ignore_ascii_case("abs") {
                        F64Op::Abs(a)
                    } else if name.eq_ignore_ascii_case("floor") {
                        F64Op::Floor(a)
                    } else if name.eq_ignore_ascii_case("ceil")
                        || name.eq_ignore_ascii_case("ceiling")
                    {
                        F64Op::Ceil(a)
                    } else if name.eq_ignore_ascii_case("trunc")
                        || name.eq_ignore_ascii_case("truncate")
                    {
                        F64Op::Trunc(a)
                    } else {
                        return None;
                    };
                    return self.push_fop(fop);
                }
                if args.len() == 2 && types == [DataType::Float64, DataType::Float64] {
                    let greatest = if name.eq_ignore_ascii_case("greatest") {
                        true
                    } else if name.eq_ignore_ascii_case("least") {
                        false
                    } else {
                        return None;
                    };
                    let a = self.compile_f64(&args[0], block)?;
                    let b = self.compile_f64(&args[1], block)?;
                    let fop = if greatest {
                        F64Op::Greatest2(a, b)
                    } else {
                        F64Op::Least2(a, b)
                    };
                    return self.push_fop(fop);
                }
                None
            }
            _ => None,
        }
    }

    fn compile_bool(&mut self, expr: &EvalExpr, block: &'a Block) -> Option<u8> {
        match expr {
            EvalExpr::Compare {
                op,
                null_safe: false,
                left,
                right,
                call,
            } => {
                let types = call.arg_types();
                if types.len() != 2 {
                    return None;
                }
                let ok_arg = |ty: &DataType, e: &EvalExpr| {
                    *ty == DataType::Float64
                        || (ty.is_integer() && matches!(e, EvalExpr::Literal(_)))
                };
                if !ok_arg(&types[0], left) || !ok_arg(&types[1], right) {
                    return None;
                }
                // At least one side must be Float64 so we never misclassify integer comparisons.
                if types[0] != DataType::Float64 && types[1] != DataType::Float64 {
                    return None;
                }
                let a = self.compile_f64(left, block)?;
                let b = self.compile_f64(right, block)?;
                self.push_bop(BoolOp::Cmp(*op, a, b))
            }
            EvalExpr::And(l, r) => {
                let a = self.compile_bool(l, block)?;
                let b = self.compile_bool(r, block)?;
                self.push_bop(BoolOp::And(a, b))
            }
            EvalExpr::Or(l, r) => {
                let a = self.compile_bool(l, block)?;
                let b = self.compile_bool(r, block)?;
                self.push_bop(BoolOp::Or(a, b))
            }
            EvalExpr::Logic {
                op: LogicalOp::Not,
                args,
                ..
            } if args.len() == 1 => {
                let a = self.compile_bool(&args[0], block)?;
                self.push_bop(BoolOp::Not(a))
            }
            _ => None,
        }
    }

    #[inline(always)]
    fn eval_fops_chunk(
        &self,
        base: usize,
        len: usize,
        fregs: &mut [[f64; F64_CHUNK]; MAX_F64_OPS],
    ) {
        macro_rules! bin_op {
            ($dst:expr, $a:expr, $b:expr, $len:expr, $base:expr, $fregs:expr, |$x:ident, $y:ident| $body:expr) => {
                match ($a, $b) {
                    (F64Src::Col(sa), F64Src::Col(sb)) => {
                        let xa = &sa[$base..$base + $len];
                        let xb = &sb[$base..$base + $len];
                        let out = &mut $fregs[$dst][..$len];
                        for i in 0..$len {
                            let $x = xa[i];
                            let $y = xb[i];
                            out[i] = $body;
                        }
                    }
                    (F64Src::Col(sa), F64Src::Const($y)) => {
                        let xa = &sa[$base..$base + $len];
                        let out = &mut $fregs[$dst][..$len];
                        for i in 0..$len {
                            let $x = xa[i];
                            out[i] = $body;
                        }
                    }
                    (F64Src::Const($x), F64Src::Col(sb)) => {
                        let xb = &sb[$base..$base + $len];
                        let out = &mut $fregs[$dst][..$len];
                        for i in 0..$len {
                            let $y = xb[i];
                            out[i] = $body;
                        }
                    }
                    (F64Src::Col(sa), F64Src::Reg(rb)) => {
                        let xa = &sa[$base..$base + $len];
                        let (lo, hi) = $fregs.split_at_mut($dst);
                        let xb = &lo[rb as usize][..$len];
                        let out = &mut hi[0][..$len];
                        for i in 0..$len {
                            let $x = xa[i];
                            let $y = xb[i];
                            out[i] = $body;
                        }
                    }
                    (F64Src::Reg(ra), F64Src::Col(sb)) => {
                        let xb = &sb[$base..$base + $len];
                        let (lo, hi) = $fregs.split_at_mut($dst);
                        let xa = &lo[ra as usize][..$len];
                        let out = &mut hi[0][..$len];
                        for i in 0..$len {
                            let $x = xa[i];
                            let $y = xb[i];
                            out[i] = $body;
                        }
                    }
                    (F64Src::Reg(ra), F64Src::Const($y)) => {
                        let (lo, hi) = $fregs.split_at_mut($dst);
                        let xa = &lo[ra as usize][..$len];
                        let out = &mut hi[0][..$len];
                        for i in 0..$len {
                            let $x = xa[i];
                            out[i] = $body;
                        }
                    }
                    (F64Src::Const($x), F64Src::Reg(rb)) => {
                        let (lo, hi) = $fregs.split_at_mut($dst);
                        let xb = &lo[rb as usize][..$len];
                        let out = &mut hi[0][..$len];
                        for i in 0..$len {
                            let $y = xb[i];
                            out[i] = $body;
                        }
                    }
                    (F64Src::Reg(ra), F64Src::Reg(rb)) => {
                        let (lo, hi) = $fregs.split_at_mut($dst);
                        let xa = &lo[ra as usize][..$len];
                        let xb = &lo[rb as usize][..$len];
                        let out = &mut hi[0][..$len];
                        for i in 0..$len {
                            let $x = xa[i];
                            let $y = xb[i];
                            out[i] = $body;
                        }
                    }
                    (F64Src::Const($x), F64Src::Const($y)) => {
                        let v = $body;
                        $fregs[$dst][..$len].fill(v);
                    }
                }
            };
        }
        macro_rules! un_op {
            ($dst:expr, $a:expr, $len:expr, $base:expr, $fregs:expr, |$x:ident| $body:expr) => {
                match $a {
                    F64Src::Col(sa) => {
                        let xa = &sa[$base..$base + $len];
                        let out = &mut $fregs[$dst][..$len];
                        for i in 0..$len {
                            let $x = xa[i];
                            out[i] = $body;
                        }
                    }
                    F64Src::Reg(ra) => {
                        let (lo, hi) = $fregs.split_at_mut($dst);
                        let xa = &lo[ra as usize][..$len];
                        let out = &mut hi[0][..$len];
                        for i in 0..$len {
                            let $x = xa[i];
                            out[i] = $body;
                        }
                    }
                    F64Src::Const($x) => {
                        $fregs[$dst][..$len].fill($body);
                    }
                }
            };
        }
        for (dst, &op) in self.fops.iter().enumerate() {
            match op {
                F64Op::Add(a, b) => bin_op!(dst, a, b, len, base, fregs, |x, y| x + y),
                F64Op::Sub(a, b) => bin_op!(dst, a, b, len, base, fregs, |x, y| x - y),
                F64Op::Mul(a, b) => bin_op!(dst, a, b, len, base, fregs, |x, y| x * y),
                F64Op::Div(a, b) => bin_op!(dst, a, b, len, base, fregs, |x, y| x / y),
                F64Op::Least2(a, b) => {
                    bin_op!(dst, a, b, len, base, fregs, |x, y| if x < y {
                        x
                    } else {
                        y
                    })
                }
                F64Op::Greatest2(a, b) => {
                    bin_op!(dst, a, b, len, base, fregs, |x, y| if x > y {
                        x
                    } else {
                        y
                    })
                }
                F64Op::Abs(a) => un_op!(dst, a, len, base, fregs, |x| x.abs()),
                F64Op::Floor(a) => un_op!(dst, a, len, base, fregs, |x| x.floor()),
                F64Op::Ceil(a) => un_op!(dst, a, len, base, fregs, |x| x.ceil()),
                F64Op::Trunc(a) => un_op!(dst, a, len, base, fregs, |x| x.trunc()),
            }
        }
    }

    #[inline(always)]
    fn eval_bops_chunk(
        &self,
        base: usize,
        len: usize,
        fregs: &[[f64; F64_CHUNK]; MAX_F64_OPS],
        bregs: &mut [[u8; F64_CHUNK]; MAX_BOOL_OPS],
    ) {
        macro_rules! cmp_src {
            ($out:expr, $a:expr, $b:expr, $len:expr, $base:expr, $fregs:expr, $op:tt) => {
                match ($a, $b) {
                    (F64Src::Col(sa), F64Src::Col(sb)) => {
                        let xa = &sa[$base..$base + $len];
                        let xb = &sb[$base..$base + $len];
                        for i in 0..$len {
                            $out[i] = u8::from(xa[i] $op xb[i]);
                        }
                    }
                    (F64Src::Col(sa), F64Src::Reg(rb)) => {
                        let xa = &sa[$base..$base + $len];
                        let xb = &$fregs[rb as usize][..$len];
                        for i in 0..$len {
                            $out[i] = u8::from(xa[i] $op xb[i]);
                        }
                    }
                    (F64Src::Reg(ra), F64Src::Col(sb)) => {
                        let xa = &$fregs[ra as usize][..$len];
                        let xb = &sb[$base..$base + $len];
                        for i in 0..$len {
                            $out[i] = u8::from(xa[i] $op xb[i]);
                        }
                    }
                    (F64Src::Reg(ra), F64Src::Reg(rb)) => {
                        let xa = &$fregs[ra as usize][..$len];
                        let xb = &$fregs[rb as usize][..$len];
                        for i in 0..$len {
                            $out[i] = u8::from(xa[i] $op xb[i]);
                        }
                    }
                    (F64Src::Col(sa), F64Src::Const(y)) => {
                        let xa = &sa[$base..$base + $len];
                        for i in 0..$len {
                            $out[i] = u8::from(xa[i] $op y);
                        }
                    }
                    (F64Src::Const(x), F64Src::Col(sb)) => {
                        let xb = &sb[$base..$base + $len];
                        for i in 0..$len {
                            $out[i] = u8::from(x $op xb[i]);
                        }
                    }
                    (F64Src::Reg(ra), F64Src::Const(y)) => {
                        let xa = &$fregs[ra as usize][..$len];
                        for i in 0..$len {
                            $out[i] = u8::from(xa[i] $op y);
                        }
                    }
                    (F64Src::Const(x), F64Src::Reg(rb)) => {
                        let xb = &$fregs[rb as usize][..$len];
                        for i in 0..$len {
                            $out[i] = u8::from(x $op xb[i]);
                        }
                    }
                    (F64Src::Const(x), F64Src::Const(y)) => {
                        $out[..$len].fill(u8::from(x $op y));
                    }
                }
            };
        }
        for (dst, &op) in self.bops.iter().enumerate() {
            match op {
                BoolOp::Cmp(cmp, a, b) => {
                    let out = &mut bregs[dst][..len];
                    match cmp {
                        ComparisonOp::Less => cmp_src!(out, a, b, len, base, fregs, <),
                        ComparisonOp::LessOrEquals => cmp_src!(out, a, b, len, base, fregs, <=),
                        ComparisonOp::Greater => cmp_src!(out, a, b, len, base, fregs, >),
                        ComparisonOp::GreaterOrEquals => cmp_src!(out, a, b, len, base, fregs, >=),
                        ComparisonOp::Equals => cmp_src!(out, a, b, len, base, fregs, ==),
                        ComparisonOp::NotEquals => cmp_src!(out, a, b, len, base, fregs, !=),
                    }
                }
                BoolOp::And(a, b) => {
                    let (lo, hi) = bregs.split_at_mut(dst);
                    let ba = &lo[a as usize][..len];
                    let bb = &lo[b as usize][..len];
                    let out = &mut hi[0][..len];
                    for i in 0..len {
                        out[i] = ba[i] & bb[i];
                    }
                }
                BoolOp::Or(a, b) => {
                    let (lo, hi) = bregs.split_at_mut(dst);
                    let ba = &lo[a as usize][..len];
                    let bb = &lo[b as usize][..len];
                    let out = &mut hi[0][..len];
                    for i in 0..len {
                        out[i] = ba[i] | bb[i];
                    }
                }
                BoolOp::Not(a) => {
                    let (lo, hi) = bregs.split_at_mut(dst);
                    let ba = &lo[a as usize][..len];
                    let out = &mut hi[0][..len];
                    for i in 0..len {
                        out[i] = 1 - ba[i];
                    }
                }
            }
        }
    }
}

#[inline(never)]
fn run_count_f64_pred(prog: &F64Program<'_>, out_reg: u8, rows: usize) -> usize {
    let mut fregs = [[0.0f64; F64_CHUNK]; MAX_F64_OPS];
    let mut bregs = [[0u8; F64_CHUNK]; MAX_BOOL_OPS];
    let mut total = 0usize;
    let mut base = 0usize;
    while base < rows {
        let len = (rows - base).min(F64_CHUNK);
        prog.eval_fops_chunk(base, len, &mut fregs);
        prog.eval_bops_chunk(base, len, &fregs, &mut bregs);
        let mask = &bregs[out_reg as usize][..len];
        let mut chunk_sum = 0u32;
        for &b in mask {
            chunk_sum += u32::from(b);
        }
        total += chunk_sum as usize;
        base += len;
    }
    total
}

#[inline(never)]
fn run_eval_f64_pred(prog: &F64Program<'_>, out_reg: u8, rows: usize) -> Vec<u8> {
    let mut fregs = [[0.0f64; F64_CHUNK]; MAX_F64_OPS];
    let mut bregs = [[0u8; F64_CHUNK]; MAX_BOOL_OPS];
    let mut out = vec![0u8; rows];
    let mut base = 0usize;
    while base < rows {
        let len = (rows - base).min(F64_CHUNK);
        prog.eval_fops_chunk(base, len, &mut fregs);
        prog.eval_bops_chunk(base, len, &fregs, &mut bregs);
        out[base..base + len].copy_from_slice(&bregs[out_reg as usize][..len]);
        base += len;
    }
    out
}

#[inline(never)]
fn run_eval_f64_div_nullif(
    prog: &F64Program<'_>,
    num: F64Src<'_>,
    den: F64Src<'_>,
    bound: f64,
    rows: usize,
) -> (Vec<f64>, Vec<u8>) {
    let mut fregs = [[0.0f64; F64_CHUNK]; MAX_F64_OPS];
    let mut values = vec![0.0f64; rows];
    let mut nulls = vec![0u8; rows];
    let mut base = 0usize;
    while base < rows {
        let len = (rows - base).min(F64_CHUNK);
        prog.eval_fops_chunk(base, len, &mut fregs);
        let n_slice: &[f64] = match num {
            F64Src::Col(s) => &s[base..base + len],
            F64Src::Reg(r) => &fregs[r as usize][..len],
            F64Src::Const(_) => &[],
        };
        let d_slice: &[f64] = match den {
            F64Src::Col(s) => &s[base..base + len],
            F64Src::Reg(r) => &fregs[r as usize][..len],
            F64Src::Const(_) => &[],
        };
        let dst_v = &mut values[base..base + len];
        let dst_n = &mut nulls[base..base + len];
        match (num, den) {
            (F64Src::Const(nc), F64Src::Const(dc)) => {
                dst_v.fill(nc / dc);
                dst_n.fill(u8::from(dc == bound));
            }
            (F64Src::Const(nc), _) => {
                for i in 0..len {
                    let d = d_slice[i];
                    dst_v[i] = nc / d;
                    dst_n[i] = u8::from(d == bound);
                }
            }
            (_, F64Src::Const(dc)) => {
                let is_null = u8::from(dc == bound);
                dst_n.fill(is_null);
                for i in 0..len {
                    dst_v[i] = n_slice[i] / dc;
                }
            }
            _ => {
                for i in 0..len {
                    let d = d_slice[i];
                    dst_v[i] = n_slice[i] / d;
                    dst_n[i] = u8::from(d == bound);
                }
            }
        }
        base += len;
    }
    (values, nulls)
}

#[inline(never)]
fn run_reduce_f64_sum_count(prog: &F64Program<'_>, src: F64Src<'_>, rows: usize) -> (f64, u64) {
    let mut fregs = [[0.0f64; F64_CHUNK]; MAX_F64_OPS];
    let mut s0 = 0.0f64;
    let mut s1 = 0.0f64;
    let mut s2 = 0.0f64;
    let mut s3 = 0.0f64;
    let mut base = 0usize;
    while base < rows {
        let len = (rows - base).min(F64_CHUNK);
        prog.eval_fops_chunk(base, len, &mut fregs);
        let slice: &[f64] = match src {
            F64Src::Col(s) => &s[base..base + len],
            F64Src::Reg(r) => &fregs[r as usize][..len],
            F64Src::Const(c) => {
                s0 += c * (len as f64);
                base += len;
                continue;
            }
        };
        let (chunks, rem) = slice.as_chunks::<4>();
        for c in chunks {
            s0 += c[0];
            s1 += c[1];
            s2 += c[2];
            s3 += c[3];
        }
        for &v in rem {
            s0 += v;
        }
        base += len;
    }
    ((s0 + s1) + (s2 + s3), rows as u64)
}

#[inline(never)]
fn run_reduce_f64_div_nullif_sum_count(
    prog: &F64Program<'_>,
    num: F64Src<'_>,
    den: F64Src<'_>,
    bound: f64,
    rows: usize,
) -> (f64, u64) {
    let mut fregs = [[0.0f64; F64_CHUNK]; MAX_F64_OPS];
    let mut sum = 0.0f64;
    let mut count = 0u64;
    let mut base = 0usize;
    while base < rows {
        let len = (rows - base).min(F64_CHUNK);
        prog.eval_fops_chunk(base, len, &mut fregs);
        let n_slice: &[f64] = match num {
            F64Src::Col(s) => &s[base..base + len],
            F64Src::Reg(r) => &fregs[r as usize][..len],
            F64Src::Const(_) => &[],
        };
        let d_slice: &[f64] = match den {
            F64Src::Col(s) => &s[base..base + len],
            F64Src::Reg(r) => &fregs[r as usize][..len],
            F64Src::Const(_) => &[],
        };
        match (num, den) {
            (F64Src::Const(nc), F64Src::Const(dc)) => {
                if dc != bound {
                    sum += (nc / dc) * (len as f64);
                    count += len as u64;
                }
            }
            (F64Src::Const(nc), _) => {
                for &d in d_slice {
                    if d != bound {
                        sum += nc / d;
                        count += 1;
                    }
                }
            }
            (_, F64Src::Const(dc)) => {
                if dc != bound {
                    for &n in n_slice {
                        sum += n / dc;
                    }
                    count += len as u64;
                }
            }
            _ => {
                for i in 0..len {
                    let d = d_slice[i];
                    if d != bound {
                        sum += n_slice[i] / d;
                        count += 1;
                    }
                }
            }
        }
        base += len;
    }
    (sum, count)
}

/**
 * Count rows matching a pure non-null `Float64` boolean expression tree in L1-resident
 * 256-row stack chunks with zero heap allocations.
 */
pub(super) fn count_dense_f64_predicate(expr: &EvalExpr, block: &Block) -> Option<usize> {
    let rows = block.rows();
    if rows == 0 {
        return None;
    }
    let mut prog = F64Program::new();
    let out_reg = prog.compile_bool(expr, block)?;
    Some(run_count_f64_pred(&prog, out_reg, rows))
}

/**
 * Evaluate a compound pure non-null `Float64` predicate tree into a `UInt8`/`Bool` mask
 * column in 256-row L1 chunks without allocating intermediate float or mask vectors.
 */
pub(super) fn eval_dense_f64_predicate(
    expr: &EvalExpr,
    ty: &DataType,
    block: &Block,
    allow_single_cmp: bool,
) -> Result<Option<Column>> {
    let rows = block.rows();
    if rows == 0 {
        return Ok(None);
    }
    let mut prog = F64Program::new();
    let Some(out_reg) = prog.compile_bool(expr, block) else {
        return Ok(None);
    };
    // Skip trivial single column-vs-column/const comparisons unless a computed float op
    // or boolean connective is fused, so existing specialized single-compare paths stay primary.
    if !allow_single_cmp && prog.fops.is_empty() && prog.bops.len() <= 1 {
        return Ok(None);
    }
    let mask = run_eval_f64_pred(&prog, out_reg, rows);
    Ok(Some(Column::new(Arc::new(ColumnBuffer::from_u8(
        ty, mask,
    )?))))
}

pub(super) fn eval_dense_f64_div_nullif(
    num_expr: &EvalExpr,
    den_expr: &EvalExpr,
    bound: f64,
    block: &Block,
) -> Result<Option<Column>> {
    let rows = block.rows();
    if rows == 0 {
        return Ok(None);
    }
    let mut prog = F64Program::new();
    let Some(num) = prog.compile_f64(num_expr, block) else {
        return Ok(None);
    };
    let Some(den) = prog.compile_f64(den_expr, block) else {
        return Ok(None);
    };
    let (values, nulls) = run_eval_f64_div_nullif(&prog, num, den, bound, rows);
    Ok(Some(Column::new(Arc::new(
        ColumnBuffer::from_f64(values).with_numeric_nulls(nulls)?,
    ))))
}

/**
 * Reduce a compound pure non-null `Float64` expression — or `num / nullIf(den, const)` —
 * directly to `(sum, non_null_count)` in 256-row L1 chunks with zero heap allocations.
 *
 * Returns `None` for bare columns/literals (which already have zero-allocation slice kernels)
 * or unsupported expression shapes.
 */
pub fn reduce_dense_f64_sum_count(expr: &EvalExpr, block: &Block) -> Option<(f64, u64)> {
    let rows = block.rows();
    if rows == 0 {
        return None;
    }
    if let EvalExpr::Arith {
        op: ArithmeticOp::Divide,
        call,
        left,
        right,
    } = expr
        && call.result_type().is_nullable()
        && call.result_type().remove_nullable() == &DataType::Float64
        && let EvalExpr::NullIf {
            left: subject,
            right: bound,
            call: equality,
        } = right.as_ref()
        && equality.arg_types()[0] == DataType::Float64
        && (equality.arg_types()[1] == DataType::Float64 || equality.arg_types()[1].is_integer())
        && let EvalExpr::Literal(lit) = bound.as_ref()
        && let Some(bound_val) = exact_f64_literal(lit)
    {
        let mut prog = F64Program::new();
        let num = prog.compile_f64(left, block)?;
        let den = prog.compile_f64(subject, block)?;
        return Some(run_reduce_f64_div_nullif_sum_count(
            &prog, num, den, bound_val, rows,
        ));
    }
    if matches!(expr, EvalExpr::Column(_) | EvalExpr::Literal(_)) {
        return None;
    }
    let mut prog = F64Program::new();
    let src = prog.compile_f64(expr, block)?;
    if prog.fops.is_empty() {
        return None;
    }
    Some(run_reduce_f64_sum_count(&prog, src, rows))
}

/** Conservative check that `expr` is total (cannot error) and produces a non-null boolean. */
pub(super) fn is_pure_non_null_bool(expr: &EvalExpr, block: &Block) -> bool {
    match expr {
        EvalExpr::And(l, r) | EvalExpr::Or(l, r) => {
            is_pure_non_null_bool(l, block) && is_pure_non_null_bool(r, block)
        }
        EvalExpr::Compare {
            null_safe: false,
            left,
            right,
            call,
            ..
        } => {
            call.arg_types().iter().all(|ty| !ty.holds_null())
                && is_pure_non_null_scalar(left, block)
                && is_pure_non_null_scalar(right, block)
        }
        _ => false,
    }
}

fn is_pure_non_null_scalar(expr: &EvalExpr, block: &Block) -> bool {
    match expr {
        EvalExpr::Column(reg) => block
            .column(*reg)
            .is_ok_and(|col| !col.data_type().holds_null()),
        EvalExpr::Literal(v) => !v.is_null(),
        EvalExpr::Arith {
            op,
            call,
            left,
            right,
        } => {
            matches!(
                op,
                ArithmeticOp::Plus | ArithmeticOp::Minus | ArithmeticOp::Multiply
            ) && *call.result_type() == DataType::Float64
                && !call.result_type().holds_null()
                && is_pure_non_null_scalar(left, block)
                && is_pure_non_null_scalar(right, block)
        }
        EvalExpr::Func { kernel, args, .. } => {
            let Some((name, types, _)) = kernel.signature() else {
                return false;
            };
            types.iter().all(|ty| *ty == DataType::Float64)
                && (name.eq_ignore_ascii_case("least")
                    || name.eq_ignore_ascii_case("greatest")
                    || name.eq_ignore_ascii_case("abs")
                    || name.eq_ignore_ascii_case("floor")
                    || name.eq_ignore_ascii_case("ceil")
                    || name.eq_ignore_ascii_case("ceiling")
                    || name.eq_ignore_ascii_case("trunc")
                    || name.eq_ignore_ascii_case("truncate"))
                && args.iter().all(|a| is_pure_non_null_scalar(a, block))
        }
        _ => false,
    }
}
