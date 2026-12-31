/*! Parallel and flat merge strategies for `DenseGroups` partials. */
use std::mem::size_of;
use std::sync::Arc;

use coordinator_plan::{Aggregate, AggregatePhase, PlanNode};
use coordinator_types::{Result, Row, Value};

use crate::env::Env;
use crate::hash_table::GroupTable;
use crate::memory::{Reservation, row_bytes};
use crate::runtime::Runtime;

use super::dense::DenseGroups;
use super::output::GroupRows;

struct SharedDenseGroups {
    keys: Vec<Row>,
    numeric: Option<Vec<Option<u64>>>,
    stored: Vec<crate::hash_table::StoredGroupKey>,
    partitions: Vec<Vec<u32>>,
    first: Vec<u128>,
    states: Vec<Box<dyn coordinator_expr::GroupAggregate>>,
    _index: std::sync::Mutex<GroupTable>,
    _held: std::sync::Mutex<Reservation>,
}

/** Above this many local groups, partitioned merge is cheaper than a serial merge. */
const PARTITIONED_MERGE_MIN_GROUPS: usize = 1_024;
/** Up to this many direct-indexed groups merge without allocating 256 sparse direct tables. */
const DIRECT_FLAT_MERGE_MAX_GROUPS: usize = 262_144;

/** Merge matching dense integer key ranges without rebuilding a hash table. */
fn merge_pair_grid(
    a: &Aggregate,
    partials: Vec<DenseGroups>,
    rt: &mut Runtime,
    base: (u64, u64),
    width: usize,
    size: usize,
) -> Result<Vec<DenseGroups>> {
    let workers = rt.query_settings().workers();
    // The same slot denotes the same complete key in every partial. Assign
    // contiguous slot ranges to workers, so merging never hashes these keys.
    let sources: Vec<_> = partials
        .into_iter()
        .filter(|p| p.len() != 0)
        .map(|p| {
            let Some(GroupTable::NumericPair(table)) = p.index else {
                unreachable!()
            };
            let Some(grid) = table.into_grid() else {
                unreachable!("grid merge requires grid numeric-pair table")
            };
            (grid.slots, p.first, p.states, p.held)
        })
        .collect();
    let sources = Arc::new(sources);
    let chunk = size.div_ceil(workers.max(1)).max(4096);
    let jobs = (0..size)
        .step_by(chunk)
        .map(|start| {
            let sources = Arc::clone(&sources);
            let memory = rt.memory().clone();
            let a = a.clone();
            let end = (start + chunk).min(size);
            crate::pipeline::Processor::new(Vec::new(), move || {
                let mut output = DenseGroups::new(&a, &memory);
                let mut scratch = Reservation::new(&memory);
                scratch.grow(((end - start) * 3 * size_of::<u32>()) as u64)?;
                let mut targets = vec![u32::MAX; end - start];
                let mut pairs = Vec::with_capacity(end - start);
                for (slots, first, states, _) in sources.iter() {
                    let Some(GroupTable::NumericPair(table)) = &mut output.index else {
                        unreachable!()
                    };
                    pairs.clear();
                    let before = table.packed_keys().len();
                    let track_first = output.track_first;
                    for (offset, &source) in slots[start..end].iter().enumerate() {
                        if source == u32::MAX || first.get(source as usize) == Some(&u128::MAX) {
                            continue;
                        }
                        let target = &mut targets[offset];
                        if *target == u32::MAX {
                            *target = table.packed_keys().len() as u32;
                            let slot = start + offset;
                            table.append_result((
                                base.0 + (slot / width) as u64,
                                base.1 + (slot % width) as u64,
                            ));
                            if track_first {
                                output
                                    .first
                                    .push(first.get(source as usize).copied().unwrap_or(0));
                            }
                        } else if track_first {
                            let seen = &mut output.first[*target as usize];
                            *seen = (*seen).min(first.get(source as usize).copied().unwrap_or(0));
                        }
                        pairs.push((source, *target));
                    }
                    if pairs.is_empty() {
                        continue;
                    }
                    let added = table.packed_keys().len() - before;
                    let per_group =
                        size_of::<u64>() + if track_first { size_of::<u128>() } else { 0 };
                    output.held.grow((added * per_group) as u64)?;
                    output.merge_states(states, &pairs)?;
                }
                Ok(output)
            })
        })
        .collect();
    crate::pipeline::run(workers, jobs)
}

/**
 * Merge `GroupTable::TextIntPair` partials by unifying their distinct string label dictionaries
 * once into a sorted global dictionary and merging compact `(global_label_id, num)` keys.
 *
 * When `a.key_limit` is set for `(text ASC, num ASC)`, any key strictly above the tightest
 * monotonic `(label, num)` bound observed by any worker is dropped before merging, preserving
 * 100% exact totals for all surviving groups while skipping the pruned tail.
 */
fn merge_text_int_groups(
    a: &Aggregate,
    partials: Vec<DenseGroups>,
    rt: &mut Runtime,
) -> Result<Vec<DenseGroups>> {
    let partials: Vec<DenseGroups> = partials.into_iter().filter(|p| p.len() != 0).collect();
    if partials.is_empty() {
        return Ok(vec![DenseGroups::new(a, rt.memory())]);
    }
    let reversed = match partials[0].index.as_ref() {
        Some(GroupTable::TextIntPair(table)) => table.reversed,
        _ => unreachable!("merge_text_int_groups requires TextIntPair partials"),
    };
    let mut label_set = hashbrown::HashSet::<Box<[u8]>, foldhash::fast::FixedState>::default();
    for partial in &partials {
        let Some(GroupTable::TextIntPair(table)) = partial.index.as_ref() else {
            unreachable!()
        };
        for label in table.labels() {
            if !label_set.contains(label.as_ref()) {
                label_set.insert(label.clone());
            }
        }
    }
    let mut global_labels: Vec<Box<[u8]>> = label_set.into_iter().collect();
    global_labels.sort_unstable();
    let global_label_ids: hashbrown::HashMap<&[u8], u32, foldhash::fast::FixedState> =
        global_labels
            .iter()
            .enumerate()
            .map(|(i, b)| (b.as_ref(), i as u32))
            .collect();
    let mut remaps = Vec::with_capacity(partials.len());
    let mut global_bound: Option<(u32, u64)> = None;
    for partial in &partials {
        let Some(GroupTable::TextIntPair(table)) = partial.index.as_ref() else {
            unreachable!()
        };
        let remap: Vec<u32> = table
            .labels()
            .iter()
            .map(|label| global_label_ids[label.as_ref()])
            .collect();
        if a.key_limit.is_some()
            && let Some((bound_bytes, bound_num)) = table.bound_key()
        {
            let glid = global_label_ids[bound_bytes];
            global_bound = Some(match global_bound {
                None => (glid, bound_num),
                Some((cur_l, cur_n)) => {
                    let tighter = if reversed {
                        (bound_num, glid) < (cur_n, cur_l)
                    } else {
                        (glid, bound_num) < (cur_l, cur_n)
                    };
                    if tighter {
                        (glid, bound_num)
                    } else {
                        (cur_l, cur_n)
                    }
                }
            });
        }
        remaps.push(remap);
    }
    drop(global_label_ids);
    let total_groups: usize = partials.iter().map(DenseGroups::len).sum();
    let workers = rt.query_settings().workers();
    if total_groups < PARTITIONED_MERGE_MIN_GROUPS || global_bound.is_some() || workers <= 1 {
        let mut output = DenseGroups::with_index(
            a,
            rt.memory(),
            Some(GroupTable::TextIntPair(
                crate::hash_table::TextIntPairs::with_labels(reversed, global_labels),
            )),
        );
        let mut pairs = Vec::new();
        for (partial, remap) in partials.into_iter().zip(remaps) {
            let DenseGroups {
                first,
                states,
                index,
                held,
                ..
            } = partial;
            let Some(GroupTable::TextIntPair(src)) = index else {
                unreachable!()
            };
            pairs.clear();
            let mut pending = 0u64;
            let Some(GroupTable::TextIntPair(dst)) = output.index.as_mut() else {
                unreachable!()
            };
            let track_first = output.track_first;
            for (group, &(local_lid, num)) in src.keys().iter().enumerate() {
                if first.get(group) == Some(&u128::MAX) {
                    continue;
                }
                let glid = remap[local_lid as usize];
                if let Some((bl, bn)) = global_bound {
                    let exceeds = if reversed {
                        num > bn || (num == bn && glid > bl)
                    } else {
                        glid > bl || (glid == bl && num > bn)
                    };
                    if exceeds {
                        continue;
                    }
                }
                let next_id = dst.keys().len() as u32;
                let (target, created) = dst.intern_pair_id(glid, num, next_id, &mut pending);
                if track_first {
                    let seq = first.get(group).copied().unwrap_or(0);
                    if created {
                        output.first.push(seq);
                        pending += size_of::<u128>() as u64;
                    } else {
                        let slot = &mut output.first[target as usize];
                        *slot = (*slot).min(seq);
                    }
                }
                pairs.push((group as u32, target));
            }
            output.held.grow(pending)?;
            if !pairs.is_empty() {
                output.merge_states(&states, &pairs)?;
            }
            drop(held);
        }
        return Ok(vec![output]);
    }
    let buckets = workers.clamp(1, 64).next_power_of_two() * 4;
    let sources: Vec<_> = partials
        .into_iter()
        .zip(remaps)
        .map(|(partial, remap)| {
            let DenseGroups {
                first,
                states,
                index,
                held,
                ..
            } = partial;
            let Some(GroupTable::TextIntPair(src)) = index else {
                unreachable!()
            };
            (src, remap, first, states, held)
        })
        .collect();
    let prepare = sources
        .into_iter()
        .map(|(src, remap, first, states, mut held)| {
            crate::pipeline::Processor::new(Vec::new(), move || {
                let mut partitions = (0..buckets).map(|_| Vec::new()).collect::<Vec<_>>();
                for (group, &(local_lid, num)) in src.keys().iter().enumerate() {
                    if first.get(group) == Some(&u128::MAX) {
                        continue;
                    }
                    let glid = remap[local_lid as usize];
                    let h = crate::hash_table::hash_value((u64::from(glid) << 32) ^ num);
                    partitions[h as usize & (buckets - 1)].push((group as u32, glid, num));
                }
                let bytes: usize = partitions
                    .iter()
                    .map(|p| p.len() * size_of::<(u32, u32, u64)>())
                    .sum();
                held.grow(bytes as u64)?;
                Ok((partitions, first, states, std::sync::Mutex::new(held)))
            })
        })
        .collect();
    let prepared = Arc::new(crate::pipeline::run(workers, prepare)?);
    let global_labels = Arc::new(global_labels);
    let memory = rt.memory().clone();
    let processors = (0..buckets)
        .map(|bucket| {
            let prepared = Arc::clone(&prepared);
            let global_labels = Arc::clone(&global_labels);
            let a = a.clone();
            let memory = memory.clone();
            crate::pipeline::Processor::new(Vec::new(), move || {
                let mut output = DenseGroups::with_index(
                    &a,
                    &memory,
                    Some(GroupTable::TextIntPair(
                        crate::hash_table::TextIntPairs::with_labels(
                            reversed,
                            (*global_labels).clone(),
                        ),
                    )),
                );
                let hint = prepared
                    .iter()
                    .map(|(partitions, ..)| partitions[bucket].len())
                    .max()
                    .unwrap_or(0);
                if hint != 0
                    && let Some(GroupTable::TextIntPair(dst)) = output.index.as_mut()
                {
                    dst.reserve_groups(hint);
                }
                let mut pairs = Vec::new();
                for (partitions, first, states, _) in prepared.iter() {
                    let entries = &partitions[bucket];
                    if entries.is_empty() {
                        continue;
                    }
                    pairs.clear();
                    pairs.reserve(entries.len());
                    let mut pending = 0u64;
                    let Some(GroupTable::TextIntPair(dst)) = output.index.as_mut() else {
                        unreachable!()
                    };
                    let track_first = output.track_first;
                    for &(group, glid, num) in entries {
                        let next_id = dst.keys().len() as u32;
                        let (target, created) =
                            dst.intern_pair_id(glid, num, next_id, &mut pending);
                        if track_first {
                            let seq = first.get(group as usize).copied().unwrap_or(0);
                            if created {
                                output.first.push(seq);
                                pending += size_of::<u128>() as u64;
                            } else {
                                let slot = &mut output.first[target as usize];
                                *slot = (*slot).min(seq);
                            }
                        }
                        pairs.push((group, target));
                    }
                    output.held.grow(pending)?;
                    output.merge_states(states, &pairs)?;
                }
                Ok(output)
            })
        })
        .collect();
    crate::pipeline::run(workers, processors)
}

/**
 * Merge `GroupTable::NumericPair` partials whose wide keys all fit in 48 bits by
 * partitioning their compact 8-byte packed `(a << 48) | b` keys directly, freeing each
 * worker's hash table before merging and skipping 32-byte `StoredGroupKey` buffers.
 */
fn merge_numeric_pairs(
    a: &Aggregate,
    partials: Vec<DenseGroups>,
    rt: &mut Runtime,
) -> Result<Vec<DenseGroups>> {
    let partials: Vec<DenseGroups> = partials.into_iter().filter(|p| p.len() != 0).collect();
    if partials.is_empty() {
        return Ok(vec![DenseGroups::new(a, rt.memory())]);
    }
    if partials.len() == 1 {
        return Ok(partials);
    }
    let reversed = match partials[0].index.as_ref() {
        Some(GroupTable::NumericPair(table)) => table.reversed,
        _ => unreachable!("merge_numeric_pairs requires NumericPair partials"),
    };
    let total_groups: usize = partials.iter().map(DenseGroups::len).sum();
    let workers = rt.query_settings().workers();
    if total_groups < PARTITIONED_MERGE_MIN_GROUPS || workers <= 1 {
        let mut it = partials.into_iter();
        let mut output = it.next().expect("non-empty partials");
        let mut pairs = Vec::new();
        for partial in it {
            let DenseGroups {
                first,
                mut states,
                index,
                mut held,
                ..
            } = partial;
            let Some(GroupTable::NumericPair(src)) = index else {
                unreachable!()
            };
            pairs.clear();
            pairs.reserve(src.packed_keys().len());
            let mut pending = 0u64;
            let Some(GroupTable::NumericPair(dst)) = output.index.as_mut() else {
                unreachable!()
            };
            let track_first = output.track_first;
            for (group, &packed) in src.packed_keys().iter().enumerate() {
                if first.get(group) == Some(&u128::MAX) {
                    continue;
                }
                let next_id = dst.packed_keys().len() as u32;
                let (target, created) = dst.intern_packed(packed, next_id, &mut pending);
                if track_first {
                    let seq = first.get(group).copied().unwrap_or(0);
                    if created {
                        output.first.push(seq);
                        pending += size_of::<u128>() as u64;
                    } else {
                        let slot = &mut output.first[target as usize];
                        *slot = (*slot).min(seq);
                    }
                }
                pairs.push((group as u32, target));
            }
            output.held.grow(pending)?;
            if !pairs.is_empty() {
                output.merge_states_mut(&mut states, &pairs, &mut held)?;
            }
            drop(held);
        }
        return Ok(vec![output]);
    }
    // Detect bounded `(a, b)` ranges (e.g. `(Date, user_id)` with 31 days × 10K users)
    // where partitioning by `a` allows a completely hash-free direct merge: single-worker
    // `a` values skip deduplication altogether, and shared boundary `a` values deduplicate
    // in a tiny L1/L2-resident `Vec<u32>` without building a `HashTable` in any output shard.
    const PACKED_MASK: u64 = (1u64 << 48) - 1;
    let mut min_a = u64::MAX;
    let mut max_a = 0u64;
    let mut min_b = u64::MAX;
    let mut max_b = 0u64;
    for partial in &partials {
        if let Some(GroupTable::NumericPair(src)) = partial.index.as_ref() {
            for (group, &packed) in src.packed_keys().iter().enumerate() {
                if partial.first.get(group) == Some(&u128::MAX) {
                    continue;
                }
                let a_val = packed >> 48;
                let b_val = packed & PACKED_MASK;
                min_a = min_a.min(a_val);
                max_a = max_a.max(a_val);
                min_b = min_b.min(b_val);
                max_b = max_b.max(b_val);
            }
        }
    }
    if min_a > max_a {
        return Ok(vec![DenseGroups::new(a, rt.memory())]);
    }
    let a_span = (max_a - min_a + 1) as usize;
    let b_span = (max_b - min_b + 1) as usize;
    if a_span <= 4_096 && b_span <= 262_144 {
        let mut a_owners = vec![0u16; a_span];
        let mut seen = vec![0u32; a_span];
        for (p_idx, partial) in partials.iter().enumerate() {
            let stamp = (p_idx + 1) as u32;
            if let Some(GroupTable::NumericPair(src)) = partial.index.as_ref() {
                for (group, &packed) in src.packed_keys().iter().enumerate() {
                    if partial.first.get(group) == Some(&u128::MAX) {
                        continue;
                    }
                    let a_off = ((packed >> 48) - min_a) as usize;
                    if seen[a_off] != stamp {
                        seen[a_off] = stamp;
                        a_owners[a_off] = a_owners[a_off].saturating_add(1);
                    }
                }
            }
        }
        let buckets = a_span.min(workers.clamp(1, 64) * 4).max(1);
        let prepare = partials
            .into_iter()
            .map(|partial| {
                crate::pipeline::Processor::new(Vec::new(), move || {
                    let DenseGroups {
                        first,
                        states,
                        index,
                        mut held,
                        ..
                    } = partial;
                    let Some(GroupTable::NumericPair(src)) = index else {
                        unreachable!()
                    };
                    let mut partitions: Vec<Vec<(u32, u64)>> =
                        (0..buckets).map(|_| Vec::new()).collect();
                    for (group, &packed) in src.packed_keys().iter().enumerate() {
                        if first.get(group) == Some(&u128::MAX) {
                            continue;
                        }
                        let a_off = ((packed >> 48) - min_a) as usize;
                        let bucket = (a_off * buckets) / a_span;
                        partitions[bucket].push((group as u32, packed));
                    }
                    let freed = src.estimated_bytes();
                    drop(src);
                    if freed != 0 {
                        held.shrink(freed);
                        held.settle();
                    }
                    let part_bytes: usize = partitions
                        .iter()
                        .map(|p| p.capacity() * size_of::<(u32, u64)>())
                        .sum();
                    held.grow(part_bytes as u64)?;
                    Ok((partitions, first, states, std::sync::Mutex::new(held)))
                })
            })
            .collect();
        let prepared = Arc::new(crate::pipeline::run(workers, prepare)?);
        let a_owners = Arc::new(a_owners);
        let memory = rt.memory().clone();
        let processors = (0..buckets)
            .map(|bucket| {
                let prepared = Arc::clone(&prepared);
                let a_owners = Arc::clone(&a_owners);
                let a = a.clone();
                let memory = memory.clone();
                // Contiguous `[a_start, a_end)` range mapped to this bucket by `(a_off * buckets) / a_span`.
                let a_start = (bucket * a_span).div_ceil(buckets);
                let a_end = ((bucket + 1) * a_span).div_ceil(buckets).min(a_span);
                let bucket_a_span = a_end.saturating_sub(a_start);
                let all_unique_owner = a_owners[a_start..a_end].iter().all(|&c| c <= 1);
                let flat_slots = bucket_a_span.checked_mul(b_span);
                let use_flat_targets = !all_unique_owner
                    && flat_slots.is_some_and(|slots| slots > 0 && slots <= 262_144);
                crate::pipeline::Processor::new(Vec::new(), move || {
                    let mut output = DenseGroups::with_index(
                        &a,
                        &memory,
                        Some(GroupTable::NumericPair(
                            crate::hash_table::NumericPairs::new(reversed),
                        )),
                    );
                    let total_entries: usize = prepared
                        .iter()
                        .map(|(partitions, ..)| partitions[bucket].len())
                        .sum();
                    if total_entries == 0 {
                        return Ok(output);
                    }
                    let track_first = output.track_first;
                    if all_unique_owner {
                        if let Some(GroupTable::NumericPair(dst)) = output.index.as_mut() {
                            dst.reserve_keys_only(total_entries);
                        }
                        let mut pairs = Vec::new();
                        for (partitions, first, states, _) in prepared.iter() {
                            let entries = &partitions[bucket];
                            if entries.is_empty() {
                                continue;
                            }
                            pairs.clear();
                            pairs.reserve(entries.len());
                            let Some(GroupTable::NumericPair(dst)) = output.index.as_mut() else {
                                unreachable!()
                            };
                            for &(group, packed) in entries {
                                let target = dst.append_packed_direct(packed);
                                if track_first {
                                    output
                                        .first
                                        .push(first.get(group as usize).copied().unwrap_or(0));
                                }
                                pairs.push((group, target));
                            }
                            let per_group =
                                size_of::<u64>() + if track_first { size_of::<u128>() } else { 0 };
                            output.held.grow((entries.len() * per_group) as u64)?;
                            output.merge_states(states, &pairs)?;
                        }
                        return Ok(output);
                    }
                    if use_flat_targets && let Some(slots) = flat_slots {
                        let mut scratch = Reservation::new(&memory);
                        scratch.grow((slots * size_of::<u32>()) as u64)?;
                        let mut targets = vec![u32::MAX; slots];
                        let hint = prepared
                            .iter()
                            .map(|(partitions, ..)| partitions[bucket].len())
                            .max()
                            .unwrap_or(0);
                        if hint != 0
                            && let Some(GroupTable::NumericPair(dst)) = output.index.as_mut()
                        {
                            dst.reserve_keys_only(hint);
                        }
                        let mut pairs = Vec::new();
                        for (partitions, first, states, _) in prepared.iter() {
                            let entries = &partitions[bucket];
                            if entries.is_empty() {
                                continue;
                            }
                            pairs.clear();
                            pairs.reserve(entries.len());
                            let mut added = 0usize;
                            let Some(GroupTable::NumericPair(dst)) = output.index.as_mut() else {
                                unreachable!()
                            };
                            for &(group, packed) in entries {
                                let a_off = ((packed >> 48) - min_a) as usize - a_start;
                                let b_off = ((packed & PACKED_MASK) - min_b) as usize;
                                let slot = &mut targets[a_off * b_span + b_off];
                                let target = if *slot != u32::MAX {
                                    if track_first {
                                        let seen = &mut output.first[*slot as usize];
                                        *seen = (*seen)
                                            .min(first.get(group as usize).copied().unwrap_or(0));
                                    }
                                    *slot
                                } else {
                                    let id = dst.append_packed_direct(packed);
                                    *slot = id;
                                    if track_first {
                                        output
                                            .first
                                            .push(first.get(group as usize).copied().unwrap_or(0));
                                    }
                                    added += 1;
                                    id
                                };
                                pairs.push((group, target));
                            }
                            if added != 0 {
                                let per_group = size_of::<u64>()
                                    + if track_first { size_of::<u128>() } else { 0 };
                                output.held.grow((added * per_group) as u64)?;
                            }
                            output.merge_states(states, &pairs)?;
                        }
                        drop(targets);
                        drop(scratch);
                        return Ok(output);
                    }
                    let hint = prepared
                        .iter()
                        .map(|(partitions, ..)| partitions[bucket].len())
                        .max()
                        .unwrap_or(0);
                    if hint != 0
                        && let Some(GroupTable::NumericPair(dst)) = output.index.as_mut()
                    {
                        dst.reserve_groups(hint);
                    }
                    let mut pairs = Vec::new();
                    for (partitions, first, states, _) in prepared.iter() {
                        let entries = &partitions[bucket];
                        if entries.is_empty() {
                            continue;
                        }
                        pairs.clear();
                        pairs.reserve(entries.len());
                        let mut pending = 0u64;
                        let Some(GroupTable::NumericPair(dst)) = output.index.as_mut() else {
                            unreachable!()
                        };
                        for &(group, packed) in entries {
                            let next_id = dst.packed_keys().len() as u32;
                            let (target, created) =
                                dst.intern_packed(packed, next_id, &mut pending);
                            if track_first {
                                let seq = first.get(group as usize).copied().unwrap_or(0);
                                if created {
                                    output.first.push(seq);
                                    pending += size_of::<u128>() as u64;
                                } else {
                                    let slot = &mut output.first[target as usize];
                                    *slot = (*slot).min(seq);
                                }
                            }
                            pairs.push((group, target));
                        }
                        output.held.grow(pending)?;
                        output.merge_states(states, &pairs)?;
                    }
                    Ok(output)
                })
            })
            .collect();
        return crate::pipeline::run(workers, processors);
    }
    let buckets = (total_groups / 8_192)
        .clamp(workers, workers.clamp(1, 64).next_power_of_two() * 4)
        .next_power_of_two();
    let prepare = partials
        .into_iter()
        .map(|partial| {
            crate::pipeline::Processor::new(Vec::new(), move || {
                let DenseGroups {
                    first,
                    states,
                    index,
                    mut held,
                    ..
                } = partial;
                let Some(GroupTable::NumericPair(src)) = index else {
                    unreachable!()
                };
                let mut partitions: Vec<Vec<(u32, u64)>> =
                    (0..buckets).map(|_| Vec::new()).collect();
                for (group, &packed) in src.packed_keys().iter().enumerate() {
                    if first.get(group) == Some(&u128::MAX) {
                        continue;
                    }
                    let h = crate::hash_table::hash_value(packed);
                    partitions[h as usize & (buckets - 1)].push((group as u32, packed));
                }
                let freed = src.estimated_bytes();
                drop(src);
                if freed != 0 {
                    held.shrink(freed);
                    held.settle();
                }
                let part_bytes: usize = partitions
                    .iter()
                    .map(|p| p.capacity() * size_of::<(u32, u64)>())
                    .sum();
                held.grow(part_bytes as u64)?;
                Ok((partitions, first, states, std::sync::Mutex::new(held)))
            })
        })
        .collect();
    let prepared = Arc::new(crate::pipeline::run(workers, prepare)?);
    let memory = rt.memory().clone();
    let processors = (0..buckets)
        .map(|bucket| {
            let prepared = Arc::clone(&prepared);
            let a = a.clone();
            let memory = memory.clone();
            crate::pipeline::Processor::new(Vec::new(), move || {
                let mut output = DenseGroups::with_index(
                    &a,
                    &memory,
                    Some(GroupTable::NumericPair(
                        crate::hash_table::NumericPairs::new(reversed),
                    )),
                );
                let hint = prepared
                    .iter()
                    .map(|(partitions, ..)| partitions[bucket].len())
                    .max()
                    .unwrap_or(0);
                if hint != 0
                    && let Some(GroupTable::NumericPair(dst)) = output.index.as_mut()
                {
                    dst.reserve_groups(hint);
                }
                let track_first = output.track_first;
                let mut pairs = Vec::new();
                for (partitions, first, states, _) in prepared.iter() {
                    let entries = &partitions[bucket];
                    if entries.is_empty() {
                        continue;
                    }
                    pairs.clear();
                    pairs.reserve(entries.len());
                    let mut pending = 0u64;
                    let Some(GroupTable::NumericPair(dst)) = output.index.as_mut() else {
                        unreachable!()
                    };
                    for &(group, packed) in entries {
                        let next_id = dst.packed_keys().len() as u32;
                        let (target, created) = dst.intern_packed(packed, next_id, &mut pending);
                        if track_first {
                            let seq = first.get(group as usize).copied().unwrap_or(0);
                            if created {
                                output.first.push(seq);
                                pending += size_of::<u128>() as u64;
                            } else {
                                let slot = &mut output.first[target as usize];
                                *slot = (*slot).min(seq);
                            }
                        }
                        pairs.push((group, target));
                    }
                    output.held.grow(pending)?;
                    output.merge_states(states, &pairs)?;
                }
                Ok(output)
            })
        })
        .collect();
    crate::pipeline::run(workers, processors)
}

/**
 * Merge `GroupTable::U64` partials whose keys all live in direct slot arrays without
 * hashing or allocating 32-byte `StoredGroupKey` buffers. Each worker owns a contiguous
 * key range `[start..end]` and drops source key vectors before merging.
 */
fn merge_direct_u64(
    a: &Aggregate,
    partials: Vec<DenseGroups>,
    rt: &mut Runtime,
    max_slots: usize,
) -> Result<Vec<DenseGroups>> {
    let workers = rt.query_settings().workers();
    let sources: Vec<_> = partials
        .into_iter()
        .filter(|p| p.len() != 0)
        .map(|p| {
            let DenseGroups {
                first,
                states,
                index,
                mut held,
                ..
            } = p;
            let (slots, null, freed) = match index {
                Some(GroupTable::U64 {
                    direct: Some(slots),
                    null,
                    keys,
                    ..
                }) => {
                    let freed = (keys.len() * size_of::<u64>()) as u64;
                    drop(keys);
                    (slots, null, freed)
                }
                Some(GroupTable::Direct { values, null, keys }) => {
                    let freed = (keys.len() * size_of::<u16>()) as u64;
                    drop(keys);
                    (values, null, freed)
                }
                _ => unreachable!(),
            };
            if freed != 0 {
                held.shrink(freed);
                held.settle();
            }
            (slots, null, first, states, held)
        })
        .collect();
    if sources.is_empty() {
        return Ok(vec![DenseGroups::new(a, rt.memory())]);
    }
    let sources = Arc::new(sources);
    let chunk = max_slots.div_ceil(workers.max(1)).max(4096);
    let jobs = (0..max_slots)
        .step_by(chunk)
        .map(|start| {
            let sources = Arc::clone(&sources);
            let memory = rt.memory().clone();
            let a = a.clone();
            let end = (start + chunk).min(max_slots);
            crate::pipeline::Processor::new(Vec::new(), move || {
                let mut output = DenseGroups::with_index(
                    &a,
                    &memory,
                    Some(GroupTable::U64 {
                        values: hashbrown::HashTable::new(),
                        direct: None,
                        time: None,
                        null: None,
                        keys: Vec::new(),
                        bound: None,
                        groups_at_last_bound: 0,
                    }),
                );
                let mut scratch = Reservation::new(&memory);
                scratch.grow(((end - start) * 3 * size_of::<u32>()) as u64)?;
                let mut targets = vec![u32::MAX; end - start];
                let mut pairs = Vec::with_capacity((end - start).min(8192));
                for (slots, src_null, first, states, _) in sources.iter() {
                    let Some(GroupTable::U64 { keys, null, .. }) = &mut output.index else {
                        unreachable!()
                    };
                    pairs.clear();
                    let before = keys.len();
                    let track_first = output.track_first;
                    if start == 0
                        && let Some(src_gid) = *src_null
                        && first.get(src_gid as usize) != Some(&u128::MAX)
                    {
                        let target = match *null {
                            Some(t) => {
                                if track_first {
                                    let seen = &mut output.first[t as usize];
                                    *seen = (*seen)
                                        .min(first.get(src_gid as usize).copied().unwrap_or(0));
                                }
                                t
                            }
                            None => {
                                let t = keys.len() as u32;
                                keys.push(0);
                                *null = Some(t);
                                if track_first {
                                    output
                                        .first
                                        .push(first.get(src_gid as usize).copied().unwrap_or(0));
                                }
                                t
                            }
                        };
                        pairs.push((src_gid, target));
                    }
                    let slice_end = end.min(slots.len());
                    if start < slice_end {
                        for (offset, &source) in slots[start..slice_end].iter().enumerate() {
                            if source == u32::MAX || first.get(source as usize) == Some(&u128::MAX)
                            {
                                continue;
                            }
                            let target = &mut targets[offset];
                            if *target == u32::MAX {
                                *target = keys.len() as u32;
                                keys.push((start + offset) as u64);
                                if track_first {
                                    output
                                        .first
                                        .push(first.get(source as usize).copied().unwrap_or(0));
                                }
                            } else if track_first {
                                let seen = &mut output.first[*target as usize];
                                *seen =
                                    (*seen).min(first.get(source as usize).copied().unwrap_or(0));
                            }
                            pairs.push((source, *target));
                        }
                    }
                    if pairs.is_empty() {
                        continue;
                    }
                    let added = keys.len() - before;
                    let per_group =
                        size_of::<u64>() + if track_first { size_of::<u128>() } else { 0 };
                    output.held.grow((added * per_group) as u64)?;
                    output.merge_states(states, &pairs)?;
                }
                Ok(output)
            })
        })
        .collect();
    crate::pipeline::run(workers, jobs)
}

/** Merge dense states directly while small, or through hash partitions sized for the worker pool when large. */
pub(in crate::ops) fn merge_dense_groups<'e>(
    a: &'e Aggregate,
    partials: Vec<DenseGroups>,
    env: Env<'e>,
    rt: &mut Runtime,
) -> Result<GroupRows<'e>> {
    let merge_plan = Aggregate {
        phase: AggregatePhase::Single,
        key_limit: a.key_limit,
        input: Box::new(PlanNode::SingleRow),
        group_by: a.group_by.clone(),
        group_types: a.group_types.clone(),
        group_collations: a.group_collations.clone(),
        grouping_sets: Vec::new(),
        totals_set_id: None,
        aggregates: a.aggregates.clone(),
        having: None,
    };
    if partials
        .iter()
        .any(|p| matches!(p.index.as_ref(), Some(GroupTable::TextIntPair(_))))
    {
        let merged = merge_text_int_groups(&merge_plan, partials, rt)?;
        return Ok(GroupRows::dense(a, env, merged));
    }
    let local_groups = partials
        .iter()
        .fold(0usize, |total, partial| total.saturating_add(partial.len()));
    if matches!(
        partials.first().and_then(|p| p.index.as_ref()),
        Some(GroupTable::NumericPair(_))
    ) && let Some(grid) = partials.iter().find_map(|p| match &p.index {
        Some(GroupTable::NumericPair(table)) => table.covering_grid(),
        _ => None,
    }) && grid.slots.len() <= local_groups.saturating_mul(2)
        && partials.iter().all(|p| {
            p.len() == 0
                || matches!(&p.index,
            Some(GroupTable::NumericPair(table)) if table.covering_grid().is_some_and(|other|
                (other.base, other.width, other.height) == (grid.base, grid.width, grid.height)))
        })
    {
        let (base, width, size) = (grid.base, grid.width, grid.slots.len());
        let merged = merge_pair_grid(&merge_plan, partials, rt, base, width, size)?;
        return Ok(GroupRows::dense(a, env, merged));
    }
    if matches!(
        partials.first().and_then(|p| p.index.as_ref()),
        Some(GroupTable::NumericPair(_))
    ) && partials.iter().all(|p| {
        matches!(
            &p.index,
            Some(GroupTable::NumericPair(table)) if !table.has_overflow()
        )
    }) {
        let merged = merge_numeric_pairs(&merge_plan, partials, rt)?;
        return Ok(GroupRows::dense(a, env, merged));
    }
    if a.key_limit.is_none()
        && local_groups >= PARTITIONED_MERGE_MIN_GROUPS
        && partials.iter().all(|p| {
            p.len() == 0
                || matches!(
                    &p.index,
                    Some(GroupTable::U64 { values, direct: Some(_), .. }) if values.is_empty()
                )
                || matches!(&p.index, Some(GroupTable::Direct { values, .. }) if !values.is_empty())
        })
        && let Some(max_slots) = partials
            .iter()
            .filter_map(|p| match &p.index {
                Some(GroupTable::U64 {
                    direct: Some(slots),
                    ..
                }) => Some(slots.len()),
                Some(GroupTable::Direct { values, .. }) if !values.is_empty() => Some(values.len()),
                _ => None,
            })
            .max()
        && max_slots > 0
        && max_slots <= (1 << 18)
        && max_slots <= local_groups.saturating_mul(2)
    {
        let merged = merge_direct_u64(&merge_plan, partials, rt, max_slots)?;
        return Ok(GroupRows::dense(a, env, merged));
    }
    let time_direct_flat = local_groups <= DIRECT_FLAT_MERGE_MAX_GROUPS * 2
        && partials.iter().all(|partial| {
            matches!(&partial.index, Some(GroupTable::U64 { time, .. })
                if time.as_ref().is_some_and(|index| index.active()))
        });
    let direct_flat = time_direct_flat
        || (local_groups <= DIRECT_FLAT_MERGE_MAX_GROUPS
            && partials.iter().all(|partial| {
                matches!(&partial.index, Some(GroupTable::U64 { direct, .. }) if direct.is_some())
            }))
        || (local_groups <= 49_152
            && partials
                .iter()
                .all(|partial| matches!(&partial.index, Some(GroupTable::U64 { .. }))));
    if local_groups < PARTITIONED_MERGE_MIN_GROUPS || direct_flat {
        let merged = merge_dense_flat(&merge_plan, partials, rt)?;
        return Ok(GroupRows::dense(a, env, merged));
    }
    let workers = rt.query_settings().workers();
    let buckets = (local_groups / 8_192)
        .clamp(workers, workers.clamp(1, 64).next_power_of_two() * 4)
        .next_power_of_two();
    let prepare = partials
        .into_iter()
        .map(|partial| {
            crate::pipeline::Processor::new(Vec::new(), move || {
                let groups = partial.len();
                let mut index = partial.index.expect("a dense partial has a group table");
                let stored = index.stored_keys(groups);
                let freed = index.release_after_stored_keys();
                let mut partitions = (0..buckets).map(|_| Vec::new()).collect::<Vec<_>>();
                for (group, key) in stored.iter().enumerate() {
                    if partial.first.get(group) == Some(&u128::MAX) {
                        continue;
                    }
                    partitions[key.partition() as usize & (buckets - 1)].push(group as u32);
                }
                let mut held = partial.held;
                if freed != 0 {
                    held.shrink(freed);
                    held.settle();
                }
                held.grow(
                    (partitions.iter().map(Vec::len).sum::<usize>() * size_of::<u32>()
                        + stored.len() * size_of::<crate::hash_table::StoredGroupKey>())
                        as u64,
                )?;
                Ok(SharedDenseGroups {
                    keys: partial.keys,
                    numeric: partial.numeric,
                    stored,
                    partitions,
                    first: partial.first,
                    states: partial.states,
                    _index: std::sync::Mutex::new(index),
                    _held: std::sync::Mutex::new(held),
                })
            })
        })
        .collect();
    let sources = Arc::new(crate::pipeline::run(workers, prepare)?);
    let memory = rt.memory().clone();
    let processors = (0..buckets)
        .map(|bucket| {
            let sources = Arc::clone(&sources);
            let a = merge_plan.clone();
            let memory = memory.clone();
            crate::pipeline::Processor::new(Vec::new(), move || {
                let mut output = DenseGroups::partitioned(&a, &memory);
                let mut pending = 0u64;
                for source in sources.iter() {
                    let mut pairs = Vec::new();
                    for &group in &source.partitions[bucket] {
                        let group = group as usize;
                        let numeric = source.numeric.as_ref().map_or_else(
                            || match source.stored[group] {
                                crate::hash_table::StoredGroupKey::U64 { key, .. } => Some(key),
                                _ => None,
                            },
                            |keys| keys[group],
                        );
                        let key_vals = if source.numeric.is_some() || source.keys.is_empty() {
                            &[] as &[Value]
                        } else {
                            source
                                .keys
                                .get(group)
                                .map_or(&[] as &[Value], Vec::as_slice)
                        };
                        let target = output.intern_merge(
                            key_vals,
                            numeric,
                            &source.stored[group],
                            source.first.get(group).copied().unwrap_or(0),
                            &mut pending,
                        )?;
                        pairs.push((group as u32, target));
                    }
                    if pairs.is_empty() {
                        continue;
                    }
                    output.merge_states(&source.states, &pairs)?;
                }
                output.held.grow(pending)?;
                Ok(output)
            })
        })
        .collect();
    let partitions = crate::pipeline::run(workers, processors)?;
    Ok(GroupRows::dense(a, env, partitions))
}

/** Merge fused partials whose group ids already share one query-wide dictionary. */
pub(in crate::ops) fn merge_dense_dictionary<'e>(
    a: &'e Aggregate,
    dictionary: &[Row],
    partials: Vec<DenseGroups>,
    env: Env<'e>,
    rt: &mut Runtime,
) -> Result<GroupRows<'e>> {
    let mut it = partials.into_iter();
    let mut output = match it.next() {
        Some(first) => first,
        None => DenseGroups::from_dictionary(a, dictionary, rt.memory())?,
    };
    let mut remaining = it.peekable();
    if remaining.peek().is_some() {
        let pairs = (0..dictionary.len() as u32)
            .map(|group| (group, group))
            .collect::<Vec<_>>();
        for mut partial in remaining {
            for (target, first) in output.first.iter_mut().zip(partial.first) {
                *target = (*target).min(first);
            }
            output.merge_states_mut(&mut partial.states, &pairs, &mut partial.held)?;
        }
    }
    for key in dictionary {
        output.held.grow(row_bytes(key))?;
    }
    output.keys = dictionary.to_vec();
    Ok(GroupRows::dense(a, env, vec![output]))
}

/** Merge small partial states without partitioning or scheduling more query workers. */
pub(in crate::ops) fn merge_dense_flat(
    a: &Aggregate,
    partials: Vec<DenseGroups>,
    rt: &mut Runtime,
) -> Result<Vec<DenseGroups>> {
    if partials
        .iter()
        .any(|p| matches!(p.index.as_ref(), Some(GroupTable::TextIntPair(_))))
    {
        return merge_text_int_groups(a, partials, rt);
    }
    let mut partials = partials.into_iter();
    let Some(mut output) = partials.next() else {
        return Ok(vec![DenseGroups::new(a, rt.memory())]);
    };
    let ceiling = a.key_limit.and_then(|limit| output.key_ceiling(limit));
    for partial in partials {
        let groups = partial.len();
        let DenseGroups {
            keys,
            numeric,
            first,
            track_first: _,
            seen_groups: _,
            mut states,
            index,
            mut held,
        } = partial;
        let index = index.expect("a dense partial has a group table");
        let temporary = (groups * size_of::<(u32, u32)>()) as u64;
        output.held.grow(temporary)?;
        let mut pairs = Vec::with_capacity(groups);
        let mut pending = 0u64;
        let has_u64 =
            numeric.is_some() || index.u64_keys().is_some() || index.direct_keys().is_some();
        for group in 0..groups {
            if first.get(group) == Some(&u128::MAX) {
                continue;
            }
            let numeric_key = if let Some(keys) = &numeric {
                keys[group]
            } else if let Some((keys, null)) = index.u64_keys() {
                (null != Some(group as u32)).then_some(keys[group])
            } else if let Some((keys, null)) = index.direct_keys() {
                (null != Some(group as u32)).then_some(u64::from(keys[group]))
            } else {
                None
            };
            if numeric_key
                .zip(ceiling)
                .is_some_and(|(key, bound)| key > bound)
            {
                continue;
            }
            if let Some(target) =
                numeric_key.and_then(|key| output.index.as_ref()?.indexed_group(key))
            {
                if output.track_first {
                    let seq = first.get(group).copied().unwrap_or(0);
                    output.first[target as usize] = output.first[target as usize].min(seq);
                }
                pairs.push((group as u32, target));
                continue;
            }
            let key_vals = if has_u64 {
                &[] as &[Value]
            } else {
                keys.get(group).map_or(&[] as &[Value], Vec::as_slice)
            };
            let target = output.intern_merge(
                key_vals,
                numeric_key,
                &index.stored_key(group),
                first.get(group).copied().unwrap_or(0),
                &mut pending,
            )?;
            pairs.push((group as u32, target));
        }
        if !pairs.is_empty() {
            output.merge_states_mut(&mut states, &pairs, &mut held)?;
        }
        output.held.grow(pending)?;
        output.held.shrink(temporary);
        drop(held);
    }
    Ok(vec![output])
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_columns::{Column, ColumnBuffer};
    use coordinator_types::DataType;

    fn test_aggregate(group_types: Vec<DataType>) -> Aggregate {
        let len = group_types.len();
        Aggregate {
            phase: AggregatePhase::Single,
            key_limit: None,
            input: Box::new(PlanNode::SingleRow),
            group_by: Vec::new(),
            group_types,
            group_collations: vec![coordinator_types::Collation::Binary; len],
            grouping_sets: Vec::new(),
            totals_set_id: None,
            aggregates: Vec::new(),
            having: None,
        }
    }

    fn numeric_pair_partial(
        a: &Aggregate,
        memory: &crate::memory::MemoryTracker,
        rows: &[(u16, u64, Option<u128>)],
    ) -> DenseGroups {
        let mut groups = DenseGroups::new(a, memory);
        let mut col0 = ColumnBuffer::new(&DataType::UInt16);
        let mut col1 = ColumnBuffer::new(&DataType::UInt64);
        for &(k0, k1, _) in rows {
            col0.push_u64(u64::from(k0)).unwrap();
            col1.push_u64(k1).unwrap();
        }
        let cols = vec![Column::new(Arc::new(col0)), Column::new(Arc::new(col1))];
        let batch = groups.prepare_group_batch(&cols, None).unwrap();
        groups.allocate_first();
        for (&gid, &(_, _, matched_seq)) in batch.ids.iter().zip(rows) {
            if let Some(seq) = matched_seq {
                groups.note_group_first(gid, seq);
            }
        }
        groups
    }

    fn collect_numeric_pair_live_keys(parts: &[DenseGroups]) -> Vec<(u64, u64)> {
        let mut out = Vec::new();
        for part in parts {
            let Some(GroupTable::NumericPair(table)) = part.index.as_ref() else {
                continue;
            };
            for g in 0..part.len() {
                if part.first.get(g) == Some(&u128::MAX) {
                    continue;
                }
                out.push(table.key_at(g));
            }
        }
        out.sort_unstable();
        out
    }

    #[test]
    fn merge_numeric_pairs_serial_drops_unmatched_and_revives_matched_slots() {
        let a = test_aggregate(vec![DataType::UInt16, DataType::UInt64]);
        let mut rt = Runtime::new();
        let mem = rt.memory().clone();
        // Partial 0 pre-interned (1, 10) unmatched and (1, 20) matched.
        let p0 = numeric_pair_partial(&a, &mem, &[(1, 10, None), (1, 20, Some(5))]);
        // Partial 1 matched (1, 10) (must revive it!), kept (1, 30) unmatched (must drop it!),
        // and matched (1, 40) (must keep it!).
        let p1 = numeric_pair_partial(
            &a,
            &mem,
            &[(1, 10, Some(2)), (1, 30, None), (1, 40, Some(9))],
        );

        let merged = merge_numeric_pairs(&a, vec![p0, p1], &mut rt).unwrap();
        assert_eq!(
            collect_numeric_pair_live_keys(&merged),
            vec![(1, 10), (1, 20), (1, 40)]
        );
    }

    #[test]
    fn merge_numeric_pairs_parallel_bounded_and_hash_drop_unmatched_slots() {
        let a = test_aggregate(vec![DataType::UInt16, DataType::UInt64]);
        let mut rt = Runtime::new();
        let mem = rt.memory().clone();

        // Bounded range path (> PARTITIONED_MERGE_MIN_GROUPS total groups, small a_span & b_span).
        let rows0: Vec<(u16, u64, Option<u128>)> = (0..600)
            .map(|i| {
                (
                    1,
                    i,
                    if i % 2 == 0 {
                        Some(u128::from(i))
                    } else {
                        None
                    },
                )
            })
            .collect();
        let rows1: Vec<(u16, u64, Option<u128>)> = (300..900)
            .map(|i| {
                (
                    2,
                    i,
                    if i % 3 == 0 {
                        Some(u128::from(i))
                    } else {
                        None
                    },
                )
            })
            .collect();
        let p0 = numeric_pair_partial(&a, &mem, &rows0);
        let p1 = numeric_pair_partial(&a, &mem, &rows1);
        let merged = merge_numeric_pairs(&a, vec![p0, p1], &mut rt).unwrap();
        let mut expected: Vec<(u64, u64)> = (0..600)
            .filter(|i| i % 2 == 0)
            .map(|i| (1, i))
            .chain((300..900).filter(|i| i % 3 == 0).map(|i| (2, i)))
            .collect();
        expected.sort_unstable();
        assert_eq!(collect_numeric_pair_live_keys(&merged), expected);

        // Hash-partitioned path (b_span > 262_144) with all-unmatched partial groups omitted.
        let wide0: Vec<(u16, u64, Option<u128>)> = (0..600)
            .map(|i| (1, i * 1_000, if i == 0 { Some(1) } else { None }))
            .collect();
        let wide1: Vec<(u16, u64, Option<u128>)> =
            (0..600).map(|i| (1, i * 1_000 + 500, None)).collect();
        let p0 = numeric_pair_partial(&a, &mem, &wide0);
        let p1 = numeric_pair_partial(&a, &mem, &wide1);
        let merged = merge_numeric_pairs(&a, vec![p0, p1], &mut rt).unwrap();
        assert_eq!(collect_numeric_pair_live_keys(&merged), vec![(1, 0)]);

        // When every pre-interned group across all partials is unmatched, result is empty.
        let none0: Vec<(u16, u64, Option<u128>)> = (0..600).map(|i| (1, i, None)).collect();
        let none1: Vec<(u16, u64, Option<u128>)> = (600..1200).map(|i| (2, i, None)).collect();
        let p0 = numeric_pair_partial(&a, &mem, &none0);
        let p1 = numeric_pair_partial(&a, &mem, &none1);
        let merged = merge_numeric_pairs(&a, vec![p0, p1], &mut rt).unwrap();
        assert!(collect_numeric_pair_live_keys(&merged).is_empty());
    }

    #[test]
    fn merge_direct_u64_and_flat_drop_unmatched_slots() {
        let a = test_aggregate(vec![DataType::UInt16]);
        let mut rt = Runtime::new();
        let mem = rt.memory().clone();

        let make_u16_partial = |rows: &[(u16, Option<u128>)]| {
            let mut groups = DenseGroups::new(&a, &mem);
            let mut col = ColumnBuffer::new(&DataType::UInt16);
            for &(k, _) in rows {
                col.push_u64(u64::from(k)).unwrap();
            }
            let cols = vec![Column::new(Arc::new(col))];
            let batch = groups.prepare_group_batch(&cols, None).unwrap();
            groups.allocate_first();
            for (&gid, &(_, seq)) in batch.ids.iter().zip(rows) {
                if let Some(s) = seq {
                    groups.note_group_first(gid, s);
                }
            }
            groups
        };

        // Direct U64 merge skips unmatched sentinel slots.
        let rows0: Vec<(u16, Option<u128>)> = (0..700)
            .map(|i| (i, if i == 42 { Some(1) } else { None }))
            .collect();
        let rows1: Vec<(u16, Option<u128>)> = (0..700)
            .map(|i| (i, if i == 99 { Some(2) } else { None }))
            .collect();
        let p0 = make_u16_partial(&rows0);
        let p1 = make_u16_partial(&rows1);
        let merged = merge_direct_u64(&a, vec![p0, p1], &mut rt, 700).unwrap();
        let mut keys = Vec::new();
        for part in &merged {
            for g in 0..part.len() {
                if part.first.get(g) == Some(&u128::MAX) {
                    continue;
                }
                keys.push(part.u64_key_at(g).flatten().unwrap());
            }
        }
        keys.sort_unstable();
        assert_eq!(keys, vec![42, 99]);

        // Flat merge with an empty first partial (track_first = false) still skips unmatched slots
        // from subsequent partials.
        let empty = DenseGroups::new(&a, &mem);
        let p1 = make_u16_partial(&[(10, None), (20, Some(3))]);
        let merged = merge_dense_flat(&a, vec![empty, p1], &mut rt).unwrap();
        let mut flat_keys = Vec::new();
        for part in &merged {
            for g in 0..part.len() {
                if part.first.get(g) == Some(&u128::MAX) {
                    continue;
                }
                flat_keys.push(part.u64_key_at(g).flatten().unwrap());
            }
        }
        flat_keys.sort_unstable();
        assert_eq!(flat_keys, vec![20]);
    }
}
