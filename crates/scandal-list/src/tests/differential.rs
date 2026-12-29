use super::*;

struct Random(u64);

impl Random {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1);
        (self.0 >> 32) % n
    }
}

fn expand(rows: &RowSet) -> Vec<u64> {
    rows.to_runs_vec().into_iter().flatten().collect()
}

fn distinct(mut ids: Vec<u64>) -> Vec<u64> {
    ids.sort_unstable();
    ids.dedup();
    ids
}

fn output<T: Copy + TryInto<u64>>(result: &Resolved<'_, T>) -> Vec<(u64, u64)> {
    let rows = expand(result.rows());
    let mut pairs = Vec::new();
    let mut offsets = vec![0];
    let mut stream = result.unnest(Policy::Drop, false);
    for list in result.lists() {
        for i in list.elements() {
            assert_eq!(stream.next(), Some((list.parent, Some(i))));
            pairs.push((list.parent, rows[i as usize]));
        }
        offsets.push(pairs.len() as u64);
    }
    assert_eq!(stream.next(), None);
    assert_eq!(result.new_offsets().unwrap(), offsets);
    assert_eq!(distinct(pairs.iter().map(|p| p.1).collect()), rows);
    pairs
}

#[test]
fn skewed_offsets_and_overlapping_views() -> Result<(), Error> {
    for seed in 1..=10 {
        let mut rng = Random(seed);
        let mut offsets = vec![7i64];
        let mut starts = Vec::new();
        let mut sizes = Vec::new();
        let mut valid = Vec::new();
        let huge = rng.below(1200);
        for i in 0..1200 {
            let n = if i == huge {
                10_000
            } else if rng.below(5) == 0 {
                rng.below(30)
            } else {
                0
            };
            offsets.push(offsets.last().unwrap() + n as i64);
            starts.push(rng.below(500) as i32);
            sizes.push(n as i32);
            valid.push(i == huge || rng.below(7) != 0);
        }
        for rate in RATES {
            let ids: Vec<_> = (0..1200)
                .filter(|_| rng.below(1000) < rate as u64)
                .collect();
            let parents = RowSet::from_indices(ids.clone()).unwrap();
            let expected = distinct(ids.iter().flat_map(|&i| [i, i + 1]).collect());
            assert_eq!(expand(&boundaries(&parents)?), expected);
            let packed: Vec<_> = expected.iter().map(|&i| offsets[i as usize]).collect();
            let gather = |v: &[i32]| ids.iter().map(|&i| v[i as usize]).collect::<Vec<_>>();
            for views in [false, true] {
                let oracle: Vec<_> = ids
                    .iter()
                    .map(|&id| {
                        let i = id as usize;
                        let start = if views {
                            starts[i] as u64
                        } else {
                            offsets[i] as u64
                        };
                        valid[i].then(|| (start..start + sizes[i] as u64).collect::<Vec<_>>())
                    })
                    .collect();
                if views {
                    verify(
                        Mapping::Views {
                            offsets: &starts,
                            sizes: &sizes,
                        },
                        Mapping::Views {
                            offsets: &gather(&starts),
                            sizes: &gather(&sizes),
                        },
                        &parents,
                        &valid,
                        &oracle,
                        &mut rng,
                    )?;
                } else {
                    verify(
                        Mapping::Offsets(&offsets),
                        Mapping::Offsets(&packed),
                        &parents,
                        &valid,
                        &oracle,
                        &mut rng,
                    )?;
                }
            }
        }
    }
    Ok(())
}

fn verify<T: Copy + Eq + TryInto<u64>>(
    full: Mapping<'_, T>,
    packed: Mapping<'_, T>,
    parents: &RowSet,
    valid: &[bool],
    oracle: &[Option<Vec<u64>>],
    rng: &mut Random,
) -> Result<(), Error> {
    let ids = expand(parents);
    let validity: Vec<_> = ids.iter().map(|&i| valid[i as usize]).collect();
    let resolve = || packed.resolve_packed(parents, Some(&validity), 30_000);
    let map = resolve()?;
    check(&map, oracle, |_| true)?;
    assert_eq!(
        output(&map),
        output(&full.resolve(parents, Some(valid), 30_000)?)
    );
    for ((&id, expected), actual) in ids.iter().zip(oracle).zip(map.lists()) {
        assert_eq!(actual.parent, id);
        assert_eq!(is_null(Some(valid), id as usize)?, expected.is_none());
        let list = full.list(id as usize, Some(valid), 30_000)?;
        assert_eq!(list.length(), expected.as_ref().map(|v| v.len() as u64));
        for n in [0, rng.below(15), list.length().unwrap_or(0), u64::MAX] {
            assert_eq!(
                list.index(n),
                expected.as_ref().and_then(|v| v.get(n as usize).copied())
            );
        }
    }

    let rows = expand(map.rows());
    let all = output(&map);
    let limit = rng.below(all.len() as u64 + 1);
    assert_eq!(output(&map.first(limit)), all[..limit as usize]);
    // A hidden range can overlap a surviving view. Padding counts
    // against the limit even when no physical row has been selected.
    let hidden =
        RowSet::from_indices(ids.iter().copied().filter(|id| id % 7 == 1).collect()).unwrap();
    let masked = map.mask_parents(&hidden);
    let policy = Policy::PreserveNullsAndEmpty;
    let prefix = masked.prefix(limit, policy, true);
    let children = expand(prefix.rows());
    let got = prefix
        .unnest(policy, true)
        .map(|(p, i)| (p, i.map(|i| children[i as usize])))
        .collect::<Vec<_>>();
    let mut want = vec![];
    for (&id, list) in ids.iter().zip(oracle) {
        if !hidden.contains(id)
            && let Some(values) = list
            && !values.is_empty()
        {
            want.extend(values.iter().map(|&i| (id, Some(i))));
        } else {
            want.push((id, None));
        }
    }
    want.truncate(limit as usize);
    assert_eq!(got, want);
    let max_gap = rng.below(20);
    let (merged, extra) = coalesce(map.rows(), max_gap);
    let mut expected = rows.clone();
    for pair in rows.windows(2) {
        if pair[1] - pair[0] <= max_gap + 1 {
            expected.extend(pair[0] + 1..pair[1]);
        }
    }
    assert_eq!(extra as usize, expected.len() - rows.len());
    assert_eq!(expand(&merged), distinct(expected));

    for rate in RATES {
        let kept: Vec<_> = rows
            .iter()
            .copied()
            .filter(|_| rng.below(1000) < rate as u64)
            .collect();
        let keep = |i: &u64| kept.binary_search(i).is_ok();
        // Only witnesses are known. The rest remain unexamined, even
        // when the filter happens to leave no survivors.
        let facts = Facts::new(
            (0u64..)
                .zip(&rows)
                .filter(|(_, x)| keep(x))
                .map(|(i, _)| (i..i + 1, Truth::TRUE)),
        )?;
        for (list, original) in map.lists().zip(oracle) {
            let expected = match original {
                None => Truth::NULL,
                Some(v) if v.is_empty() => Truth::FALSE,
                Some(v) if v.iter().any(keep) => Truth::TRUE,
                Some(_) => Truth::UNKNOWN,
            };
            assert_eq!(facts.lift(&list, Quantifier::Any), expected);
        }
        let survivors = RowSet::from_indices(kept.clone()).unwrap();
        let filtered = resolve()?.retain(&survivors);
        let expected: Vec<_> = ids
            .iter()
            .zip(oracle)
            .flat_map(|(&id, list)| {
                list.iter()
                    .flatten()
                    .copied()
                    .filter(keep)
                    .map(move |x| (id, x))
            })
            .collect();
        assert_eq!(output(&filtered), expected);
        assert_eq!(
            output(&resolve()?.filter(&Mask::from_iter(rows.iter().map(keep)))?),
            expected
        );
        let at = rng.below(1201);
        let [left, right] = filtered.cut(at);
        for (side, before) in [(&left, true), (&right, false)] {
            let part = expected
                .iter()
                .copied()
                .filter(|p| (p.0 < at) == before)
                .collect::<Vec<_>>();
            assert_eq!(output(side), part);
            assert_eq!(
                side.lists().count(),
                ids.iter().filter(|&&id| (id < at) == before).count()
            );
        }
        let n = rng.below(expected.len() as u64 + 2);
        assert_eq!(
            output(&filtered.first(n)),
            expected[..expected.len().min(n as usize)]
        );
    }
    Ok(())
}

// Enumerate the Cartesian product of exact SQL assignments, independently of
// the run coverage rule used in the kernel.
fn brute(values: &[Truth], any: bool) -> Truth {
    let mut result = None;
    for mut assignment in 0..3usize.pow(values.len() as u32) {
        let mut null = false;
        let mut witness = false;
        let mut possible = true;
        for &set in values {
            let x = [Truth::TRUE, Truth::FALSE, Truth::NULL][assignment % 3];
            assignment /= 3;
            possible &= set.allows(x);
            null |= x == Truth::NULL;
            witness |= x == if any { Truth::TRUE } else { Truth::FALSE };
        }
        if possible {
            let value = if !witness && null {
                Truth::NULL
            } else if witness == any {
                Truth::TRUE
            } else {
                Truth::FALSE
            };
            result = Some(result.map_or(value, |r| r | value));
        }
    }
    result.unwrap()
}

#[test]
fn every_set_of_outcomes_through_four_elements() -> Result<(), Error> {
    let (t, f, n) = (Truth::TRUE, Truth::FALSE, Truth::NULL);
    let choices = [t, f, n, t | f, t | n, f | n, Truth::UNKNOWN];
    for len in 0..=4 {
        let offsets = [10, 10 + len];
        for mut pattern in 0..7usize.pow(len) {
            let values: Vec<_> = (0..len)
                .map(|_| {
                    let v = choices[pattern % 7];
                    pattern /= 7;
                    v
                })
                .collect();
            let facts = Facts::new(
                (10u64..)
                    .zip(&values)
                    .filter(|&(_, &v)| v != Truth::UNKNOWN)
                    .map(|(i, &v)| (i..i + 1, v)),
            )?;
            let list = Mapping::Offsets(&offsets).list(0, None, 14)?;
            let negated: Vec<_> = values.iter().map(|&v| !v).collect();
            for (q, any) in [(Quantifier::Any, true), (Quantifier::All, false)] {
                let result = facts.lift(&list, q);
                assert_eq!(result, brute(&values, any));
                assert_eq!(!result, brute(&negated, !any));
                let null = Mapping::Offsets(&offsets).list(0, Some(&[false]), 14)?;
                assert_eq!(facts.lift(&null, q), n);
            }
        }
    }
    Ok(())
}
