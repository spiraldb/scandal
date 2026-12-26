#[test]
fn generated_contracts() {
    let (start, count) = seeds();
    let mut failures = BTreeMap::new();
    for i in 0..count {
        let seed = start.wrapping_add(i);
        let cases = Trial::catalogue(seed);
        let t = cases[seed as usize % cases.len()];
        assert_eq!(t.check(seed, &t.reference(seed, Plant::Clean)), Ok(()), "{t:?} seed={seed}");
        let result = std::panic::catch_unwind(|| {
            let log = t.present(seed);
            let result = t.check(seed, &log);
            if result.is_err() && count == 1 {
                eprintln!("{t:?} seed={seed} {log:?}");
            }
            result
        });
        let error = match result {
            Ok(Ok(())) => continue,
            Ok(Err(reason)) => reason.to_string(),
            Err(payload) => {
                let msg = payload.downcast_ref::<String>().map(String::as_str)
                    .or_else(|| payload.downcast_ref::<&str>().copied()).unwrap_or("panic");
                msg.lines().next().unwrap_or("panic").to_owned()
            }
        };
        let entry = failures.entry((format!("{t:?}"), error)).or_insert((0, seed));
        entry.0 += 1;
    }
    let total: u64 = failures.values().map(|&(count, _)| count).sum();
    assert!(failures.is_empty(), "{total}/{count} failed (count, first SCENARIO_SEED) {failures:?}");
}

#[test]
fn value_orders() {
    for seed in [0, 1] {
        for t in [Join(105), Dictionary(105)] {
            assert_eq!(t.check(seed, &t.present(seed)), Ok(()), "{t:?} seed={seed}");
        }
    }
    for t in Trial::catalogue(0) {
        if matches!(t, Repeat(_) | Page(_) | Shrink(_)) {
            t.all_orders(0);
        }
    }
}
