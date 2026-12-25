//! Every mutant gets the same seeds, even after its first rejection.
use super::{Plant, Trial};

#[test]
fn wrong_cores() {
    let mut survivors = vec![];
    for fault in [
        Plant::LostWake, Plant::WrongKey, Plant::DoubleClose, Plant::Leak, Plant::FatalAdvice,
        Plant::IgnoreAsker, Plant::StaleDeletes, Plant::LostHandle, Plant::LateError, Plant::EarlyJoin,
    ] {
        let mut first = None;
        for seed in 0..20_000 {
            let t = Trial::generated(seed);
            if let Err(reason) = t.check(seed, &t.reference(seed, fault)) {
                first.get_or_insert((seed, t, reason));
            }
        }
        if let Some(example) = first {
            eprintln!("{fault:?} caught at {example:?}");
        } else {
            survivors.push(fault);
        }
    }
    assert!(survivors.is_empty(), "survived 20000 seeds: {survivors:?}");
}
