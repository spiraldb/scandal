//! Run the same population against every fault. Only the intended witness counts.
use super::{Cause, ErrorAt, Plant, Reference, RetryOn, Trial::{self, *}, When};

#[test]
fn wrong_cores() {
    for (fault, witness) in [
        (Plant::LostWake, Join(105)), (Plant::WrongKey, Collision),
        (Plant::DoubleClose, Close(true)), (Plant::Leak, FailedCharge),
        (Plant::FatalAdvice, Failure(ErrorAt::Optional)), (Plant::IgnoreAsker, Retry(RetryOn::NewAsker)),
        (Plant::StaleDeletes, Shrink(Cause::Deletes)), (Plant::LostHandle, Page(When::After)),
        (Plant::LateError, Failure(ErrorAt::BeyondLimit)), (Plant::EarlyJoin, JoinTiming(0)),
        (Plant::PrivatePage, Twice), (Plant::PrivateCell, Unaided), (Plant::Identity, Equal),
        (Plant::Idle, Stuck), (Plant::Debt, Big),
    ] {
        let mut first = None;
        for seed in 0..20_000 {
            let t = Trial::generated(seed);
            if let Err(reason) = t.check(seed, &t.run::<Reference>(seed, t.workers(seed), fault, None))
                && (t == witness || matches!((t, witness), (JoinTiming(_), JoinTiming(_)))) {
                first.get_or_insert((seed, t, reason));
            }
        }
        assert!(first.is_some(), "{fault:?} survived {witness:?}");
        eprintln!("{fault:?} caught at {first:?}");
    }
}
