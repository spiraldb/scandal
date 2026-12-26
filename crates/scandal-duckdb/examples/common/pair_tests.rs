use super::*;

fn sample(cpu: u64, wall: u64) -> Sample {
    Sample { cpu, wall, ..Sample::default() }
}

#[test]
fn counts_do_not_repeat_or_time() {
    let mut pass = Pairs::new(false);
    assert_eq!(pass.order(), [0, 1, 2]);
    assert!(!pass.record([sample(0, 0); 3]));
}

#[test]
fn only_engine_differences_outside_band_repeat_and_order_changes() {
    let mut pass = Pairs::new(true);
    let a = sample(100, 500_000_000);
    assert!(pass.record([a; 3])); // warmup
    assert!(!pass.record([sample(500, 20), a, sample(95, 525_000_000)]));
    for diff in [sample(106, 500_000_000), sample(100, 470_000_000)] {
        let mut pass = Pairs::new(true);
        pass.record([a; 3]);
        let first = pass.order();
        assert!(pass.record([a, a, diff]));
        assert_ne!(first, pass.order());
        for i in 2..=5 {
            assert_eq!(pass.record([a; 3]), i < 5);
        }
    }
}

#[test]
fn both_switch_arms_select_current_reader() {
    assert_eq!(reader(0, "df", "new"), "df");
    assert_eq!(reader(1, "df", "new"), "new");
    assert_eq!(reader(2, "df", "new"), "new");
    assert_eq!(reader(2, "read", "next"), "next");
}

#[test]
fn retest_balances_positions_and_amortizes_short_queries() {
    let mut pass = Pairs::new(true);
    let quick = sample(1_000_000, 10_000_000);
    pass.record([quick; 3]);
    pass.record([quick, quick, sample(2_000_000, 10_000_000)]);
    let mut balance = 0;
    let mut observations = 0;
    loop {
        balance += if pass.order()[0] == 1 { 1 } else { -1 };
        observations += 1;
        if !pass.record([quick; 3]) { break; }
    }
    assert_eq!(balance, 0);
    assert!(observations > 4);
}

#[test]
fn confirmation_uses_a_full_sample_even_if_the_first_pair_matches() {
    let mut pass = Pairs::confirmation();
    let same = [sample(100, 100_000_000); 3];
    assert!(pass.record(same));
    assert!(pass.record(same));
    let mut n = 1;
    while pass.record(same) { n += 1; }
    assert_eq!(n, 40);
}
