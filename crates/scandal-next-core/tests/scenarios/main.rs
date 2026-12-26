//! Original reference and fault checks independent of the retired worker API.
//! The active device and worker trials are in tests/judge.
mod contracts;
mod random {
    pub(super) struct Rng(pub(super) u64);
    impl Rng {
        pub(super) fn pick(&mut self, n: usize) -> usize {
            self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (self.0 >> 32) as usize % n
        }
    }
}
use scandal_next_core::{Bank, Lack, Teller, Who};


#[test]
fn returned_slots_belong_to_the_oldest_waiting_scans() {
    let mut bank = Bank::new(0, 2);
    let [a, b, c, d] = std::array::from_fn(|_| bank.open());
    let mut wake = Vec::new();
    let fly = |bank: &mut Bank, scan, who| bank.account(scan).fly(0, 0, false, Who(who));
    assert_eq!(fly(&mut bank, a, 0), Ok(0));
    assert_eq!(fly(&mut bank, a, 0), Ok(0));
    for (scan, who) in [(b, 1), (c, 2), (b, 3), (d, 4)] {
        assert_eq!(fly(&mut bank, scan, who), Err(Lack::Slot));
    }
    bank.account(a).landed(&mut wake);
    assert_eq!(wake, [Who(1), Who(3)]);
    assert_eq!(fly(&mut bank, a, 0), Err(Lack::Slot));
    bank.account(a).landed(&mut wake);
    assert_eq!(wake.pop(), Some(Who(2)));
    assert_eq!(fly(&mut bank, c, 2), Ok(0));
    assert_eq!(fly(&mut bank, d, 4), Err(Lack::Slot));
    bank.account(b).end(&mut wake);
    assert_eq!(wake.pop(), Some(Who(4)));
    assert_eq!(fly(&mut bank, d, 4), Ok(0));
    bank.account(c).landed(&mut wake);
    assert_eq!(wake.pop(), Some(Who(0)));
    bank.account(d).landed(&mut wake);
    assert_eq!(bank.taken(), 0);
    bank.audit().unwrap();
}
