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

#[test]
fn ending_a_scan_does_not_give_its_flight_to_a_peer() {
    for (memory, slots, shortage) in [(8, 2, Lack::Memory), (16, 1, Lack::Slot)] {
        let mut bank = Bank::new(memory, slots);
        let (first, peer) = (bank.open(), bank.open());
        let mut wake = vec![];
        assert_eq!(bank.account(first).fly(8, 0, false, Who(0)), Ok(8));
        let request = |bank: &mut Bank| bank.account(peer).fly(8, 0, false, Who(1));
        assert_eq!(request(&mut bank), Err(shortage));
        bank.account(first).end(&mut wake);
        assert_eq!(request(&mut bank), Err(shortage));
        assert!(wake.is_empty());
        bank.account(first).landed(&mut wake);
        bank.give(8, &mut wake);
        assert_eq!(wake, [Who(1)]);
        assert_eq!(request(&mut bank), Ok(8));
        bank.account(peer).landed(&mut wake);
        bank.give(8, &mut wake);
        assert_eq!((bank.drawn(), bank.taken()), (0, 0));
        bank.audit().unwrap();
    }
}
