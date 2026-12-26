#[test]
fn connection_and_shared_limits_apply_after_first_byte() {
    let mut w = Wire::default();
    w.add(30_000_000,1_000_000,0);
    assert_eq!(w.next(),30_000_000);
    w.advance(w.next());
    assert_eq!(w.next(),40_000_000);
    for i in 1..40 { w.add(30_000_000,1_000_000,i); }
    w.advance(w.next());
    assert_eq!(w.next(),50_000_000);
    assert_eq!(w.advance(w.next()).len(),40);
}

#[test]
fn disk_shares_seven_gb_per_second_and_releases_short_reads_first() {
    let mut w = Wire { disk:true,..Wire::default() };
    w.add(100_000,700_000,0);
    w.add(100_000,350_000,1);
    w.advance(w.next());
    assert_eq!(w.next(),200_000);
    assert_eq!(w.advance(w.next()),[1]);
    assert_eq!(w.next(),250_000);
}

// Between first-byte and completion events every active connection
// receives the same share, subject to the individual connection cap.
#[derive(Default)]
pub struct Wire {
    pub disk: bool,
    now: u64,
    waiting: Vec<(u64,u64,usize)>,
    active: Vec<(f64,usize)>,
}

impl Wire {
    pub fn add(&mut self, first: u64, bytes: u64, id: usize) {
        self.waiting.push((first.max(self.now),bytes,id));
    }

    fn ns_per_byte(&self) -> f64 {
        let n = self.active.len() as f64;
        if self.disk { n/7. } else { (n/2.).max(10.) }
    }

    pub fn next(&self) -> u64 {
        let rate = self.ns_per_byte();
        let finish = self.active.iter().map(|&(b,_)| self.now+(b*rate).ceil() as u64);
        self.waiting.iter().map(|r| r.0).chain(finish).min().unwrap_or(u64::MAX)
    }

    pub fn advance(&mut self, at: u64) -> Vec<usize> {
        let sent = (at-self.now) as f64 / self.ns_per_byte();
        self.now = at;
        let mut done = vec![];
        self.active.retain_mut(|(b,id)| {
            *b -= sent;
            if *b <= 0. { done.push(*id); }
            *b > 0.
        });
        self.waiting.retain(|&(first,b,id)| {
            if first <= at { self.active.push((b as f64,id)); }
            first > at
        });
        done
    }
}
