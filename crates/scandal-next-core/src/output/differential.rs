//! Arbitrary packets vs a row-at-a-time host. Make cuts visible both
//! before and after returns. An early end must forget every later error.
use super::*;

#[test]
fn twenty_thousand_schedules() {
    for seed in 1..=20_000u64 {
        let mut x = seed;
        let mut rand = || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        };
        let ordered = rand() & 1 == 0;
        let limit = (rand() & 1 == 0).then(|| 1 + rand()%24);
        let (o,r) = Out::open(0..48,ordered,limit);
        let mut p = o.packet();
        let mut regions = vec![r.unwrap()];
        for _ in 0..25 {
            let i = rand() as usize % regions.len();
            let rows = regions[i].range();
            if rows.end-rows.start <= 1 { continue; }
            let at = rows.start+1+rand()%(rows.end-rows.start-1);
            let (a,b) = regions.swap_remove(i).split(at,&mut p).unwrap();
            regions.extend([a,b]);
            if rand()%4 == 0 { p.flush(); }
        }
        let bound = if limit.is_some() { Mask(u64::MAX) } else { Mask(rand()) };
        if limit.is_none() { o.tighten(bound); }
        let mut expected = vec![];
        let mut q = o.packet();
        while !regions.is_empty() {
            let i = rand() as usize % regions.len();
            let r = regions.swap_remove(i);
            let range = r.range();
            let rows = Mask(rand()).clip(&range);
            let at = range.start;
            let result = match rand()%13 {
                0 => { r.fail(Failure::Format(at as u8), &mut q); Err(at as u8) }
                1 => { r.finish(rows,None,&mut q); Ok(Mask(0)) }
                _ => { r.finish(rows,Some(Value::new(at)),&mut q); Ok(rows.and(&bound)) }
            };
            if bound.meets(&range) { expected.push((at,result)); }
            if rand()%4 == 0 { q.flush(); }
            if rand()%7 == 0 { p.flush(); }
        }
        drop((q,p));
        if ordered { expected.sort_by_key(|&(a,_)| a); }
        let mut left = limit.unwrap_or(u64::MAX);
        let mut want = vec![];
        for (at,result) in expected {
            match result {
                Err(e) => { want.push(Err(e)); break; }
                Ok(mask) if mask.0 != 0 => {
                    let rows = mask.first(left);
                    want.push(Ok((at,rows)));
                    left -= rows.count();
                    if left == 0 { break; }
                }
                _ => {}
            }
        }
        let mut got = vec![];
        while let Some(item) = o.next() {
            got.push(match item {
                Ok(batch) => Ok((*batch.value.downcast_ref::<u64>().unwrap(),batch.rows)),
                Err(Failure::Format(e)) => Err(e),
                Err(e) => panic!("{seed}: {e:?}"),
            });
        }
        assert_eq!(got,want,"seed {seed}");
        assert!(o.ended() && o.head().is_none() && o.ready() == 0,"seed {seed}");
    }
}
