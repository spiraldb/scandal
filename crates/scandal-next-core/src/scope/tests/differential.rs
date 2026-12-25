//! Compare incremental notifications to a single forward evaluation of the DAG.
use super::*;

fn draw(seed: &mut u64, bound: usize) -> usize {
    *seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
    ((*seed >> 32) as usize) % bound
}

#[test]
fn shuffled_landings_with_duplicate_edges_and_early_failure() {
    for case in 0..2000 {
        let mut seed = case;
        let count = 2+draw(&mut seed,32);
        let mut expected: Vec<Option<u64>> = vec![];
        let mut decls = vec![];
        for i in 0..count {
            let mut s = spec(i as u32);
            let byte = i as u8;
            s.spans.push(span(i as u64));
            let mut answer = Some(u64::from(byte));
            if i != 0 {
                for _ in 0..draw(&mut seed,6) {
                    let parent = draw(&mut seed,i);
                    let required = draw(&mut seed,2) == 0;
                    s.inputs.push(edge(0,parent as u32,required));
                    match expected[parent] {
                        None if required => answer = None,
                        value => answer = answer.map(|a| a.wrapping_mul(3).wrapping_add(value.unwrap_or(1))),
                    }
                }
            }
            if (i+case as usize)%7 == 0 { answer = None; }
            expected.push(answer);
            s.recipe = Arc::new(|x| {
                let mut n = u64::from(x.bytes[0][0]);
                for v in x.values { n = n.wrapping_mul(3).wrapping_add(v.map_or(1,|v| *v.downcast_ref::<u64>().unwrap())); }
                Ok(Step::Ready(Value::new(n),0))
            });
            decls.push(s);
        }
        let specs = std::sync::Mutex::new(Some(decls));
        let seen = std::sync::Mutex::new(vec![false;count]);
        let f = Script(|_: &Region,n,m: &[Made<'_,K>]| match n {
            0 => layout(0,10..50,specs.lock().unwrap().take().unwrap()),
            1 => slots(&(0..count as u32).collect::<Vec<_>>()),
            _ => {
                let mut seen = seen.lock().unwrap();
                for v in m {
                    let i = v.slot as usize;
                    assert!(!std::mem::replace(&mut seen[i],true));
                    let got = v.value.ok().map(|v| *v.downcast_ref::<u64>().unwrap());
                    assert_eq!(got,expected[i],"case {case} slot {i}");
                }
                if seen.iter().all(|b| *b) { close(count as u32-1) } else { Ask::Wait }
            }
        });
        let mut h = Host::start(&f);
        while !h.reads.is_empty() {
            let i = draw(&mut seed,h.reads.len());
            let (span,_,waiter) = h.reads.swap_remove(i);
            let byte = span.bytes.start as u8;
            let result = if (case+span.bytes.start)%7 == 0 { Err(Failure::Format(byte)) }
                else { Ok(Arc::from([byte])) };
            waiter.land(result,&mut h);
            if draw(&mut seed,2) == 0 { h.run(&f); }
        }
        h.run(&f);
        assert_eq!(h.out.len(),1,"case {case}");
        assert_eq!(h.out[0].1.is_ok(),expected[count-1].is_some());
    }
}
