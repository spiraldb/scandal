mod world;
use world::*;
use scandal_next_core::stage::Role;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

#[test]
fn continuing_explorer_stops_at_high_and_issues_one_packet_per_claim() {
    for (move_ns, expected) in [(0,2), (1_000,3)] {
        let plan = (1..=4).map(|i| {
            let inputs = [Bytes(span(i*2)),Bytes(span(i*2+1))];
            Plan::batch(i as u64,Cell::new(inputs, |_| ready(1)))
        }).reduce(Plan::pair).unwrap();
        let config = Config { workers: 2, move_ns, ..Config::default() };
        let scan = Scan::configured(plan,budget(64,8),None,true,config);
        let mut worker = Worker::new(0);
        let mut disk = Disk::default();
        for i in 0..3+expected {
            assert_eq!(scan.turn(&mut worker,0,&mut disk),Turned::Did);
            assert_eq!(worker.role(),Some(Role::Explore),"{move_ns} turn {i}");
        }
        assert_eq!(scan.turn(&mut worker,0,&mut disk),Turned::Did);
        assert_eq!(worker.role(),Some(Role::Io));
        assert_eq!(disk.issued,[span(2),span(3)]);
    }
}

#[test]
fn cuts_respect_cost_stock_and_the_shared_opener() {
    for (busy,ns,parts) in [(false,1_000_000,1), (true,2_000_000,1), (false,2_000_000,2)] {
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let opener = Cell::new([Bytes(span(1))], move |_| {
            count.fetch_add(1,Relaxed);
            ready(99)
        });
        let parts_run = Arc::new(AtomicUsize::new(0));
        let decoded = parts_run.clone();
        let decode = Cell::new([Required(opener.clone())], move |args| {
            assert_eq!(args.values[0].unwrap().downcast_ref::<u64>(),Some(&99));
            decoded.fetch_add(1,Relaxed);
            ready(args.rows.end)
        });
        let piece = Plan::piece(100,decode,ns,vec![60]).holding(opener);
        let plan = if busy {
            Plan::pair(Plan::pair(Plan::batch(1,value(1,0)),Plan::batch(2,value(2,0))),piece)
        } else { piece };
        let config = Config { workers: 2, move_ns: 1_000, ..Config::default() };
        let scan = Scan::configured(plan,budget(16,2),None,true,config);
        let mut worker = Worker::new(0);
        let mut disk = Disk::default();
        let mut batches = vec![];
        for _ in 0..64 {
            let before = parts_run.load(Relaxed);
            let turn = scan.turn(&mut worker,0,&mut disk);
            assert!(parts_run.load(Relaxed)-before <= 1, "both halves ran in the same turn");
            if let Some(r) = disk.air.pop_front() { scan.land(r,Ok(Arc::from([0;8])),0); }
            while let Some(b) = scan.next() { batches.push(b.unwrap().at); }
            if turn == Turned::Done { break; }
        }
        assert_eq!(disk.issued,[span(1)]);
        assert_eq!(calls.load(Relaxed),1);
        assert_eq!(batches, if busy { vec![0,1,2] } else if parts == 1 { vec![0] } else { vec![0,60] });
    }
}
