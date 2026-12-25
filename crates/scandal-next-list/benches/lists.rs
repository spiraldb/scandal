use divan::{Bencher, black_box, counter::ItemsCount};
use scandal_next_list::{Mapping, RowSet};
use vortex_mask::Mask;

fn main() {
    divan::main();
}

#[divan::bench(args = [0, 1, 500, 999, 1000])]
fn offsets(bencher: Bencher, per_mille: usize) {
    let offsets: Vec<_> = (1..=100_001i32).map(|i| i * 4).collect();
    let parents = RowSet::from_indices((0..100_000)
        .filter(|i| i * 613 % 1000 < per_mille as u64)
        .collect()).unwrap();
    bencher.counter(ItemsCount::new(parents.len())).bench(|| {
        Mapping::Offsets(black_box(&offsets)).resolve(&parents, None, 400_004).unwrap()
    });
}

#[divan::bench(args = [false, true])]
fn overlapping_views(bencher: Bencher, filtered: bool) {
    let starts: Vec<_> = (0..100_000i64).map(|i| i * 613 % 100_000).collect();
    let sizes = vec![4; starts.len()];
    let parents = RowSet::from_range(0..100_000);
    let mask = Mask::from_iter((0..100_003).map(|i| i % 2 == 0));
    bencher.counter(ItemsCount::new(parents.len())).bench(|| {
        let views = Mapping::Views { offsets: black_box(&starts), sizes: &sizes };
        let result = views.resolve(&parents, None, 100_003).unwrap();
        if filtered { result.filter(&mask).unwrap() } else { result }
    });
}
