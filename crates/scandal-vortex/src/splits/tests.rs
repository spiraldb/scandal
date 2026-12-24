use scandal::kernel::morsel::DEFAULT_WORKERS;

use super::{
    ChunkSplits, DEFAULT_CHUNK_ROWS, DEFAULT_MAX_MORSEL_ROWS, DEFAULT_MIN_MORSEL_ROWS, Expansion,
};

#[test]
fn nested_windows_preserve_shared_cuts_and_pruned_gaps() -> Result<(), ()> {
    for fanout in [1, 8, 64, 256] {
        let mut expansion = Expansion::default();
        expansion.list(100_000, 100_000 * fanout);
        let children = [100, 500].map(|end| ChunkSplits {
            boundaries: vec![end, 20_000, 100_000],
            soft: Vec::new(),
        });
        let chunks = ChunkSplits::combine(Vec::from(children), 0, 100_000)
            .windows(100_000, expansion, None, None, 4);
        assert!(chunks.iter().any(|chunk| chunk.end == 20_000));
        let runs = vec![501..29_999, 39_000..99_999];
        let refined = ChunkSplits::pruned(runs.clone(), 90_497, None, true, None, |_| {
            Ok::<_, ()>(chunks)
        })?;
        assert!(refined.into_iter().flatten().eq(runs.into_iter().flatten()));
    }
    Ok(())
}

#[test]
fn single_file_scales_workers_while_multi_file_preserves_natural_chunks() {
    let two_chunks = || ChunkSplits {
        boundaries: vec![500_000, 1_000_000],
        soft: Vec::new(),
    };
    let single_file = two_chunks().windows(1_000_000, Expansion::default(), None, None, 8);
    assert!(
        single_file.len() >= 16,
        "single-file table with 8 workers should split for parallelism, got {}",
        single_file.len()
    );
    let multi_file = two_chunks().windows(
        1_000_000,
        Expansion::default(),
        None,
        None,
        8usize.div_ceil(100),
    );
    assert_eq!(multi_file, vec![0..500_000, 500_000..1_000_000]);
}

#[test]
fn combine_preserves_unshared_physical_boundaries_and_keeps_only_child_soft_cuts() {
    let col_a = ChunkSplits {
        boundaries: vec![16_384, 32_768],
        soft: Vec::new(),
    };
    let col_b = ChunkSplits {
        boundaries: vec![15_000, 16_384, 18_000, 32_768],
        soft: vec![15_000, 16_384], // 16_384 is hard in col_a, 15_000 stays soft, 18_000 is hard
    };
    let combined = ChunkSplits::combine(vec![col_a, col_b], 0, 32_768);
    assert_eq!(combined.boundaries, vec![15_000, 16_384, 18_000, 32_768]);
    assert_eq!(combined.soft, vec![15_000]);

    let windows = combined.windows(32_768, Expansion::default(), None, None, 1);
    assert_eq!(windows, vec![0..16_384, 16_384..18_000, 18_000..32_768]);
}

fn physical(boundaries: Vec<u64>) -> ChunkSplits {
    ChunkSplits {
        boundaries,
        soft: Vec::new(),
    }
}

#[test]
fn capped_chunks_preserve_short_tails_and_align_new_cuts() {
    let cap = DEFAULT_MAX_MORSEL_ROWS;
    let chunks = |rows: u64| {
        let ends = (131_072..rows).step_by(131_072).chain([rows]).collect();
        physical(ends)
    };
    assert_eq!(
        chunks(131_072).windows(131_072, Expansion::default(), None, Some(cap), 1),
        [0..65_536, 65_536..131_072]
    );
    for (rows, count) in [(800_000, 13), (1_500_000, 23), (6_001_215, 92)] {
        let windows = chunks(rows).windows(rows, Expansion::default(), None, Some(cap), 1);
        assert_eq!(windows.len(), count);
        let mut next = 0;
        for window in windows {
            assert_eq!(window.start, next);
            assert_eq!(window.start % DEFAULT_MIN_MORSEL_ROWS, 0);
            assert!((1..=cap).contains(&(window.end - window.start)));
            next = window.end;
        }
        assert_eq!(next, rows);
    }
    let natural = chunks(800_000).windows(800_000, Expansion::default(), None, None, 1);
    assert_eq!(natural.len(), 7);
    assert_eq!(natural.last(), Some(&(786_432..800_000)));
    let scaled = chunks(800_000).windows(800_000, Expansion::default(), None, Some(22_222), 1);
    assert!(scaled.len() >= 36);
    assert!(scaled.iter().all(|w| w.end - w.start <= 22_222));
}

#[test]
fn worker_subdivision_aligns_interior_cuts_even_with_a_partial_final_zone() {
    for (ends, workers, minimum) in [
        (vec![262_144, 524_288], 16, 4),
        (vec![1_000_000], 8, 2),
        (vec![1_000_000], 16, 2),
    ] {
        let rows = *ends.last().unwrap();
        let windows = physical(ends).windows(rows, Expansion::default(), None, None, workers);
        assert!(windows.len() >= minimum);
        let mut next = 0;
        for window in windows {
            assert_eq!(window.start, next);
            assert!(!window.is_empty());
            assert_eq!(window.start % DEFAULT_MIN_MORSEL_ROWS, 0);
            next = window.end;
        }
        assert_eq!(next, rows);
    }
}

#[test]
fn natural_chunks_survive_small_tables_and_intermediate_worker_counts() {
    let small = physical(vec![65_536, 100_000]).windows(
        100_000,
        Expansion::default(),
        Some(DEFAULT_CHUNK_ROWS),
        None,
        DEFAULT_WORKERS,
    );
    assert_eq!(small, [0..65_536, 65_536..100_000]);
    let ends: Vec<_> = (1..=23).map(|i| i * 65_536).collect();
    let windows = physical(ends.clone()).windows(
        23 * 65_536,
        Expansion::default(),
        None,
        None,
        DEFAULT_WORKERS,
    );
    assert!(windows.iter().map(|w| w.end).eq(ends));

    let mut expansion = Expansion::default();
    expansion.list(128, 512);
    let fine = physical(vec![128]).windows(128, expansion, Some(64), None, 1);
    assert_eq!(fine, [0..64, 64..128]);
}

#[test]
fn staggered_and_duplicate_physical_cuts_are_independent_of_sibling_order() {
    let a = vec![65_536, 131_072];
    let b = vec![65_000, 128_000, 131_072];
    for (first, second) in [(&a, &b), (&b, &a)] {
        let columns = vec![
            physical(first.clone()),
            physical(second.clone()),
            physical(second.clone()),
        ];
        let windows = ChunkSplits::combine(columns, 0, 131_072).windows(
            131_072,
            Expansion::default(),
            None,
            None,
            1,
        );
        assert_eq!(
            windows,
            [0..65_000, 65_000..65_536, 65_536..128_000, 128_000..131_072]
        );
    }
    let small = || physical(vec![4_096, 8_192]);
    let windows = ChunkSplits::combine(vec![small(), small()], 0, 8_192).windows(
        8_192,
        Expansion::default(),
        None,
        None,
        1,
    );
    assert_eq!(windows, [0..4_096, 4_096..8_192]);
}

#[test]
fn pruning_respects_file_relative_key_cuts_and_skips_unneeded_discovery() -> Result<(), ()> {
    let runs = vec![5..29, 35..39];
    let ordered = ChunkSplits::pruned(runs.clone(), 28, Some(8), true, Some(5), |_| Err(()))?;
    assert_eq!(ordered, [5..8, 8..16, 16..24, 24..29, 35..39]);
    let small = ChunkSplits::pruned(runs.clone(), 28, None, false, Some(5), |_| Err(()))?;
    assert_eq!(small, runs);
    let clipped = ChunkSplits::pruned(runs, 28, None, true, Some(5), |target| {
        assert_eq!(target, None);
        Ok::<_, ()>(vec![0..12, 12..36, 36..44])
    })?;
    assert_eq!(clipped, [5..12, 12..29, 35..36, 36..39]);
    Ok(())
}
