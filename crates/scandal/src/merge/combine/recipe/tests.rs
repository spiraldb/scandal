use super::{MergeRecipe, Step};

#[test]
fn compact_limits_and_promotion_preserve_span_positions() {
    let mut recipe = MergeRecipe::default();
    recipe.push_span(256, 0);
    recipe.push_span(255, 0x00ff_fffe);
    recipe.push_span(255, 1);
    recipe.push_span(255, 1);
    assert_eq!(
        recipe.compact_spans().map(Iterator::collect::<Vec<_>>),
        Some(vec![(255, 0x00ff_ffff), (255, 1)])
    );
    recipe.push_span(256, 1);
    recipe.push_span(256, 2);
    assert!(recipe.compact_spans().is_none());
    let mut spans = Vec::new();
    recipe.visit(&mut [0; 257], |step| {
        if let Step::Span { stream, start, len } = step {
            spans.push((stream, start, len));
        }
    });
    assert_eq!(
        spans,
        [(255, 0, 0x00ff_ffff), (255, 0x00ff_ffff, 1), (256, 0, 3)]
    );
    assert_eq!(recipe.out_len(), 0x0100_0003);
}

#[test]
fn combined_rows_advance_all_streams_even_when_only_latest_is_read() {
    let mut recipe = MergeRecipe::default();
    recipe.push_span(0, 2);
    recipe.push_combined(&[(0, 2), (0, 3), (1, 0)]);
    recipe.push_span(0, 1);
    recipe.push_combined(&[(1, 1), (0, 5)]);
    recipe.push_span(1, 2);
    let mut output = Vec::new();
    recipe.visit(&mut [0; 2], |step| match step {
        Step::Span { stream, start, len } => {
            output.extend((start..start + len).map(|p| (stream, p)))
        }
        Step::Combined(group) => output.extend(group.rows().next_back()),
    });
    assert_eq!(
        output,
        [(0, 0), (0, 1), (1, 0), (0, 4), (0, 5), (1, 2), (1, 3)]
    );
    assert_eq!(output.len(), recipe.out_len());
}
