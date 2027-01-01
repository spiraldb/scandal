#![allow(
    clippy::tests_outside_test_module,
    reason = "Integration tests share a source file with the reader checks."
)]

use scandal::audit;
use scandal::plan::Span;
use scandal::session::new_scan_session;
use tutorial_file_format::Layout::Paged;
use vortex_error::VortexResult;
use vortex_expr::{col, gt_eq, lit};

#[path = "../../../crates/scandal/tests/support/shares.rs"]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::cast_possible_truncation,
    clippy::clone_on_ref_ptr,
    clippy::panic,
    reason = "The shared test oracle uses bounded fixtures and asserts success."
)]
mod shares;

#[test]
fn selections_match_source_rows() -> VortexResult<()> {
    let data = Paged.sample()?;
    let session = new_scan_session();
    let tail = Span::trailer(0, data.len() as u64);
    let rows = audit::file(Paged.open_file(tail, &session), &data, &session)?;
    assert_eq!(rows.len(), 80_000);

    let source = (0..80_000usize).map(|id| {
        let status = if id == 40_500 {
            "refunded"
        } else {
            ["paid", "shipped", "pending"][(id % 20_000) % 3]
        };
        (id as u64, vec![(id as i64).into(), status.into()])
    });
    shares::check(
        || Paged.plan(data.len() as u64, &session),
        &shares::file(&data),
        &session,
        "id",
        &[0, 1],
        source,
    );
    Ok(())
}

#[test]
fn pruning_saves_reads_and_decoding() -> VortexResult<()> {
    let data = Paged.sample()?;
    let (_, full) = Paged.scan(&data, "full scan", None)?;
    let filter = gt_eq(col("id"), lit(65_000i64));
    let (rows, filtered) = Paged.scan(&data, "high ids", Some(filter))?;
    assert_eq!(rows, 15_000);
    assert_eq!(filtered.zones_stats, 3);
    assert_eq!(filtered.values_tested, 20_000);
    assert!(filtered.reads < full.reads);
    assert!(filtered.bytes_read < full.bytes_read);
    assert!(filtered.pages_decoded < full.pages_decoded);
    Ok(())
}

#[test]
fn truncation_fails_and_footer_corruption_never_panics() -> Result<(), Box<dyn std::error::Error>> {
    let mut data = Paged.sample()?;
    let session = new_scan_session();
    let read = |bytes: &[u8]| {
        let tail = Span::trailer(0, bytes.len() as u64);
        audit::file(Paged.open_file(tail, &session), bytes, &session)
    };
    let trailer = data.len() - 8;
    let size = u32::from_le_bytes(data[trailer..trailer + 4].try_into()?) as usize;
    let footer = trailer - size;
    for len in (0..16)
        .chain((16..footer).step_by(4096))
        .chain(footer..data.len())
    {
        assert!(read(&data[..len]).is_err(), "truncated to {len}");
    }
    for index in footer..data.len() {
        data[index] ^= 0xff;
        let _ = read(&data);
        data[index] ^= 0xff;
    }
    Ok(())
}
