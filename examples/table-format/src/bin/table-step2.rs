//! See ../step2.rs for how the day bounds rule out an entire file.

use tutorial_table_format::{Exact, Orders, VortexResult, col, eq, lit, scan};

fn main() -> VortexResult<()> {
    let dir = Orders::Bounds.write()?;
    println!("=== filter day = 20260314 ===");
    let answer = scan(dir.path(), Some(eq(col("day"), lit(20260314_i64))))?;
    answer.print();
    assert_eq!(answer.count, Some(Exact(6)));
    assert_eq!(answer.files(), ["manifest.json", "part-1.parquet"]);
    assert_eq!(
        answer.rows,
        [
            r#"20260314i64, "dan", 15i64"#,
            r#"20260314i64, "eva", 30i64"#,
            r#"20260314i64, "fay", 50i64"#,
        ]
    );
    Ok(())
}
