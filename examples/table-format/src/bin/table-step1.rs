//! See ../step1.rs for Mini and how it defers opening each footer.

use tutorial_table_format::{Exact, Orders, VortexResult, col, eq, lit, scan};

fn main() -> VortexResult<()> {
    let dir = Orders::Plain.write()?;
    println!("=== full scan ===");
    let full = scan(dir.path(), None)?;
    full.print();
    assert_eq!(full.count, Some(Exact(6)));
    assert_eq!(
        full.rows,
        [
            r#"20260313i64, "ada", 10i64"#,
            r#"20260313i64, "ben", 25i64"#,
            r#"20260313i64, "cid", 40i64"#,
            r#"20260314i64, "dan", 15i64"#,
            r#"20260314i64, "eva", 30i64"#,
            r#"20260314i64, "fay", 50i64"#,
        ]
    );

    println!("\n=== filter day = 20260314 ===");
    let filtered = scan(dir.path(), Some(eq(col("day"), lit(20260314_i64))))?;
    filtered.print();
    assert_eq!(filtered.rows, full.rows[3..]);
    assert_eq!(
        filtered.files(),
        ["manifest.json", "part-0.parquet", "part-1.parquet"]
    );
    Ok(())
}
