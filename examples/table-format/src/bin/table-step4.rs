//! See ../step4.rs for how each footer binds to the table schema.

use tutorial_table_format::{Exact, Orders, VortexResult, col, eq, lit, scan};

fn main() -> VortexResult<()> {
    let dir = Orders::Note.write()?;
    println!("=== full scan ===");
    let full = scan(dir.path(), None)?;
    full.print();
    assert_eq!(full.count, Some(Exact(5)));
    assert_eq!(
        full.rows,
        [
            r#"20260313i64, "ada", 10i64, null"#,
            r#"20260313i64, "ben", 25i64, null"#,
            r#"20260313i64, "cid", 40i64, null"#,
            r#"20260314i64, "dan", 15i64, "rush""#,
            r#"20260314i64, "fay", 50i64, "vip""#,
        ]
    );

    println!("\n=== filter note = \"vip\" ===");
    let filtered = scan(dir.path(), Some(eq(col("note"), lit("vip"))))?;
    filtered.print_rows();
    assert_eq!(filtered.rows, full.rows[4..]);
    Ok(())
}
