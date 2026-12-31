//! See ../step3.rs for how deletes change the count and mask rows.

use tutorial_table_format::{Exact, Orders, VortexResult, col, eq, lit, scan};

fn main() -> VortexResult<()> {
    let dir = Orders::Deletes.write()?;
    println!("=== filter day = 20260314 ===");
    let answer = scan(dir.path(), Some(eq(col("day"), lit(20260314_i64))))?;
    answer.print();
    assert_eq!(answer.count, Some(Exact(5)));
    assert_eq!(
        answer.files(),
        ["manifest.json", "part-1.del", "part-1.parquet"]
    );
    assert_eq!(
        answer.rows,
        [
            r#"20260314i64, "dan", 15i64"#,
            r#"20260314i64, "fay", 50i64"#,
        ]
    );
    Ok(())
}
