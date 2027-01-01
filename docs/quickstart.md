# Quickstart

Run a Parquet query through ScanDAL in DuckDB, DataFusion or Polars to return two refunded orders. All three build from `develop` of [`spiraldb/scandal`](https://github.com/spiraldb/scandal). The workspace declares Rust 1.95 minimum, while a checkout pins Rust 1.100.0 in `rust-toolchain.toml`. See [Contributing](reference/contributing.md#clone-build-and-test) for full build and test prerequisites.

## Build and run

=== "DuckDB"

    Requires Rust 1.100.0 from the checkout toolchain, a C++20 compiler, `libclang` and `protoc`. `scandal-duckdb` embeds a prebuilt DuckDB 2.0 library by default.

    ```bash
    git clone -b develop https://github.com/spiraldb/scandal.git
    cd scandal
    ```

    Save as `crates/scandal-duckdb/examples/quickstart.rs`. The first `COPY` overwrites `orders.parquet` in the current directory. On Windows, replace `'/dev/stdout'` with `'out.csv'`.

    ```rust
    use std::error::Error;
    use scandal_duckdb::Database;

    fn main() -> Result<(), Box<dyn Error>> {
        let db = Database::open_in_memory()?;
        scandal_duckdb::initialize(&db)?;
        let conn = db.connect()?;

        conn.query(
            "COPY (
                SELECT DATE '2026-03-14' AS day, 'refunded' AS status, 'alice' AS customer, 42 AS amount
                UNION ALL SELECT DATE '2026-03-14', 'paid', 'bob', 80
                UNION ALL SELECT DATE '2026-03-14', 'refunded', 'carol', 19
            ) TO 'orders.parquet' (FORMAT parquet)",
        )?;
        conn.query(
            "COPY (
                SELECT customer, amount FROM scandal_parquet('orders.parquet')
                WHERE day = DATE '2026-03-14' AND status = 'refunded' ORDER BY customer
            ) TO '/dev/stdout' (FORMAT csv, HEADER)",
        )?;
        Ok(())
    }
    ```

    Run it:

    ```bash
    cargo run --manifest-path crates/scandal-duckdb/Cargo.toml --release --example quickstart
    ```

    Output:

    ```text
    customer,amount
    alice,42
    carol,19
    ```

    Inspect the plan by running `EXPLAIN` on that `SELECT` via `conn.query` ([Reading the plan](engines/duckdb.md#reading-the-plan)). Look for `SCANDAL_PARQUET` with `day` and `status` under `Filters:` and no `FILTER` above it.

    For existing files, drop the first `COPY` and point the second at `SELECT * FROM scandal_parquet('orders/*.parquet')`. Use `scandal_vortex` for Vortex files. More formats and remote storage: [ScanDAL in DuckDB](engines/duckdb.md).

=== "DataFusion"

    Requires Rust 1.95 or later. Create a binary crate:

    ```bash
    cargo new scandal-quickstart
    cd scandal-quickstart
    ```

    Replace `[dependencies]` in `Cargo.toml`. Table functions require Tokio's multi-threaded runtime via `rt-multi-thread`.

    ```toml
    [dependencies]
    datafusion = "56"
    tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
    scandal-datafusion = { git = "https://github.com/spiraldb/scandal", branch = "develop" }
    scandal-parquet = { git = "https://github.com/spiraldb/scandal", branch = "develop" }
    ```

    Save as `src/main.rs`. The `COPY` overwrites `orders.parquet` in the current directory.

    ```rust
    use datafusion::execution::SessionStateBuilder;
    use datafusion::prelude::SessionContext;
    use scandal_datafusion::{Formats, register_rules, register_table_functions};
    use scandal_parquet::Parquet;

    #[tokio::main]
    async fn main() -> datafusion::common::Result<()> {
        let state = register_rules(SessionStateBuilder::new().with_default_features()).build();
        let ctx = SessionContext::new_with_state(state);
        register_table_functions(&ctx, Formats::new().file(Parquet))?;

        ctx.sql(
            "COPY (
                SELECT DATE '2026-03-14' AS day, 'refunded' AS status, 'alice' AS customer, 42 AS amount
                UNION ALL SELECT DATE '2026-03-14', 'paid', 'bob', 80
                UNION ALL SELECT DATE '2026-03-14', 'refunded', 'carol', 19
            ) TO 'orders.parquet'",
        )
        .await?
        .collect()
        .await?;
        ctx.sql(
            "SELECT customer, amount FROM scandal_parquet('orders.parquet')
             WHERE day = DATE '2026-03-14' AND status = 'refunded' ORDER BY customer",
        )
        .await?
        .show()
        .await?;
        Ok(())
    }
    ```

    Run it:

    ```bash
    cargo run --release
    ```

    Output:

    ```text
    +----------+--------+
    | customer | amount |
    +----------+--------+
    | alice    | 42     |
    | carol    | 19     |
    +----------+--------+
    ```

    Inspect the plan by prepending `EXPLAIN ` to the `SELECT` before `.show().await?`. Look for `ScandalExec` with `projection=[customer, amount]` and both conditions in `filters=[...]`, with no `FilterExec` above it ([Reading the plan](engines/datafusion.md#reading-the-plan)).

    For existing files, drop `COPY` and keep `ctx.sql("SELECT * FROM scandal_parquet('orders/*.parquet')").await?.show().await?`. For Vortex, add `scandal-vortex` and `.file(scandal_vortex::Vortex)`. More formats and remote storage: [ScanDAL in DataFusion](engines/datafusion.md).

=== "Polars"

    Requires Rust 1.100.0 from the checkout toolchain, Python 3.10 or later and `protoc`. Build in a virtual environment:

    ```bash
    git clone -b develop https://github.com/spiraldb/scandal.git
    cd scandal/python/scandal
    python3 -m venv .venv
    source .venv/bin/activate
    pip install "polars>=2.2" "maturin>=1.10,<2"
    maturin develop --release
    ```

    Save as `quickstart.py`. `write_parquet` overwrites `orders.parquet` in the current directory.

    ```python
    from datetime import date
    import polars as pl
    import scandal

    pl.DataFrame({
        "day": [date(2026, 3, 14)] * 3,
        "status": ["refunded", "paid", "refunded"],
        "customer": ["alice", "bob", "carol"],
        "amount": [42, 80, 19],
    }).write_parquet("orders.parquet")

    q = (
        scandal.scan_parquet("orders.parquet")
        .filter((pl.col("day") == date(2026, 3, 14)) & (pl.col("status") == "refunded"))
        .select("customer", "amount")
        .sort("customer")
    )
    print(q.collect(engine="streaming"))
    ```

    Run it:

    ```bash
    python quickstart.py
    ```

    Output:

    ```text
    shape: (2, 2)
    ┌──────────┬────────┐
    │ customer ┆ amount │
    │ ---      ┆ ---    │
    │ str      ┆ i64    │
    ╞══════════╪════════╡
    │ alice    ┆ 42     │
    │ carol    ┆ 19     │
    └──────────┴────────┘
    ```

    Inspect the plan by adding `print(q.explain())` before collecting. Look for `PYTHON[ScanDAL] SCAN []` with `SELECTION:` carrying both conditions and no `FILTER` above it. `explain()` shows the filter handed off to ScanDAL, though it cannot verify collection-time work ([Seeing what was pushed down](engines/polars.md#seeing-what-was-pushed-down)).

    For existing files, drop `write_parquet` and run `scandal.scan_parquet("orders/*.parquet").collect(engine="streaming")`. Use `scan_vortex` for Vortex files. More formats and remote storage: [ScanDAL in Polars](engines/polars.md).

See [Supported formats, tables and engines](support.md) for the full support matrix.
