# Quickstart

Run a Parquet query through ScanDAL in DuckDB, DataFusion or Polars to return the two refunded orders. All three setups build from the `develop` branch of [`spiraldb/scandal`](https://github.com/spiraldb/scandal). Building requires Rust 1.95 or later. A checkout of the repository pins Rust 1.100.0 in `rust-toolchain.toml`.

Each example writes `orders.parquet` in the current working directory. Run it in a fresh directory or change the filename so you do not overwrite an existing file.

To query Parquet files you already have, finish the setup in your engine tab first. Omit the writer call: the first `COPY` in DuckDB, the `COPY` in DataFusion or `write_parquet` in Polars. DuckDB's second `COPY` prints the result. Replace the sample query with the one below, because the sample expects `day`, `status`, `customer` and `amount`:

| Engine | Query for an existing Parquet directory |
| --- | --- |
| DuckDB | `SELECT * FROM scandal_parquet('orders/*.parquet')` |
| DataFusion | `SELECT * FROM scandal_parquet('orders/*.parquet')` |
| Polars | `scandal.scan_parquet("orders/*.parquet").collect(engine="streaming")` |

In DuckDB, `scandal_duckdb::initialize` registers `scandal_parquet` and the optimizer rules. In DataFusion, `register_rules` installs the optimizer rules and `register_table_functions` registers `scandal_parquet`. In Polars, `scandal.scan_parquet` is lazy until `.collect(engine="streaming")` runs.

## Build and run

=== "DuckDB"

    `scandal-duckdb` embeds a prebuilt DuckDB 2.0 library by default. Install a C++20 compiler, `libclang` and `protoc`, then clone the repository:

    ```bash
    git clone -b develop https://github.com/spiraldb/scandal.git
    cd scandal
    ```

    Save this program as `crates/scandal-duckdb/examples/quickstart.rs`. Its second `COPY` writes CSV to `/dev/stdout`, which works on Linux and macOS. On Windows, replace `'/dev/stdout'` with `'out.csv'` and read `out.csv` in the `scandal` directory after the run.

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

    To query a Vortex file next, replace `scandal_parquet` with `scandal_vortex`, which `initialize` already registers. See [ScanDAL in DuckDB](engines/duckdb.md) for other formats and remote storage.

=== "DataFusion"

    Create a fresh binary crate:

    ```bash
    cargo new scandal-quickstart
    cd scandal-quickstart
    ```

    Replace the generated `[dependencies]` section in `Cargo.toml` with the block below. ScanDAL's table functions require Tokio's multi-threaded runtime, enabled by `rt-multi-thread`.

    ```toml
    [dependencies]
    datafusion = "56"
    tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
    scandal-datafusion = { git = "https://github.com/spiraldb/scandal", branch = "develop" }
    scandal-parquet = { git = "https://github.com/spiraldb/scandal", branch = "develop" }
    ```

    Save this program as `src/main.rs`:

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

    To query Vortex files too, add `scandal-vortex` to `Cargo.toml` and append `.file(scandal_vortex::Vortex)` to `Formats::new().file(Parquet)`. See [ScanDAL in DataFusion](engines/datafusion.md) for other formats and remote storage.

=== "Polars"

    Install Python 3.10 or later and `protoc`. Clone the repository and build the extension inside a virtual environment:

    ```bash
    git clone -b develop https://github.com/spiraldb/scandal.git
    cd scandal/python/scandal
    python3 -m venv .venv
    source .venv/bin/activate
    pip install "polars>=2.2" "maturin>=1.10,<2"
    maturin develop --release
    ```

    Save this program as `quickstart.py`:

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

    result = (
        scandal.scan_parquet("orders.parquet")
        .filter((pl.col("day") == date(2026, 3, 14)) & (pl.col("status") == "refunded"))
        .select("customer", "amount")
        .sort("customer")
        .collect(engine="streaming")
    )
    print(result)
    ```

    Run it in the same virtual environment:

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

    To query a Vortex file next, replace `scan_parquet` with `scan_vortex`. See [ScanDAL in Polars](engines/polars.md) for other formats and remote storage.

See [Supported formats, tables and engines](support.md) for the full support matrix.
