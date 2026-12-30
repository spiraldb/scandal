# Quickstart

These examples build ScanDAL from source on the `develop` branch of [`spiraldb/scandal`](https://github.com/spiraldb/scandal). Building requires Rust 1.95 or later (Edition 2024; [`rust-toolchain.toml`](https://github.com/spiraldb/scandal/blob/develop/rust-toolchain.toml) pins `1.100.0`), plus `protoc` when building the full format bundle (`scandal-formats`, which includes Lance). ScanDAL reads files and tables and does not write; see [What is supported](support.md) for the full matrix.

=== "DuckDB"

    `scandal-duckdb` embeds DuckDB v2.0 (downloaded prebuilt by default) and sits outside the root Cargo workspace. Install a C++20 compiler, `libclang`, and `protoc`, then clone the repository:

    ```bash
    git clone -b develop https://github.com/spiraldb/scandal.git
    cd scandal
    ```

    Save this program as `crates/scandal-duckdb/examples/quickstart.rs`. It registers ScanDAL's table functions with [`initialize`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/src/lib.rs), writes `orders.parquet`, and queries it through `scandal_parquet`:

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

    `initialize` registers every bundled format, so `COPY (SELECT * FROM scandal_parquet('orders.parquet')) TO 'orders.vortex' (FORMAT vortex)` followed by `scandal_vortex('orders.vortex')` queries Vortex without extra setup. For S3 or HTTP paths, run `INSTALL httpfs; LOAD httpfs;` and pass an `s3://` or `https://` URL. See [ScanDAL in DuckDB](engines/duckdb.md).

=== "DataFusion"

    Add DataFusion 56, multi-threaded Tokio, and git dependencies on `scandal-datafusion` and `scandal-parquet` to `Cargo.toml` (Parquet alone does not require `protoc`):

    ```toml
    [dependencies]
    datafusion = "56"
    tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
    scandal-datafusion = { git = "https://github.com/spiraldb/scandal", branch = "develop" }
    scandal-parquet = { git = "https://github.com/spiraldb/scandal", branch = "develop" }
    ```

    Put this in `src/main.rs`. It installs ScanDAL's optimizer rules with [`register_rules`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/lib.rs), registers table functions such as `scandal_parquet` with [`register_table_functions`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/sources.rs), writes `orders.parquet`, and queries it:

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

    For Vortex, add `scandal-vortex` and append `.file(scandal_vortex::Vortex)` to `Formats::new().file(Parquet)`. For all bundled formats, add `scandal-formats` (which requires `protoc`) and pass [`scandal_formats::defaults()`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-formats/src/lib.rs). For remote storage, register an `object_store` via `ctx.register_object_store(&url, store)` and pass `s3://`, `gs://`, `az://`, or `http(s)://` paths. See [ScanDAL in DataFusion](engines/datafusion.md).

=== "Polars"

    Install Python 3.10 or later, `polars>=2.2`, `maturin>=1.10,<2`, and `protoc`, then build from a clone inside your virtual environment:

    ```bash
    git clone -b develop https://github.com/spiraldb/scandal.git
    cd scandal/python/scandal
    maturin develop --release
    ```

    Save this as `quickstart.py`:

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

    Pass `s3://`, `gs://`, `az://`, or `http(s)://` URLs with `storage_options` to any `scan_*` call, or switch formats with `scan_vortex`, `scan_arrow`, `scan_iceberg`, `scan_delta`, `scan_lance`, or `scan_duckdb`. Use `scandal.collect(lazy_frame, engine="streaming")` instead of `.collect(...)` to push aggregates, `explode`, slices, and `gather` with literal row indices into the scan. See [ScanDAL in Polars](engines/polars.md).
