// SPDX-License-Identifier: Apache-2.0

use scandal_duckdb_adapter::ConnectionRef;
use std::sync::LazyLock;
use vortex::VortexSessionDefault;
use vortex::file::WriteOptionsSessionExt;
use vortex::io::runtime::BlockingRuntime;
use vortex::io::runtime::current::CurrentThreadRuntime;
use vortex::io::session::RuntimeSessionExt;
use vortex::session::VortexSession;
use vortex_error::VortexResult;

pub static RUNTIME: LazyLock<CurrentThreadRuntime> = LazyLock::new(CurrentThreadRuntime::new);
pub static SESSION: LazyLock<VortexSession> = LazyLock::new(|| {
    let session = VortexSession::default().with_handle(RUNTIME.handle());
    vortex_spatial::initialize(&session);
    session
});

/// Materialize the same SQL input for differential scans.
pub fn fixture(conn: &ConnectionRef, sql: &str, path: &str) -> VortexResult<()> {
    if path.ends_with(".parquet") {
        conn.query(&format!("COPY ({sql}) TO '{path}' (FORMAT parquet)"))?;
    } else {
        assert!(path.ends_with(".vortex"));
        let array = conn.query(sql)?.into_array()?;
        RUNTIME.block_on(async {
            let mut file = async_fs::File::create(path).await?;
            SESSION
                .write_options()
                .write(&mut file, array.to_array_stream())
                .await
        })?;
    }
    Ok(())
}
