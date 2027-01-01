#[cfg(test)]
mod tests {
    use std::process::Command;

    #[test]
    fn run_tutorial() -> std::io::Result<()> {
        for program in [
            env!("CARGO_BIN_EXE_serial"),
            env!("CARGO_BIN_EXE_positions"),
            env!("CARGO_BIN_EXE_filter"),
            env!("CARGO_BIN_EXE_threads"),
            env!("CARGO_BIN_EXE_object-store"),
            env!("CARGO_BIN_EXE_join"),
            env!("CARGO_BIN_EXE_topn"),
            env!("CARGO_BIN_EXE_aggregate"),
            env!("CARGO_BIN_EXE_memory"),
            env!("CARGO_BIN_EXE_cancel"),
            env!("CARGO_BIN_EXE_profile"),
        ] {
            let status = Command::new(program).status()?;
            assert!(status.success(), "{program} exited with {status}");
        }
        Ok(())
    }
}
