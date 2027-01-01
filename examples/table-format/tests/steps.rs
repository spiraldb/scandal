#[cfg(test)]
mod tests {
    use std::process::Command;

    #[test]
    fn run_tutorial() -> std::io::Result<()> {
        for program in [
            env!("CARGO_BIN_EXE_files"),
            env!("CARGO_BIN_EXE_bounds"),
            env!("CARGO_BIN_EXE_deletes"),
            env!("CARGO_BIN_EXE_evolution"),
        ] {
            let status = Command::new(program).status()?;
            assert!(status.success(), "{program} exited with {status}");
        }
        Ok(())
    }
}
