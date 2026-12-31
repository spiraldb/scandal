#[cfg(test)]
mod tests {
    use std::process::Command;

    #[test]
    fn run_tutorial() -> std::io::Result<()> {
        for program in [
            env!("CARGO_BIN_EXE_table-step1"),
            env!("CARGO_BIN_EXE_table-step2"),
            env!("CARGO_BIN_EXE_table-step3"),
            env!("CARGO_BIN_EXE_table-step4"),
        ] {
            let status = Command::new(program).status()?;
            assert!(status.success(), "{program} exited with {status}");
        }
        Ok(())
    }
}
