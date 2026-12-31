#[cfg(test)]
mod tests {
    use std::process::Command;

    #[test]
    fn run_tutorial() -> std::io::Result<()> {
        for program in [
            env!("CARGO_BIN_EXE_step1"),
            env!("CARGO_BIN_EXE_step2"),
            env!("CARGO_BIN_EXE_step3"),
            env!("CARGO_BIN_EXE_step4"),
            #[cfg(feature = "datafusion")]
            env!("CARGO_BIN_EXE_step5"),
        ] {
            let status = Command::new(program).status()?;
            assert!(status.success(), "{program} exited with {status}");
        }
        Ok(())
    }
}
