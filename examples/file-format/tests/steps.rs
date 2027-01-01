#[cfg(test)]
mod tests {
    use std::process::Command;

    #[test]
    fn run_tutorial() -> std::io::Result<()> {
        for program in [
            env!("CARGO_BIN_EXE_plain"),
            env!("CARGO_BIN_EXE_statistics"),
            env!("CARGO_BIN_EXE_dictionary"),
            env!("CARGO_BIN_EXE_pages"),
            #[cfg(feature = "datafusion")]
            env!("CARGO_BIN_EXE_sql"),
        ] {
            let status = Command::new(program).status()?;
            assert!(status.success(), "{program} exited with {status}");
        }
        Ok(())
    }
}
