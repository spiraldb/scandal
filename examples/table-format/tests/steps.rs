#[cfg(test)]
mod tests {
    use std::fs;
    use std::process::Command;

    use tutorial_table_format::{Exact, Orders, VortexResult, scan};

    #[test]
    fn deletes_preserve_physical_positions_across_files() -> VortexResult<()> {
        let plain = Orders::Plain.write()?;
        let all = scan(plain.path(), None)?;
        // The first file predates note. The second deletes its middle row.
        let notes = ["null", "null", "null", r#""rush""#, r#""gift""#, r#""vip""#];
        let expected = (0u64..)
            .zip(all.rows.iter().zip(notes))
            .filter(|(position, _)| *position != 3 + 1)
            .map(|(position, (row, note))| (position, format!("{row}, {note}")))
            .collect::<Vec<_>>();

        let evolved = Orders::Note.write()?;
        let visible = scan(evolved.path(), None)?;
        let actual = visible
            .positions
            .into_iter()
            .zip(visible.rows)
            .collect::<Vec<_>>();
        assert_eq!(actual, expected);
        Ok(())
    }

    #[test]
    fn trusted_zero_deletes_hides_the_delete_file() -> VortexResult<()> {
        let dir = Orders::Deletes.write()?;
        let manifest = dir.path().join("manifest.json");
        let text = fs::read_to_string(&manifest)?;
        fs::write(manifest, text.replace(r#""count": 1"#, r#""count": 0"#))?;
        let answer = scan(dir.path(), None)?;
        assert_eq!(answer.count, Some(Exact(6)));
        assert!(!answer.files().contains(&"part-1.del"));
        assert!(answer.positions.contains(&4));
        Ok(())
    }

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
