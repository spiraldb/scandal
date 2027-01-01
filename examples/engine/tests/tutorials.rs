#[cfg(test)]
mod tests {
    use std::fs;
    use std::io;
    use std::path::Path;

    fn collect_sources(dir: &Path, sources: &mut Vec<String>) -> io::Result<()> {
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let path = entry.path();
            if entry.file_type()?.is_dir() {
                collect_sources(&path, sources)?;
            } else if path.extension().is_some_and(|ext| ext == "rs") {
                sources.push(fs::read_to_string(path)?);
            }
        }
        Ok(())
    }

    fn lines(text: &str) -> Vec<&str> {
        text.lines()
            .map(str::trim_start)
            .filter(|line| !line.is_empty())
            .collect()
    }

    fn missing<'a>(page: &'a str, sources: &[Vec<&str>]) -> Vec<(usize, &'a str)> {
        let mut failures = Vec::new();
        let mut markdown = page.lines().enumerate();
        while let Some((_, opening)) = markdown.next() {
            let Some(language) = opening.trim().strip_prefix("```") else {
                continue;
            };
            let block = markdown
                .by_ref()
                .take_while(|(_, line)| line.trim() != "```");
            if language != "rust" {
                block.for_each(drop);
                continue;
            }
            let code: Vec<_> = block
                .map(|(index, line)| (index + 1, line.trim_start()))
                .filter(|(_, line)| !line.is_empty())
                .collect();
            for piece in code.split(|(_, line)| line.trim_end() == "// ...") {
                let Some(&first) = piece.first() else {
                    continue;
                };
                let snippet: Vec<_> = piece.iter().map(|&(_, line)| line).collect();
                if !sources
                    .iter()
                    .any(|file| file.windows(snippet.len()).any(|window| window == snippet))
                {
                    failures.push(first);
                }
            }
        }
        failures
    }

    #[test]
    fn matches_contiguous_lines_within_one_file() {
        let sources = [lines("  one\n\n two\nextra"), lines("three")];
        let page = "```text\nskip\n```\n```rust\n one\n two\n  // ...\n\nthree\n```";
        assert!(missing(page, &sources).is_empty());
        assert_eq!(
            missing(
                "```rust\n\n two\nthree\n// ...\nextra\nthree\n```",
                &sources
            ),
            [(3, "two"), (6, "extra")]
        );
        assert_eq!(
            missing("```rust\none // ...\n```", &sources),
            [(2, "one // ...")]
        );
    }

    #[test]
    fn tutorials_quote_examples() -> io::Result<()> {
        let examples = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
        let mut files = Vec::new();
        collect_sources(&examples, &mut files)?;
        let sources: Vec<_> = files.iter().map(|file| lines(file)).collect();
        let mut failures = Vec::new();
        for page in [
            "file-format.md",
            "table-format.md",
            "engine.md",
            "testing.md",
        ] {
            let text = fs::read_to_string(examples.join("../docs/extend").join(page))?;
            for (line, first) in missing(&text, &sources) {
                failures.push(format!("{page}:{line}: {first}"));
            }
        }
        assert!(
            failures.is_empty(),
            "Missing from examples/\n{}",
            failures.join("\n")
        );
        Ok(())
    }
}
