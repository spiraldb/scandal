//! Lance 15 stable format. With the table generator's write() and default
//! storage version: keys 1..=4, one fragment, modulus 2. Version 4 adds
//! derived = key_id * 3. Version 5 deletes the two even keys.
use std::fs;
use std::io;
use std::path::Path;

pub fn stage(root: &Path) -> io::Result<()> {
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("../scandal-next-lance-table/tests/data");
    for folder in ["data", "_deletions", "_versions"] {
        fs::create_dir(root.join(folder))?;
        for entry in src.join(folder).read_dir()? {
            let entry = entry?;
            let mut dest = root.join(folder).join(entry.file_name());
            if folder == "_versions" && entry.file_name() == "18446744073709551610.manifest" {
                dest.set_extension("pending");
            }
            fs::copy(entry.path(), dest)?;
        }
    }
    Ok(())
}

pub fn publish(root: &Path) -> io::Result<()> {
    let path = root.join("_versions/18446744073709551610.manifest");
    fs::rename(path.with_extension("pending"), path)
}

// Version 4 with no fragments, or only its first file and no physical_rows.
pub fn replace(root: &Path, name: &str) -> io::Result<()> {
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("../scandal-next-lance-table/tests/data");
    fs::copy(
        src.join(name),
        root.join("_versions/18446744073709551611.manifest"),
    )?;
    Ok(())
}
