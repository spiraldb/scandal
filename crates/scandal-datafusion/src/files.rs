use datafusion::catalog::Session;
use datafusion::datasource::listing::ListingTableUrl;
pub use scandal_store::{Files, LocalReader, Location, ObjectUrl, Selection, Version};

/// As DataFusion resolves the locations of its own tables.
pub(crate) fn location(
    state: &dyn Session,
    location: &str,
) -> datafusion::common::Result<Location> {
    let url = ListingTableUrl::parse(location)?;
    if url.scheme() == "file"
        && let Ok(path) = url.get_url().to_file_path()
    {
        return Ok(Location::Path(path));
    }
    Ok(Location::Object(
        state.runtime_env().object_store(url.object_store())?,
        ObjectUrl::new(url.get_url().clone(), url.prefix().clone()).with_store_errors(),
    ))
}
