use url::{Position, Url};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

/// Validates that all Iceberg snapshot URIs share one authority and normalizes object keys.
#[derive(Clone, Debug)]
pub struct IcebergLocations(Option<String>);

impl IcebergLocations {
    /// Pins the expected URI authority from the snapshot's manifest-list location.
    pub fn new(list: &str) -> VortexResult<Self> {
        Ok(Self(
            Self::parse_url(list)?.map(|url| url[..Position::BeforePath].to_owned()),
        ))
    }

    fn parse_url(location: &str) -> VortexResult<Option<Url>> {
        if !location.contains("://") && !location.starts_with("file:/") {
            return Ok(None);
        }
        let url = Url::parse(location).map_err(|e| vortex_err!("invalid Iceberg location: {e}"))?;
        if url.query().is_some()
            || url.fragment().is_some()
            || !url.username().is_empty()
            || url.password().is_some()
        {
            vortex_bail!("unsupported Iceberg URI components");
        }
        Ok(Some(url))
    }

    /// Validates `location` against this snapshot's authority and returns its normalized path.
    pub fn path(&self, location: &str) -> VortexResult<String> {
        let url = Self::parse_url(location)?;
        if url.as_ref().map(|u| &u[..Position::BeforePath]) != self.0.as_deref() {
            vortex_bail!("Iceberg locations must share one object store");
        }
        match url {
            // Decode file URI escapes once, except encoded separators (%2F in partition values).
            Some(url) if url.scheme() == "file" => {
                let raw = url.path().replace("%2F", "%252F").replace("%2f", "%252f");
                normalize_segments(&raw, true)
            }
            // Use the parsed URL for authority checks only; object keys are literal UTF-8.
            Some(_) => {
                let (_, key) = location
                    .split_once("://")
                    .and_then(|(_, rest)| rest.split_once('/'))
                    .filter(|(authority, key)| !authority.is_empty() && !key.is_empty())
                    .ok_or_else(|| vortex_err!("missing Iceberg bucket or key"))?;
                normalize_segments(key, false)
            }
            None => normalize_segments(location, false),
        }
    }
}

fn normalize_segments(raw: &str, percent_decode: bool) -> VortexResult<String> {
    let trimmed = raw.trim_matches('/');
    if trimmed.is_empty() {
        vortex_bail!("empty Iceberg path");
    }
    let mut parts = Vec::new();
    for seg in trimmed.split('/') {
        if seg.is_empty() {
            vortex_bail!("empty segment in Iceberg path: {raw}");
        }
        let decoded = if percent_decode {
            let bytes = seg.as_bytes();
            let mut out = Vec::with_capacity(bytes.len());
            let mut i = 0;
            while i < bytes.len() {
                if bytes[i] == b'%' {
                    let hex = seg
                        .get(i + 1..i + 3)
                        .filter(|s| s.len() == 2 && s.bytes().all(|b| b.is_ascii_hexdigit()))
                        .and_then(|s| u8::from_str_radix(s, 16).ok())
                        .ok_or_else(|| {
                            vortex_err!("invalid percent escape in Iceberg path: {seg}")
                        })?;
                    out.push(hex);
                    i += 3;
                } else {
                    out.push(bytes[i]);
                    i += 1;
                }
            }
            String::from_utf8(out).map_err(|e| vortex_err!("invalid UTF-8 in Iceberg path: {e}"))?
        } else {
            seg.to_owned()
        };
        if decoded.is_empty() || decoded == "." || decoded == ".." {
            vortex_bail!("invalid Iceberg path segment: {seg}");
        }
        parts.push(decoded);
    }
    Ok(parts.join("/"))
}

#[cfg(test)]
mod tests {
    use super::IcebergLocations;
    use vortex_error::VortexResult;

    #[test]
    fn locations_keep_literal_partition_escapes_and_accept_local_file_uris() -> VortexResult<()> {
        let bucket = IcebergLocations::new("s3://bucket/list.avro")?;
        assert_eq!(
            bucket.path("s3://bucket/p=a%2Fb/file.parquet")?,
            "p=a%2Fb/file.parquet"
        );
        assert!(bucket.path("s3://other/p=a%2Fb/file.parquet").is_err());
        assert_eq!(
            bucket.path("s3://bucket/東京/events 1/p=a%2Fb/part.parquet")?,
            "東京/events 1/p=a%2Fb/part.parquet"
        );
        assert!(bucket.path("s3://bucket/../file.parquet").is_err());
        let local = IcebergLocations::new("file:/tmp/list.avro")?;
        for uri in [
            "file:/tmp/p=a%2Fb/part.parquet",
            "file:///tmp/p=a%2Fb/part.parquet",
            "file:///tmp/p=a%252Fb/part.parquet",
        ] {
            assert_eq!(local.path(uri)?, "tmp/p=a%2Fb/part.parquet");
        }
        assert_eq!(local.path("file:///tmp/a%20b.avro")?, "tmp/a b.avro");
        assert!(bucket.path("s3://bucket/a//b.parquet").is_err());
        assert!(local.path("file:///tmp//b.parquet").is_err());
        assert!(local.path("file:///tmp/%+a.parquet").is_err());
        Ok(())
    }
}
