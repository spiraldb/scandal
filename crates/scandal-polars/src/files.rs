//! One object-store namespace per binding. Never expose options through Debug.
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use futures::TryStreamExt;
use glob::{MatchOptions, Pattern};
use object_store::aws::{AmazonS3Builder, AwsCredential};
use object_store::azure::{AzureAccessKey, AzureCredential, MicrosoftAzureBuilder};
use object_store::gcp::{GcpCredential, GoogleCloudStorageBuilder};
use object_store::http::HttpBuilder;
use object_store::{CredentialProvider, ObjectMeta, ObjectStore};
use scandal_store::{Location, ObjectUrl};
use tokio::sync::Mutex;
use url::{Position, Url};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

pub type Settings = HashMap<String, String>;
pub type Credentials = Arc<dyn Fn() -> Option<(Settings, Option<u64>)> + Send + Sync>;

struct Provider<T> {
    get: Credentials,
    parse: fn(Settings) -> Option<T>,
    cached: Mutex<Option<(Arc<T>, Option<u64>)>>,
}

impl<T> std::fmt::Debug for Provider<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Polars credential provider")
    }
}

#[async_trait]
impl<T: Send + Sync + 'static> CredentialProvider for Provider<T> {
    type Credential = T;
    async fn get_credential(&self) -> object_store::Result<Arc<T>> {
        let mut cached = self.cached.lock().await;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        if let Some((value, expiry)) = &*cached
            && expiry.is_none_or(|t| t > now)
        {
            return Ok(Arc::clone(value));
        }
        let get = Arc::clone(&self.get);
        let invalid = || object_store::Error::Generic {
            store: "Polars",
            source: "credential provider failed or returned invalid credentials".into(),
        };
        let (fields, expiry) = tokio::task::spawn_blocking(move || get())
            .await
            .ok()
            .flatten()
            .ok_or_else(invalid)?;
        let value = Arc::new((self.parse)(fields).ok_or_else(invalid)?);
        *cached = Some((Arc::clone(&value), expiry));
        Ok(value)
    }
}

fn provider<T>(get: &Credentials, parse: fn(Settings) -> Option<T>) -> Arc<Provider<T>> {
    Arc::new(Provider {
        get: Arc::clone(get),
        parse,
        cached: Mutex::new(None),
    })
}

fn client(
    url: &Url,
    options: &Settings,
    get: Option<&Credentials>,
) -> VortexResult<Arc<dyn ObjectStore>> {
    let bucket = url
        .host_str()
        .ok_or_else(|| vortex_err!("missing storage authority"))?;
    let invalid = || vortex_err!("invalid storage_options or credential configuration");
    macro_rules! configure {
        ($builder:expr) => {{
            let mut b = $builder;
            for (k, v) in options {
                if k == "max_retries" {
                    b = b.with_retry(object_store::RetryConfig {
                        max_retries: v.parse().map_err(|_| invalid())?,
                        ..Default::default()
                    });
                    continue;
                }
                b = b.with_config(
                    k.to_ascii_lowercase().parse().map_err(|_| invalid())?,
                    v.clone(),
                );
            }
            b
        }};
    }
    match url.scheme() {
        "s3" => {
            let mut b = configure!(AmazonS3Builder::from_env()).with_bucket_name(bucket);
            if let Some(get) = get {
                b = b.with_credentials(provider(get, |mut c| {
                    Some(AwsCredential {
                        key_id: c.remove("aws_access_key_id")?,
                        secret_key: c.remove("aws_secret_access_key")?,
                        token: c.remove("aws_session_token"),
                    })
                }));
            }
            Ok(Arc::new(b.build().map_err(|_| invalid())?))
        }
        "gs" => {
            let mut b = configure!(GoogleCloudStorageBuilder::from_env()).with_bucket_name(bucket);
            if let Some(get) = get {
                b = b.with_credentials(provider(get, |mut c| {
                    Some(GcpCredential {
                        bearer: c.remove("bearer_token")?,
                    })
                }));
            }
            Ok(Arc::new(b.build().map_err(|_| invalid())?))
        }
        "az" => {
            let mut b = configure!(MicrosoftAzureBuilder::from_env()).with_container_name(bucket);
            if let Some(get) = get {
                b = b.with_credentials(provider(get, |mut c| match c.remove("bearer_token") {
                    Some(token) => Some(AzureCredential::BearerToken(token)),
                    None => Some(AzureCredential::AccessKey(
                        AzureAccessKey::try_new(&c.remove("account_key")?).ok()?,
                    )),
                }));
            }
            Ok(Arc::new(b.build().map_err(|_| invalid())?))
        }
        "http" | "https" => {
            if get.is_some() {
                vortex_bail!("credential_provider requires a cloud storage scheme")
            }
            let b = HttpBuilder::new()
                .with_url(&url[..Position::BeforePath])
                .with_config(
                    object_store::ClientConfigKey::AllowHttp,
                    (url.scheme() == "http").to_string(),
                );
            Ok(Arc::new(configure!(b).build().map_err(|_| invalid())?))
        }
        _ => vortex_bail!("unsupported storage scheme"),
    }
}

#[derive(Default)]
pub struct Storage {
    local: bool,
    stores: HashMap<String, Arc<dyn ObjectStore>>,
    listed: HashMap<String, ObjectMeta>,
}

fn url(path: &str) -> VortexResult<Url> {
    let url = Url::parse(path).map_err(|_| vortex_err!("invalid storage URL"))?;
    if !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        vortex_bail!("use storage_options instead of embedded credentials, queries or fragments")
    }
    Ok(url)
}

impl Storage {
    pub(crate) fn location(&self, path: &str) -> VortexResult<Location> {
        if !path.contains("://") || path.starts_with("file:") {
            if !self.stores.is_empty() && !self.local {
                vortex_bail!("remote snapshot cannot reference a local path")
            }
            return Ok(Location::Path(if path.starts_with("file:") {
                url(path)?
                    .to_file_path()
                    .map_err(|_| vortex_err!("invalid file URL"))?
            } else {
                path.into()
            }));
        }
        let url = url(path)?;
        let store = self
            .stores
            .get(&url[..Position::BeforePath])
            .ok_or_else(|| vortex_err!("unregistered storage authority"))?;
        let key = object_store::path::Path::from_url_path(url.path())
            .map_err(|_| vortex_err!("invalid object path"))?;
        Ok(Location::Object(
            Arc::clone(store),
            ObjectUrl::new(url, key),
        ))
    }

    pub(crate) fn meta(&self, path: &str) -> Option<ObjectMeta> {
        self.listed.get(path).cloned()
    }

    pub(crate) fn remote(&self) -> bool {
        !self.stores.is_empty()
    }

    pub async fn expand(
        paths: Vec<String>,
        options: Settings,
        get: Option<Credentials>,
        glob: bool,
    ) -> VortexResult<(Self, Vec<String>)> {
        let mut storage = Self::default();
        let mut expanded = Vec::new();
        for path in paths {
            if !path.contains("://") || path.starts_with("file:") {
                storage.local = true;
                expanded.push(path);
                continue;
            }
            if path.split_once('?').is_some_and(|(_, q)| q.contains('=')) {
                vortex_bail!("supply credentials through storage_options")
            }
            let tail = path.split_once("://").unwrap().1;
            let key = tail.split_once('/').map_or("", |(_, key)| key);
            let first = glob
                .then(|| key.find(['*', '?', '[']))
                .flatten()
                .map(|i| path.len() - key.len() + i);
            let prefix = first.map_or(path.as_str(), |i| {
                &path[..path[..i].rfind('/').unwrap_or(0)]
            });
            let dir = url(prefix)?;
            let origin = dir[..Position::BeforePath].to_string();
            if !storage.stores.contains_key(&origin) {
                storage
                    .stores
                    .insert(origin.clone(), client(&dir, &options, get.as_ref())?);
            }
            if first.is_none() && !path.ends_with('/') {
                expanded.push(path);
                continue;
            }
            let Location::Object(store, root) = storage.location(prefix)? else {
                unreachable!()
            };
            let pattern = first
                .map(|_| Pattern::new(&path[prefix.len() + 1..]))
                .transpose()
                .map_err(|_| vortex_err!("invalid glob"))?;
            let mut list = store.list(Some(root.prefix()));
            let mut names = vec![];
            while let Some(meta) = list
                .try_next()
                .await
                .map_err(|_| vortex_err!("storage listing failed (HTTP requires WebDAV)"))?
            {
                let mut u = dir.clone();
                u.path_segments_mut()
                    .map_err(|_| vortex_err!("invalid storage path"))?
                    .clear()
                    .extend(meta.location.parts().map(|s| s.as_ref().to_owned()));
                let name = u.to_string();
                if pattern.as_ref().is_none_or(|p| {
                    p.matches_with(
                        meta.location
                            .as_ref()
                            .strip_prefix(root.prefix().as_ref())
                            .unwrap_or_default()
                            .trim_start_matches('/'),
                        MatchOptions {
                            require_literal_separator: true,
                            ..MatchOptions::new()
                        },
                    )
                }) {
                    storage.listed.insert(name.clone(), meta);
                    names.push(name);
                }
            }
            if names.is_empty() {
                vortex_bail!("no matching objects")
            }
            names.sort();
            expanded.extend(names);
        }
        Ok((storage, expanded))
    }
}
