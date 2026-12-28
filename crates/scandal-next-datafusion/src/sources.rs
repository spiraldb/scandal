//! Resolve collections once, preserving explicit input order and sorting each listing.
use std::path::Path;
use std::sync::Arc;

use datafusion::catalog::{Session, TableFunctionArgs, TableFunctionImpl, TableProvider};
use datafusion::common::{Result, ScalarValue, plan_err};
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::logical_expr::Expr;
use datafusion::prelude::SessionContext;
use futures::TryStreamExt;
use object_store::{ObjectMeta, ObjectStoreExt};
use scandal_datafusion::table_function::string_literal;
use tokio::runtime::{Handle, RuntimeFlavor};

use crate::files::Location;
use crate::{Format, Formats, NextTable, defaults, to_df};
use scandal_next_formats::duckdb;

pub(crate) type Input = (Location, Option<ObjectMeta>);

pub(crate) async fn expand(
    state: &dyn Session,
    patterns: impl IntoIterator<Item = impl AsRef<str>>,
    formats: &Formats,
    format: Option<Format>,
    database: bool,
) -> Result<Vec<Input>> {
    let mut inputs = Vec::new();
    for pattern in patterns {
        let pattern = pattern.as_ref();
        let url = if pattern.contains("://")
            && let Some(i) = pattern.find(['*', '?', '['])
            && let Some(base) = pattern[..i].rfind('/')
        {
            ListingTableUrl::parse(&pattern[..=base])?.with_glob(&pattern[base + 1..])?
        } else {
            ListingTableUrl::parse(pattern)?
        };
        let store = state.runtime_env().object_store(url.object_store())?;
        let mut files = Vec::new();
        if !url.is_collection()
            && url.get_glob().is_none()
            && (database || formats.of(Path::new(url.prefix().as_ref())).is_some())
        {
            files.push((Location::parse(state, pattern)?, None));
        } else {
            // ListingTableUrl::contains removes Hive components before glob matching.
            // An explicit glob here names physical directories, including key=value.
            let glob = url.get_glob();
            let base = ListingTableUrl::try_new(url.get_url().clone(), None)?;
            let mut config = state.config().clone();
            config
                .options_mut()
                .execution
                .listing_table_ignore_subdirectory = false;
            let listing = datafusion::execution::SessionStateBuilder::new()
                .with_config(config)
                .with_runtime_env(Arc::clone(state.runtime_env()))
                .build();
            let mut list = base.list_all_files(&listing, store.as_ref(), "").await?;
            let mut entries = Vec::new();
            while let Some(meta) = list.try_next().await? {
                let relative = meta
                    .location
                    .as_ref()
                    .strip_prefix(base.prefix().as_ref())
                    .unwrap_or_default()
                    .trim_start_matches('/');
                if glob.is_some_and(|glob| !glob.matches(relative))
                    || relative.split('/').any(|p| p.starts_with(['.', '_']))
                {
                    continue;
                }
                let path = Path::new(meta.location.as_ref());
                if database
                    && path
                        .extension()
                        .is_some_and(|e| e.eq_ignore_ascii_case("duckdb"))
                {
                    entries.push(meta);
                    continue;
                }
                let Some(kind) = formats.of(path) else {
                    return plan_err!("no registered format for {}", path.display());
                };
                if !database && format.is_none_or(|expected| expected.name == kind.name) {
                    entries.push(meta);
                }
            }
            entries.sort_unstable_by(|a, b| a.location.cmp(&b.location));
            for meta in entries {
                let mut file = url.get_url().clone();
                file.path_segments_mut()
                    .map_err(|_| datafusion::common::DataFusionError::Plan(pattern.into()))?
                    .clear()
                    .extend(meta.location.parts().map(|p| p.as_ref().to_owned()));
                files.push((Location::parse(state, file.as_str())?, Some(meta)));
            }
        }
        if files.is_empty() {
            return plan_err!("no matching files for {pattern}");
        }
        for (place, meta) in files {
            if let Some(expected) = format
                && expected.name != place.format(formats).map_err(to_df)?.name
            {
                return plan_err!("unexpected format for {pattern}");
            }
            if database {
                let name = match &place {
                    Location::Path(path) => path.to_string_lossy().into_owned(),
                    Location::Object(_, url) => url.prefix().to_string(),
                };
                for wal in duckdb::wal_paths(&name) {
                    let size = match &place {
                        Location::Path(_) => match std::fs::metadata(&wal) {
                            Ok(m) => m.len(),
                            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                            Err(e) => return Err(e.into()),
                        },
                        Location::Object(store, _) => match store.head(&wal.clone().into()).await {
                            Ok(m) => m.size,
                            Err(object_store::Error::NotFound { .. }) => continue,
                            Err(e) => return Err(e.into()),
                        },
                    };
                    duckdb::ensure_checkpointed(&wal, size).map_err(to_df)?;
                }
            }
            inputs.push((place, meta));
        }
    }
    Ok(inputs)
}

#[derive(Debug)]
enum Function {
    Files(String, Formats, Option<Format>),
    Lance(Formats),
}

impl TableFunctionImpl for Function {
    fn call_with_args(&self, args: TableFunctionArgs) -> Result<Arc<dyn TableProvider>> {
        let Ok(handle) = Handle::try_current() else {
            return plan_err!("table functions need Tokio");
        };
        if handle.runtime_flavor() == RuntimeFlavor::CurrentThread {
            return plan_err!("table functions need a multi-thread Tokio runtime");
        }
        let bind = async {
            match self {
                Self::Lance(formats) => {
                    let (path, version) = match args.exprs() {
                        [path] => (path, None),
                        [path, Expr::Literal(ScalarValue::Int64(Some(v)), _)] if *v >= 0 => {
                            (path, Some(*v as u64))
                        }
                        _ => return plan_err!("next_lance(path [, version])"),
                    };
                    let path = string_literal("next_lance", path)?;
                    NextTable::lance_with_formats(args.session(), &path, version, formats.clone())
                        .await
                }
                Self::Files(name, formats, kind) => {
                    let expected = 1 + usize::from(kind.is_none());
                    if args.exprs().len() != expected {
                        return plan_err!("{name} expects {expected} arguments");
                    }
                    let path = string_literal(name, &args.exprs()[0])?;
                    let table = args
                        .exprs()
                        .get(1)
                        .map(|e| string_literal(name, e))
                        .transpose()?;
                    let files =
                        expand(args.session(), [path], formats, *kind, table.is_some()).await?;
                    NextTable::bind(args.session(), files, None, table, formats.clone()).await
                }
            }
        };
        Ok(Arc::new(tokio::task::block_in_place(|| {
            handle.block_on(bind)
        })?))
    }
}

/// Install path-first SQL functions in this session.
pub fn register_table_functions(ctx: &SessionContext) -> Result<()> {
    register_table_functions_with(ctx, defaults())
}

pub fn register_table_functions_with(ctx: &SessionContext, formats: Formats) -> Result<()> {
    let functions = scandal_next_formats::functions(&formats).map_err(to_df)?;
    ctx.register_udtf(
        "next_iceberg",
        Arc::new(crate::iceberg::Iceberg(formats.clone())),
    );
    ctx.register_udtf("next_lance", Arc::new(Function::Lance(formats.clone())));
    let register = |name: &str, format| {
        ctx.register_udtf(
            name,
            Arc::new(Function::Files(name.into(), formats.clone(), format)),
        );
    };
    register("next_duckdb", None);
    for (name, format) in functions {
        register(&name, Some(format));
    }
    Ok(())
}
