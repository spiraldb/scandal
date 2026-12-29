//! Resolve collections once, preserving explicit input order and sorting each listing.
use std::path::Path;
use std::sync::Arc;

use datafusion::catalog::{Session, TableFunctionArgs, TableFunctionImpl, TableProvider};
use datafusion::common::{DataFusionError, Result, ScalarValue, plan_datafusion_err, plan_err};
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::logical_expr::Expr;
use datafusion::prelude::SessionContext;
use futures::TryStreamExt;
use object_store::ObjectMeta;
use scandal_datafusion::table_function::string_literal;
use scandal_next::format::{Argument, FileFormat, OptionSpec, Source};
use tokio::runtime::{Handle, RuntimeFlavor};

use crate::files::Location;
use crate::{Formats, NextTable, Options, to_df};

pub(crate) type Input = (Location, Option<ObjectMeta>);

pub(crate) async fn expand(
    state: &dyn Session,
    patterns: impl IntoIterator<Item = impl AsRef<str>>,
    formats: &Formats,
    format: Option<&dyn FileFormat>,
    extension: Option<&str>,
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
            && (extension.is_some() || formats.of(Path::new(url.prefix().as_ref())).is_some())
        {
            files.push((Location::parse(state, pattern)?, None));
        } else {
            // Validate the current listing, including physical Hive directories.
            // A cached listing from another bind may omit newly added files.
            let glob = url.get_glob().as_ref();
            let mut list = store.list(Some(url.prefix()));
            let mut entries = Vec::new();
            while let Some(meta) = list.try_next().await? {
                let relative = meta
                    .location
                    .as_ref()
                    .strip_prefix(url.prefix().as_ref())
                    .unwrap_or_default()
                    .trim_start_matches('/');
                if glob.is_some_and(|glob| !glob.matches(relative))
                    || relative.split('/').any(|p| p.starts_with(['.', '_']))
                {
                    continue;
                }
                let path = Path::new(meta.location.as_ref());
                if let Some(extension) = extension
                    && path
                        .extension()
                        .is_some_and(|e| e.eq_ignore_ascii_case(extension))
                {
                    entries.push(meta);
                    continue;
                }
                let Some(kind) = formats.of(path) else {
                    return plan_err!("no registered format for {}", path.display());
                };
                if extension.is_none()
                    && format.is_none_or(|expected| expected.name() == kind.name())
                {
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
                && expected.name() != place.format(formats).map_err(to_df)?.name()
            {
                return plan_err!("unexpected format for {pattern}");
            }
            inputs.push((place, meta));
        }
    }
    Ok(inputs)
}

#[derive(Debug)]
struct Function {
    name: String,
    formats: Formats,
    source: Source,
}

impl Function {
    fn usage(&self) -> DataFusionError {
        match &self.source {
            Source::Table(table) if !table.options().is_empty() => {
                let names = table.options().iter().map(|s| s.name).collect::<Vec<_>>();
                plan_datafusion_err!(
                    "{} expects a path and options {}",
                    self.name,
                    names.join(", ")
                )
            }
            _ => plan_datafusion_err!("{} expects a path", self.name),
        }
    }

    fn options(&self, args: &[Expr], specs: &[OptionSpec]) -> Result<Options> {
        let usage = || self.usage();
        let literal = |expr: &Expr| match expr {
            Expr::Literal(ScalarValue::Int64(Some(n)), _) => Ok((n.to_string(), true)),
            _ => string_literal(&self.name, expr)
                .map(|s| (s, false))
                .map_err(|_| usage()),
        };
        let mut options = Options::new();
        let mut rest = args;
        for spec in specs {
            if spec.required {
                let key = spec.name;
                let (value, tail) = rest.split_first().ok_or_else(usage)?;
                let (value, numeric) = literal(value)?;
                if numeric == (spec.kind == Argument::String) {
                    return Err(usage());
                }
                options.insert(key.to_owned(), value);
                rest = tail;
            }
        }
        if let [arg] = rest {
            let (value, numeric) = literal(arg)?;
            let spec = specs
                .iter()
                .find(|spec| {
                    !spec.required
                        && match spec.kind {
                            Argument::String => !numeric,
                            Argument::Integer | Argument::Unsigned => numeric,
                        }
                })
                .ok_or_else(usage)?;
            options.insert(spec.name.to_owned(), value);
        } else {
            for pair in rest.chunks(2) {
                let [key, value] = pair else {
                    return Err(usage());
                };
                let name = string_literal(&self.name, key).map_err(|_| usage())?;
                if !specs.iter().any(|spec| spec.name == name)
                    || options.insert(name, literal(value)?.0).is_some()
                {
                    return Err(usage());
                }
            }
        }
        Ok(options)
    }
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
            let (first, rest) = args.exprs().split_first().ok_or_else(|| self.usage())?;
            let path = string_literal(&self.name, first).map_err(|_| self.usage())?;
            let state = args.session();
            match &self.source {
                Source::File(reader) => {
                    if !rest.is_empty() {
                        return Err(self.usage());
                    }
                    let inputs =
                        expand(state, [path], &self.formats, Some(&**reader), None).await?;
                    NextTable::bind(state, inputs, None, None, self.formats.clone()).await
                }
                Source::Table(format) => {
                    let options = self.options(rest, format.options())?;
                    NextTable::bind_table(state, &path, &**format, &options, self.formats.clone())
                        .await
                }
            }
        };
        Ok(Arc::new(tokio::task::block_in_place(|| {
            handle.block_on(bind)
        })?))
    }
}

/// Install the registered readers as path-first SQL functions.
pub fn register_table_functions(ctx: &SessionContext, formats: Formats) -> Result<()> {
    for (name, source) in formats.functions().map_err(to_df)? {
        ctx.register_udtf(
            &name,
            Arc::new(Function {
                name: name.clone(),
                formats: formats.clone(),
                source,
            }),
        );
    }
    Ok(())
}

pub use register_table_functions as register_table_functions_with;
