//! Resolve collections once, preserving explicit input order and sorting each listing.
use crate::Options;
use arrow_schema::DataType;
use async_trait::async_trait;
use datafusion::catalog::TableProviderFactory;
use datafusion::logical_expr::CreateExternalTable;
use std::path::Path;
use std::sync::Arc;

use crate::string_literal;
use datafusion::catalog::{Session, TableFunctionArgs, TableFunctionImpl, TableProvider};
use datafusion::common::{Result, ScalarValue, plan_datafusion_err, plan_err};
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::logical_expr::Expr;
use datafusion::prelude::SessionContext;
use futures::TryStreamExt;
use object_store::ObjectMeta;
use scandal::format::{FileFormat, Literal, Source};
use tokio::runtime::{Handle, RuntimeFlavor};

use crate::files::Location;
use crate::{Formats, ScandalTable, to_df};
use scandal::values::Store;

pub(crate) type Input = (Location, Option<ObjectMeta>);

pub(crate) async fn expand(
    state: &dyn Session,
    patterns: impl IntoIterator<Item = impl AsRef<str>>,
    formats: &Formats,
    format: Option<&dyn FileFormat>,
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
            && (format.is_some_and(|f| f.requires_options())
                || formats.of(Path::new(url.prefix().as_ref())).is_some())
        {
            files.push((crate::files::location(state, pattern)?, None));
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
                if format.is_some_and(|f| f.matches(path))
                    || (format.is_none() && formats.of(path).is_some())
                {
                    entries.push(meta);
                } else if formats.of(path).is_none() {
                    return plan_err!("no registered format for {}", path.display());
                }
            }
            entries.sort_unstable_by(|a, b| a.location.cmp(&b.location));
            for meta in entries {
                let mut file = url.get_url().clone();
                file.path_segments_mut()
                    .map_err(|_| datafusion::common::DataFusionError::Plan(pattern.into()))?
                    .clear()
                    .extend(meta.location.parts().map(|p| p.as_ref().to_owned()));
                files.push((crate::files::location(state, file.as_str())?, Some(meta)));
            }
        }
        if files.is_empty() {
            return plan_err!("no matching files for {pattern}");
        }
        for (place, meta) in files {
            if let Some(expected) = format
                && !expected.requires_options()
                && expected.name() != place.format(formats).map_err(to_df)?.name()
            {
                return plan_err!("unexpected format for {pattern}");
            }
            inputs.push((place, meta));
        }
    }
    Ok(inputs)
}

struct Function {
    name: String,
    formats: Formats,
    source: Source,
    store: Arc<Store>,
}

impl std::fmt::Debug for Function {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.name)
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
            let usage = || plan_datafusion_err!("{}", self.source.usage());
            let (first, rest) = args.exprs().split_first().ok_or_else(usage)?;
            let path = string_literal(&self.name, first).map_err(|_| usage())?;
            let values = rest
                .iter()
                .map(|expr| match expr {
                    Expr::Literal(ScalarValue::Int64(Some(n)), _) => Ok(Literal::Integer(*n)),
                    Expr::Literal(ScalarValue::UInt64(Some(n)), _) => Ok(Literal::Unsigned(*n)),
                    _ => string_literal(&self.name, expr)
                        .map(Literal::String)
                        .map_err(|_| usage()),
                })
                .collect::<Result<Vec<_>>>()?;
            let options = self.source.parse_options(&values).map_err(to_df)?;
            ScandalTable::bind_source(
                args.session(),
                &path,
                &self.source,
                &options,
                self.formats.clone(),
                Arc::clone(&self.store),
                crate::default_scandal_session(),
            )
            .await
        };
        Ok(Arc::new(tokio::task::block_in_place(|| {
            handle.block_on(bind)
        })?))
    }
}

/// Register path-first SQL functions and matching external table factories.
pub fn register_table_functions(ctx: &SessionContext, formats: Formats) -> Result<()> {
    let store = ScandalTable::store(&ctx.state());
    for (stem, source) in formats.functions().map_err(to_df)? {
        let name = format!("scandal_{stem}");
        let function = Arc::new(Function {
            name: name.clone(),
            formats: formats.clone(),
            source,
            store: Arc::clone(&store),
        });
        let factory = Arc::clone(&function);
        ctx.register_udtf(&name, function);
        ctx.state_ref()
            .write()
            .table_factories_mut()
            .insert(name.to_ascii_uppercase(), factory);
    }
    Ok(())
}

pub use register_table_functions as register_table_functions_with;

#[async_trait]
impl TableProviderFactory for Function {
    async fn create(
        &self,
        state: &dyn Session,
        cmd: &CreateExternalTable,
    ) -> Result<Arc<dyn TableProvider>> {
        if cmd.unbounded || !cmd.column_defaults.is_empty() || !cmd.constraints.is_empty() {
            return plan_err!("ScanDAL requires bounded inputs without defaults or constraints");
        }
        let mut options = Options::new();
        let mut filename = None;
        let mut position = None;
        for (key, value) in &cmd.options {
            let key = key.strip_prefix("format.").unwrap_or(key);
            if let Some(spec) = self
                .source
                .options()
                .iter()
                .find(|s| s.name.eq_ignore_ascii_case(key))
            {
                if options
                    .insert(spec.name.to_owned(), value.clone())
                    .is_some()
                {
                    return plan_err!("duplicate {} option {key}", self.name);
                }
            } else {
                match key {
                    "filename" if !value.is_empty() && filename.is_none() => {
                        filename = Some(value.as_str())
                    }
                    "position" if !value.is_empty() && position.is_none() => {
                        position = Some(value.as_str())
                    }
                    _ => return plan_err!("invalid {} option {key}", self.name),
                }
            }
        }
        let schema = cmd.schema.inner();
        let keys = cmd
            .table_partition_cols
            .iter()
            .map(|name| {
                let ty = if schema.fields().is_empty() {
                    DataType::Utf8View
                } else {
                    schema.field_with_name(name)?.data_type().clone()
                };
                Ok((name.clone(), ty))
            })
            .collect::<Result<Vec<_>>>()?;
        let session = crate::default_scandal_session();
        let formats = self.formats.clone();
        let store = Arc::clone(&self.store);
        let mut table = match &self.source {
            Source::File(reader) => {
                self.source.validate_options(&options).map_err(to_df)?;
                let inputs = expand(state, &cmd.locations, &formats, Some(reader.as_ref())).await?;
                let reader = reader
                    .bind(&options)
                    .map_err(to_df)?
                    .unwrap_or_else(|| Arc::clone(reader));
                let columns = ScandalTable::partition_columns(&inputs, &keys, filename, &session)?;
                ScandalTable::open_all(
                    inputs,
                    store,
                    Some((reader, options)),
                    columns,
                    Some(state),
                    formats,
                    session,
                )
                .await?
            }
            Source::Table(_) => {
                let [at] = cmd.locations.as_slice() else {
                    return plan_err!("{} requires a single snapshot location", self.name);
                };
                if !keys.is_empty() || filename.is_some() {
                    return plan_err!("Hive partitions and filename require a file listing");
                }
                ScandalTable::bind_source(
                    state,
                    at,
                    &self.source,
                    &options,
                    formats,
                    store,
                    session,
                )
                .await?
            }
        };
        let fields = schema
            .fields()
            .iter()
            .filter(|f| !cmd.table_partition_cols.contains(f.name()))
            .collect::<Vec<_>>();
        if !fields.is_empty() {
            let actual = table.schema();
            if fields.len() + keys.len() + usize::from(filename.is_some()) != actual.fields().len()
                || fields.iter().zip(actual.fields()).any(|(a, b)| {
                    a.name() != b.name()
                        || a.data_type() != b.data_type()
                            && !matches!(
                                (a.data_type(), b.data_type()),
                                (DataType::Utf8, DataType::Utf8View)
                                    | (DataType::Binary, DataType::BinaryView)
                            )
                        || !a.is_nullable() && b.is_nullable()
                })
            {
                return plan_err!("declared columns must match the physical schema {actual}");
            }
        }
        if !cmd.order_exprs.is_empty() {
            let [keys] = cmd.order_exprs.as_slice() else {
                return plan_err!("expected one file ordering");
            };
            let Some(sort) = keys.first() else {
                return plan_err!("expected a leading sort key");
            };
            let Expr::Column(col) = &sort.expr else {
                return plan_err!("expected a sort column");
            };
            table = table.with_sort_order(
                &col.name,
                arrow_schema::SortOptions {
                    descending: !sort.asc,
                    nulls_first: sort.nulls_first,
                },
            )?;
        }
        if let Some(name) = position {
            table = table.with_position(name).await?;
        }
        Ok(Arc::new(table))
    }
}
