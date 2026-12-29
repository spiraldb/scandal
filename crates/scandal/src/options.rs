//! Validate host literals and keep the full selection in physical object names.
use super::Source;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
pub type Options = BTreeMap<String, String>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Argument {
    String,
    Integer,
    Unsigned,
}

#[derive(Debug, Clone, Copy)]
pub struct OptionSpec {
    pub name: &'static str,
    pub kind: Argument,
    pub required: bool,
}

pub(super) fn validate_specs(specs: &[OptionSpec]) -> VortexResult<()> {
    let mut options = BTreeSet::new();
    for option in specs {
        let key = option.name;
        vortex_ensure!(
            !key.is_empty() && !key.contains('\0') && options.insert(key.to_ascii_lowercase()),
            "invalid or duplicate option {key:?}"
        );
    }
    Ok(())
}

/// A typed host literal, or text already coerced by a typed SQL signature.
#[derive(Clone, Debug)]
pub enum Literal {
    String(String),
    Integer(i64),
    Unsigned(u64),
    Encoded(String),
}

impl Literal {
    fn text(&self) -> String {
        match self {
            Self::String(s) | Self::Encoded(s) => s.clone(),
            Self::Integer(n) => n.to_string(),
            Self::Unsigned(n) => n.to_string(),
        }
    }
    fn matches(&self, kind: Argument) -> bool {
        match self {
            Self::Encoded(_) => true,
            Self::String(_) => kind == Argument::String,
            Self::Integer(_) | Self::Unsigned(_) => kind != Argument::String,
        }
    }
}

pub fn cache_args(options: &Options) -> Vec<String> {
    options
        .iter()
        .flat_map(|(k, v)| [k.clone(), v.clone()])
        .collect()
}

impl Source {
    pub fn options(&self) -> &[OptionSpec] {
        match self {
            Self::File(f) => f.options(),
            Self::Table(t) => t.options(),
        }
    }
    pub fn usage(&self) -> String {
        let name = match self {
            Self::File(f) => f.name(),
            Self::Table(t) => t.name(),
        };
        let keys = self.options().iter().map(|s| s.name).collect::<Vec<_>>();
        if keys.is_empty() {
            format!("{name} expects a path")
        } else {
            format!("{name} expects a path and options {}", keys.join(", "))
        }
    }
    pub fn parse_encoded(&self, args: &[String]) -> VortexResult<Options> {
        self.parse_options(
            &args
                .iter()
                .cloned()
                .map(Literal::Encoded)
                .collect::<Vec<_>>(),
        )
    }
    pub fn parse_options(&self, mut args: &[Literal]) -> VortexResult<Options> {
        let mut out = Options::new();
        let error = || vortex_err!("{}", self.usage());
        let mut add = |spec: &OptionSpec, v: &Literal| {
            vortex_ensure!(
                v.matches(spec.kind) && out.insert(spec.name.to_owned(), v.text()).is_none(),
                "invalid or duplicate option {}",
                spec.name
            );
            Ok::<_, vortex_error::VortexError>(())
        };
        for s in self.options().iter().filter(|s| s.required) {
            let (arg, tail) = args.split_first().ok_or_else(error)?;
            add(s, arg)?;
            args = tail;
        }
        if let [v] = args
            && !matches!(v, Literal::Encoded(_))
        {
            let spec = self
                .options()
                .iter()
                .find(|s| !s.required && v.matches(s.kind))
                .ok_or_else(error)?;
            add(spec, v)?;
        } else {
            let (pairs, rest) = args.as_chunks::<2>();
            vortex_ensure!(rest.is_empty(), "{}", self.usage());
            for [key, value] in pairs {
                let (Literal::String(k) | Literal::Encoded(k)) = key else {
                    return Err(error());
                };
                let spec = self
                    .options()
                    .iter()
                    .find(|s| s.name == k)
                    .ok_or_else(error)?;
                add(spec, value)?;
            }
        }
        self.validate_options(&out)?;
        Ok(out)
    }
    pub fn validate_options(&self, options: &Options) -> VortexResult<()> {
        for spec in self.options() {
            let Some(value) = options.get(spec.name) else {
                vortex_ensure!(!spec.required, "missing option {}", spec.name);
                continue;
            };
            let valid = match spec.kind {
                Argument::String => true,
                Argument::Integer => value.parse::<i64>().is_ok(),
                Argument::Unsigned => value.parse::<u64>().is_ok(),
            };
            vortex_ensure!(valid, "invalid option {}", spec.name);
        }
        vortex_ensure!(
            options
                .keys()
                .all(|k| self.options().iter().any(|s| s.name == k)),
            "{}",
            self.usage()
        );
        Ok(())
    }
    pub fn bind(&self, options: &Options) -> VortexResult<Self> {
        self.validate_options(options)?;
        Ok(match self {
            Self::File(f) => Self::File(f.bind(options)?.unwrap_or_else(|| Arc::clone(f))),
            Self::Table(t) => Self::Table(Arc::clone(t)),
        })
    }
}
