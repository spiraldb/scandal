//! Translate only regexes whose language can be expressed exactly by LIKE.
use regex_syntax::hir::{Dot, Hir, HirKind, Look};
use serde_json::Value;

pub(super) fn pattern(fun: &Value, literal: &str) -> Option<String> {
    match fun.as_str() {
        Some("StartsWith") => Some(format!("{}%", escape(literal))),
        Some("EndsWith") => Some(format!("%{}", escape(literal))),
        None if fun.get("Contains")?.get("literal")?.as_bool()? => {
            Some(format!("%{}%", escape(literal)))
        }
        None if fun.get("Contains").is_some() => regex(literal),
        _ => None,
    }
}

fn escape(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('%', "\\%")
        .replace('_', "\\_")
}

fn regex(s: &str) -> Option<String> {
    let hir = regex_syntax::parse(s).ok()?;
    let parts = match hir.kind() {
        HirKind::Concat(parts) => parts.as_slice(),
        _ => std::slice::from_ref(&hir),
    };
    let mut out = String::from("%");
    for (i, part) in parts.iter().enumerate() {
        match part.kind() {
            HirKind::Empty => {}
            HirKind::Look(Look::Start) if i == 0 => out.clear(),
            HirKind::Look(Look::End) if i + 1 == parts.len() => return Some(out),
            HirKind::Literal(bytes) => out.push_str(&escape(std::str::from_utf8(&bytes.0).ok()?)),
            // An ordinary dot excludes LF. LIKE wildcards include LF.
            HirKind::Repetition(r)
                if r.min == 0 && r.max.is_none() && *r.sub == Hir::dot(Dot::AnyChar) =>
            {
                out.push('%');
            }
            _ if *part == Hir::dot(Dot::AnyChar) => out.push('_'),
            _ => return None,
        }
    }
    out.push('%');
    Some(out)
}
