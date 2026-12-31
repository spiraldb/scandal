//! Iceblood sends prefix operators separated by spaces. Column names and
//! string literals carry a decimal byte count so arbitrary bytes round-trip.
//! Bind after opening each file, when integer widths and text types are known.
use super::expr::{self, Match};
use vortex_array::dtype::Nullability::{NonNullable, Nullable};
use vortex_array::dtype::{DType, PType};
use vortex_array::scalar::{NumericOperator, Scalar};
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_expr::{
    Expression, and, cast, col, eq, fill_null, gt, gt_eq, lit, lt, lt_eq, not, not_eq, numeric, or,
};
use vortex_functions::expr::{
    byte_length, case_when, in_list_of, is_null, strpos, try_nested_case_when,
};

pub(super) fn project(wire: &[u8], root: &DType) -> VortexResult<Expression> {
    if wire == b"skip" {
        // Keep host slot numbers stable without reading the consumed column.
        return Ok(lit(0_i64));
    }
    let value = Reader { wire, root }.read()?;
    let dtype = value.return_dtype(root)?;
    if matches!(dtype, DType::Bool(_)) {
        return Ok(cast(
            value,
            DType::Primitive(PType::I64, dtype.nullability()),
        ));
    }
    Ok(value)
}

pub(super) fn predicate(wire: &[u8], root: &DType) -> VortexResult<Expression> {
    let value = Reader { wire, root }.read()?;
    vortex_ensure!(
        matches!(value.return_dtype(root)?, DType::Bool(_)),
        "expected predicate"
    );
    Ok(value)
}

struct Reader<'a> {
    wire: &'a [u8],
    root: &'a DType,
}

impl<'a> Reader<'a> {
    fn read(mut self) -> VortexResult<Expression> {
        let value = self.node(0, None)?;
        vortex_ensure!(self.wire.is_empty(), "trailing expression data");
        Ok(value)
    }

    fn token(&mut self) -> VortexResult<&'a str> {
        let n = self
            .wire
            .iter()
            .position(|&b| b == b' ')
            .unwrap_or(self.wire.len());
        let (word, rest) = self.wire.split_at(n);
        self.wire = rest.strip_prefix(b" ").unwrap_or(rest);
        std::str::from_utf8(word).map_err(|e| vortex_err!("invalid token: {e}"))
    }

    fn bytes(&mut self) -> VortexResult<&'a [u8]> {
        let colon = self
            .wire
            .iter()
            .position(|&b| b == b':')
            .ok_or_else(|| vortex_err!("missing byte count"))?;
        let len = std::str::from_utf8(&self.wire[..colon])
            .ok()
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| vortex_err!("invalid byte count"))?;
        let (bytes, rest) = self.wire[colon + 1..]
            .split_at_checked(len)
            .ok_or_else(|| vortex_err!("short byte string"))?;
        self.wire = if rest.is_empty() {
            rest
        } else {
            rest.strip_prefix(b" ")
                .ok_or_else(|| vortex_err!("missing separator"))?
        };
        Ok(bytes)
    }

    fn integer(&self, input: Expression) -> VortexResult<Expression> {
        let dtype = input.return_dtype(self.root)?;
        vortex_ensure!(dtype.is_int(), "expected integer");
        let target = DType::Primitive(PType::I64, dtype.nullability());
        Ok(if dtype == target {
            input
        } else {
            cast(input, target)
        })
    }

    fn arity(&mut self) -> VortexResult<usize> {
        let n = self
            .token()?
            .parse::<usize>()
            .map_err(|e| vortex_err!("{e}"))?;
        vortex_ensure!(n <= self.wire.len(), "short argument list");
        Ok(n)
    }

    // COALESCE is associative. Collect its leaves before constructing CASE
    // so a nested first argument is never copied into both branches recursively.
    fn coalesce_args(
        &mut self,
        depth: usize,
        expected: Option<&DType>,
        args: &mut Vec<Expression>,
    ) -> VortexResult<()> {
        vortex_ensure!(depth < 100, "expression too deep");
        let n = self.arity()?;
        vortex_ensure!(n > 0, "empty coalesce");
        for _ in 0..n {
            if let Some(rest) = self.wire.strip_prefix(b"coalesce ") {
                self.wire = rest;
                self.coalesce_args(depth + 1, expected, args)?;
            } else {
                args.push(self.node(depth + 1, expected)?);
            }
        }
        Ok(())
    }

    fn node(&mut self, depth: usize, expected: Option<&DType>) -> VortexResult<Expression> {
        vortex_ensure!(depth < 100, "expression too deep");
        let op = self.token()?;
        let next = depth + 1;
        match op {
            "nullint" => return Ok(lit(Scalar::null(DType::Primitive(PType::I64, Nullable)))),
            "nullbool" => return Ok(lit(Scalar::null(DType::Bool(Nullable)))),
            "nullstr" => {
                return Ok(lit(Scalar::null(
                    expected
                        .map(DType::as_nullable)
                        .unwrap_or(DType::Utf8(Nullable)),
                )));
            }
            "cases" => {
                let n = self.arity()?;
                let mut pairs = Vec::new();
                for _ in 0..n {
                    pairs.push((self.node(next, None)?, self.node(next, expected)?));
                }
                return try_nested_case_when(pairs, Some(self.node(next, expected)?));
            }
            "coalesce" => {
                let mut args = Vec::new();
                self.coalesce_args(depth, expected, &mut args)?;
                let fallback = args.pop().ok_or_else(|| vortex_err!("empty coalesce"))?;
                if args.is_empty() {
                    return Ok(fallback);
                }
                if args.len() == 1 && fallback.as_opt::<Literal>().is_some_and(|s| !s.is_null()) {
                    return Ok(fill_null(args.remove(0), fallback));
                }
                let pairs = args
                    .into_iter()
                    .map(|arg| (vortex_expr::is_not_null(arg.clone()), arg))
                    .collect();
                return try_nested_case_when(pairs, Some(fallback));
            }
            "in" => {
                let n = self.arity()?;
                let has_null = match self.token()? {
                    "0" => false,
                    "1" => true,
                    _ => vortex_bail!("invalid null marker"),
                };
                let input = self.node(next, None)?;
                let dtype = input.return_dtype(self.root)?;
                let mut members = Vec::new();
                for _ in 0..n {
                    let member = self.node(next, Some(&dtype))?;
                    members.push(
                        member
                            .as_opt::<Literal>()
                            .ok_or_else(|| vortex_err!("expected IN literal"))?
                            .clone(),
                    );
                }
                if has_null {
                    members.push(Scalar::null(dtype.as_nullable()));
                }
                return in_list_of(input, dtype, members);
            }
            "col" => {
                let name = std::str::from_utf8(self.bytes()?).map_err(|e| vortex_err!("{e}"))?;
                let input = col(name.to_owned());
                return if input.return_dtype(self.root)?.is_int() {
                    self.integer(input)
                } else {
                    Ok(input)
                };
            }
            "int" => {
                return Ok(lit(self
                    .token()?
                    .parse::<i64>()
                    .map_err(|e| vortex_err!("{e}"))?));
            }
            "bool" => {
                return match self.token()? {
                    "0" => Ok(lit(false)),
                    "1" => Ok(lit(true)),
                    _ => vortex_bail!("invalid boolean"),
                };
            }
            "str" => {
                let bytes = self.bytes()?;
                return expr::text(expected.unwrap_or(&DType::Utf8(NonNullable)), bytes);
            }
            _ => {}
        }
        let a = self.node(next, None)?;
        match op {
            "strpos" => {
                vortex_ensure!(self.token()? == "str", "expected search literal");
                let bytes = self.bytes()?;
                let dtype = a.return_dtype(self.root)?;
                return if matches!(dtype, DType::Utf8(_)) {
                    Ok(strpos(a, expr::text(&dtype, bytes)?))
                } else {
                    Ok(Match::Position.expression(a, &dtype, bytes))
                };
            }
            "bytes" => return self.integer(byte_length(a)),
            "cast" => return self.integer(a),
            "isnull" => return Ok(is_null(a)),
            "not" => return Ok(not(a)),
            "case" => {
                let yes = self.node(next, expected)?;
                let no = self.node(next, Some(&yes.return_dtype(self.root)?))?;
                return Ok(case_when(a, yes, no));
            }
            "contains" | "starts" | "ends" | "like" => {
                vortex_ensure!(self.token()? == "str", "expected literal pattern");
                let bytes = self.bytes()?;
                let (kind, needle) = match op {
                    "contains" => (Match::Contains, bytes),
                    "starts" => (Match::Starts, bytes),
                    "ends" => (Match::Ends, bytes),
                    _ => {
                        vortex_ensure!(
                            !bytes.contains(&b'_') && !bytes.contains(&b'\\'),
                            "unsupported LIKE pattern"
                        );
                        let start = bytes.starts_with(b"%");
                        let end = bytes.ends_with(b"%");
                        let inner = bytes.strip_prefix(b"%").unwrap_or(bytes);
                        let inner = inner.strip_suffix(b"%").unwrap_or(inner);
                        vortex_ensure!(!inner.contains(&b'%'), "unsupported LIKE pattern");
                        match (start, end) {
                            (true, true) => (Match::Contains, inner),
                            (true, false) => (Match::Ends, inner),
                            (false, true) => (Match::Starts, inner),
                            _ => {
                                return Ok(eq(
                                    a.clone(),
                                    expr::text(&a.return_dtype(self.root)?, bytes)?,
                                ));
                            }
                        }
                    }
                };
                return Ok(kind.expression(a.clone(), &a.return_dtype(self.root)?, needle));
            }
            _ => {}
        }
        let b = self.node(next, Some(&a.return_dtype(self.root)?))?;
        Ok(match op {
            "eq" => eq(a, b),
            "ne" => not_eq(a, b),
            "lt" => lt(a, b),
            "le" => lt_eq(a, b),
            "gt" => gt(a, b),
            "ge" => gt_eq(a, b),
            "and" => and(a, b),
            "or" => or(a, b),
            "add" => numeric(NumericOperator::Add, a, b),
            "sub" => numeric(NumericOperator::Sub, a, b),
            "mul" => numeric(NumericOperator::Mul, a, b),
            _ => vortex_bail!("unknown operator {op}"),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{predicate, project};
    use crate::expr::Contains;
    use vortex_array::arrays::{PrimitiveArray, StructArray, VarBinViewArray};
    use vortex_array::session::SessionRegisterExt;
    use vortex_array::{IntoArray, VortexSessionExecute};
    use vortex_error::VortexResult;
    use vortex_expr::{ArrayExprExt, Expression, proto::ExprSerializeProtoExt};

    #[test]
    fn left_nested_coalesce_has_the_same_encoding_as_flat() -> VortexResult<()> {
        let input = StructArray::from_fields(&[(
            "i",
            PrimitiveArray::from_option_iter([None, Some(1_i64)]).into_array(),
        )])?;
        let nested = format!(
            "{}col 1:i{}",
            "coalesce 2 ".repeat(30),
            " col 1:i".repeat(30)
        );
        let flat = format!("coalesce 31{}", " col 1:i".repeat(31));
        assert_eq!(
            project(nested.as_bytes(), input.dtype())?.serialize_proto()?,
            project(flat.as_bytes(), input.dtype())?.serialize_proto()?
        );
        Ok(())
    }

    #[test]
    fn nested_projection_round_trips_with_binary_literals_and_unsigned_inputs() -> VortexResult<()>
    {
        let session = scandal::session::new_scan_session();
        session.register_scalar_fn(Contains);
        let mut ctx = session.create_execution_ctx();
        let bytes =
            VarBinViewArray::from_iter_nullable_bin([Some(&b"a b%"[..]), Some(b"xyz"), None]);
        let input = StructArray::from_fields(&[
            ("a b", bytes.into_array()),
            (
                "s",
                VarBinViewArray::from_iter_str(["éab", "é", "b"]).into_array(),
            ),
            ("i", PrimitiveArray::from_iter([7_u16, 8, 9]).into_array()),
        ])?
        .into_array();
        for (wire, expected) in [
            (
                "case isnull col 3:a b int -1 add bytes col 3:a b cast col 1:i",
                [11, 11, -1],
            ),
            (
                "or isnull col 3:a b and starts col 3:a b str 2:a  ends col 3:a b str 1:%",
                [1, 0, 1],
            ),
            ("lt mul col 1:i int 2 int 17", [1, 1, 0]),
            ("strpos col 1:s str 1:b", [3, 0, 1]),
            ("coalesce 2 strpos col 3:a b str 1:b int -1", [3, 0, -1]),
            (
                "cases 2 eq col 1:i int 7 int 4 eq col 1:i int 8 int 6 int 9",
                [4, 6, 9],
            ),
            ("coalesce 3 nullint bytes col 3:a b col 1:i", [4, 3, 9]),
            ("isnull in 2 1 bytes col 3:a b int 4 int 5", [0, 1, 1]),
            (
                "coalesce 2 in 2 0 bytes col 3:a b int 3 int 5 bool 1",
                [0, 1, 1],
            ),
        ] {
            let tree = project(wire.as_bytes(), input.dtype())?;
            let decoded = Expression::from_proto(&tree.serialize_proto()?, &session)?;
            let out = input
                .clone()
                .apply(&decoded)?
                .execute::<PrimitiveArray>(&mut ctx)?;
            assert!(out.all_valid(&mut ctx)?);
            assert_eq!(out.as_slice::<i64>(), expected, "{wire}");
        }
        assert!(predicate(b"bytes col 3:a b", input.dtype()).is_err());
        assert!(project(b"eq col 3:a b str 4:abc", input.dtype()).is_err());
        assert!(project(b"col 1:i int 4", input.dtype()).is_err());
        Ok(())
    }
}
