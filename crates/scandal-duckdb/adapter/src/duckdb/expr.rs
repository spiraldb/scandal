// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::ffi::CStr;
use std::fmt::Display;
use std::fmt::Formatter;
use std::ptr;

use crate::cpp;
use crate::cpp::duckdb_vx_expr_class;
use crate::duckdb::AggregateFunction;
use crate::duckdb::AggregateFunctionRef;
use crate::duckdb::DynamicFilter;
use crate::duckdb::DynamicFilterData;
use crate::duckdb::LogicalType;
use crate::duckdb::LogicalTypeRef;
use crate::duckdb::ScalarFunction;
use crate::duckdb::ScalarFunctionRef;
use crate::duckdb::Value;
use crate::duckdb::ValueRef;
use crate::lifetime_wrapper;

lifetime_wrapper!(Expression, cpp::duckdb_vx_expr, cpp::duckdb_vx_destroy_expr);

impl Display for ExpressionRef {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let ptr = unsafe { cpp::duckdb_vx_expr_to_string(self.as_ptr()) };
        let cstr = unsafe { CStr::from_ptr(ptr) };
        let result = write!(f, "{}", cstr.to_string_lossy());
        unsafe { cpp::duckdb_free(ptr.cast_mut().cast()) };
        result
    }
}

impl ExpressionRef {
    pub(crate) fn is_optional_filter(&self) -> bool {
        // SAFETY: the expression is borrowed for the duration of the call.
        unsafe { cpp::duckdb_vx_expr_is_optional_filter(self.as_ptr()) }
    }

    pub fn as_class_id(&self) -> duckdb_vx_expr_class {
        unsafe { cpp::duckdb_vx_expr_get_class(self.as_ptr()) }
    }

    /// The return type of this expression.
    pub fn return_type(&self) -> &LogicalTypeRef {
        unsafe { LogicalType::borrow(cpp::duckdb_vx_expr_get_return_type(self.as_ptr())) }
    }

    pub(crate) fn unary_lambda(&self) -> Option<&ExpressionRef> {
        // SAFETY: a non-null body is owned by the borrowed lambda.
        unsafe {
            let body = cpp::duckdb_vx_unary_lambda(self.as_ptr());
            (!body.is_null()).then(|| Expression::borrow(body))
        }
    }

    pub(crate) fn single_case(&self) -> Option<[&ExpressionRef; 3]> {
        let mut children = [ptr::null_mut(); 3];
        // The three expressions are owned by this CASE and borrowed together.
        unsafe {
            cpp::duckdb_vx_expr_single_case(self.as_ptr(), children.as_mut_ptr())
                .then(|| children.map(|child| Expression::borrow(child)))
        }
    }

    /// Match the subclass of the expression.
    pub fn as_class(&self) -> Option<ExpressionClass<'_>> {
        Some(
            match unsafe { cpp::duckdb_vx_expr_get_class(self.as_ptr()) } {
                cpp::DUCKDB_VX_EXPR_CLASS::DUCKDB_VX_EXPR_CLASS_BOUND_COLUMN_REF => {
                    let index = unsafe { cpp::duckdb_vx_expr_scan_column(self.as_ptr()) };
                    ExpressionClass::BoundColumnRef(BoundColumnRef { index })
                }
                cpp::DUCKDB_VX_EXPR_CLASS::DUCKDB_VX_EXPR_CLASS_BOUND_CONSTANT => {
                    let value = unsafe {
                        Value::borrow(cpp::duckdb_vx_expr_bound_constant_get_value(self.as_ptr()))
                    };
                    ExpressionClass::BoundConstant(BoundConstant { value })
                }
                cpp::DUCKDB_VX_EXPR_CLASS::DUCKDB_VX_EXPR_CLASS_BOUND_CONJUNCTION => {
                    let mut out = cpp::duckdb_vx_expr_bound_conjunction {
                        children: ptr::null_mut(),
                        children_count: 0,
                        type_: cpp::DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_INVALID,
                    };
                    unsafe {
                        cpp::duckdb_vx_expr_get_bound_conjunction(self.as_ptr(), &raw mut out)
                    };

                    let children = if out.children_count == 0 {
                        &[]
                    } else {
                        unsafe { std::slice::from_raw_parts(out.children, out.children_count) }
                    };

                    ExpressionClass::BoundConjunction(BoundConjunction {
                        children,
                        op: out.type_,
                    })
                }
                cpp::DUCKDB_VX_EXPR_CLASS::DUCKDB_VX_EXPR_CLASS_BOUND_OPERATOR => {
                    let mut out = cpp::duckdb_vx_expr_bound_operator {
                        children: ptr::null_mut(),
                        children_count: 0,
                        type_: cpp::DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_INVALID,
                    };
                    unsafe { cpp::duckdb_vx_expr_get_bound_operator(self.as_ptr(), &raw mut out) };

                    let children = if out.children_count == 0 {
                        &[]
                    } else {
                        unsafe { std::slice::from_raw_parts(out.children, out.children_count) }
                    };

                    ExpressionClass::BoundOperator(BoundOperator {
                        children,
                        op: out.type_,
                    })
                }
                cpp::DUCKDB_VX_EXPR_CLASS::DUCKDB_VX_EXPR_CLASS_BOUND_FUNCTION => {
                    if unsafe { cpp::duckdb_vx_expr_is_comparison(self.as_ptr()) } {
                        let mut out = cpp::duckdb_vx_expr_bound_comparison {
                            left: ptr::null_mut(),
                            right: ptr::null_mut(),
                            type_: cpp::DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_INVALID,
                        };
                        unsafe {
                            cpp::duckdb_vx_expr_get_bound_comparison(self.as_ptr(), &raw mut out)
                        };

                        ExpressionClass::BoundComparison(BoundComparison {
                            left: unsafe { Expression::borrow(out.left) },
                            right: unsafe { Expression::borrow(out.right) },
                            op: out.type_,
                        })
                    } else if unsafe { cpp::duckdb_vx_expr_is_between(self.as_ptr()) } {
                        let mut out = cpp::duckdb_vx_expr_bound_between {
                            input: ptr::null_mut(),
                            lower: ptr::null_mut(),
                            upper: ptr::null_mut(),
                            lower_inclusive: false,
                            upper_inclusive: false,
                        };
                        unsafe {
                            cpp::duckdb_vx_expr_get_bound_between(self.as_ptr(), &raw mut out);
                        }

                        ExpressionClass::BoundBetween(BoundBetween {
                            input: unsafe { Expression::borrow(out.input) },
                            lower: unsafe { Expression::borrow(out.lower) },
                            upper: unsafe { Expression::borrow(out.upper) },
                            lower_inclusive: out.lower_inclusive,
                            upper_inclusive: out.upper_inclusive,
                        })
                    } else if unsafe { cpp::duckdb_vx_expr_is_cast(self.as_ptr()) } {
                        let mut can_throw = false;
                        let child = unsafe {
                            cpp::duckdb_vx_expr_get_bound_cast(self.as_ptr(), &raw mut can_throw)
                        };
                        if child.is_null() {
                            return None;
                        }
                        ExpressionClass::BoundCast(BoundCast {
                            child: unsafe { Expression::borrow(child) },
                            can_throw,
                        })
                    } else {
                        let mut out = cpp::duckdb_vx_expr_bound_function {
                            children: ptr::null_mut(),
                            children_count: 0,
                            scalar_function: ptr::null_mut(),
                            bind_info: ptr::null_mut(),
                        };
                        unsafe {
                            cpp::duckdb_vx_expr_get_bound_function(self.as_ptr(), &raw mut out)
                        };

                        let children = if out.children_count == 0 {
                            &[]
                        } else {
                            unsafe { std::slice::from_raw_parts(out.children, out.children_count) }
                        };

                        let expr = self;
                        ExpressionClass::BoundFunction(BoundFunction {
                            children,
                            expr,
                            scalar_function: unsafe { ScalarFunction::borrow(out.scalar_function) },
                        })
                    }
                }
                cpp::DUCKDB_VX_EXPR_CLASS::DUCKDB_VX_EXPR_CLASS_BOUND_AGGREGATE => {
                    let aggregate_function = unsafe {
                        let ptr = cpp::duckdb_vx_expr_get_bound_aggregate_function(self.as_ptr());
                        AggregateFunction::borrow(ptr)
                    };
                    ExpressionClass::BoundAggregate(BoundAggregate { aggregate_function })
                }
                cpp::DUCKDB_VX_EXPR_CLASS::DUCKDB_VX_EXPR_CLASS_BOUND_REF => {
                    ExpressionClass::BoundRef
                }
                _ => {
                    return None;
                }
            },
        )
    }
}

pub enum ExpressionClass<'a> {
    BoundColumnRef(BoundColumnRef),
    BoundConstant(BoundConstant<'a>),
    BoundComparison(BoundComparison<'a>),
    BoundConjunction(BoundConjunction<'a>),
    BoundBetween(BoundBetween<'a>),
    BoundOperator(BoundOperator<'a>),
    BoundFunction(BoundFunction<'a>),
    BoundCast(BoundCast<'a>),
    BoundAggregate(BoundAggregate<'a>),
    /// Column inside ExpressionFilter for expression pushed down to Vortex.
    BoundRef,
}

pub struct BoundCast<'a> {
    pub child: &'a ExpressionRef,
    pub can_throw: bool,
}

pub struct BoundColumnRef {
    pub index: u64,
}

pub struct BoundAggregate<'a> {
    pub aggregate_function: &'a AggregateFunctionRef,
}

pub struct BoundConstant<'a> {
    pub value: &'a ValueRef,
}

pub struct BoundComparison<'a> {
    pub left: &'a ExpressionRef,
    pub right: &'a ExpressionRef,
    pub op: cpp::DUCKDB_VX_EXPR_TYPE,
}

pub struct BoundBetween<'a> {
    pub input: &'a ExpressionRef,
    pub lower: &'a ExpressionRef,
    pub upper: &'a ExpressionRef,
    pub lower_inclusive: bool,
    pub upper_inclusive: bool,
}

pub struct BoundConjunction<'a> {
    children: &'a [cpp::duckdb_vx_expr],
    pub op: cpp::DUCKDB_VX_EXPR_TYPE,
}

impl<'a> BoundConjunction<'a> {
    /// Returns the children expressions of the bound conjunction.
    pub fn children(&self) -> impl Iterator<Item = &'a ExpressionRef> + 'a {
        self.children
            .iter()
            .map(|&child| unsafe { Expression::borrow(child) })
    }
}

pub struct BoundOperator<'a> {
    children: &'a [cpp::duckdb_vx_expr],
    pub op: cpp::DUCKDB_VX_EXPR_TYPE,
}

impl<'a> BoundOperator<'a> {
    /// Returns the children expressions of the bound operator.
    pub fn children(&self) -> impl Iterator<Item = &'a ExpressionRef> + 'a {
        self.children
            .iter()
            .map(|&child| unsafe { Expression::borrow(child) })
    }
}

pub struct BoundFunction<'a> {
    children: &'a [cpp::duckdb_vx_expr],
    expr: &'a ExpressionRef,
    pub scalar_function: &'a ScalarFunctionRef,
}

impl<'a> BoundFunction<'a> {
    pub fn struct_index(&self) -> usize {
        // SAFETY: this wrapper borrows a live BoundFunctionExpression.
        unsafe { cpp::duckdb_vx_struct_index(self.expr.as_ptr()) }
    }

    /// Returns the children expressions of the bound function.
    pub fn children(&self) -> impl Iterator<Item = &'a ExpressionRef> + 'a {
        self.children
            .iter()
            .map(|&child| unsafe { Expression::borrow(child) })
    }

    /// If this bound function is an "optional" or "selectivity optional"
    /// filter, return child expression inside optional filter.
    pub fn optional(&self) -> Option<&'a ExpressionRef> {
        let ptr = unsafe { cpp::duckdb_vx_expr_get_bound_optional(self.expr.as_ptr()) };
        if ptr.is_null() {
            return None;
        }
        Some(unsafe { Expression::borrow(ptr) })
    }

    /// If this bound function is an dynamic filter, return child expression
    /// inside dynamic filter.
    pub fn dynamic(&self) -> Option<DynamicFilter> {
        let mut out = cpp::duckdb_vx_table_filter_dynamic {
            data: ptr::null_mut(),
            comparison_type: cpp::DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_INVALID,
        };
        unsafe { cpp::duckdb_vx_expr_get_bound_dynamic(self.expr.as_ptr(), &raw mut out) };
        if out.data.is_null() {
            return None;
        }
        Some(DynamicFilter {
            data: unsafe { DynamicFilterData::own(out.data) },
            operator: out.comparison_type,
        })
    }
}
