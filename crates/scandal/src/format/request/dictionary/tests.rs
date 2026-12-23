use super::{
    ColumnSelection, DictionaryLayout, DictionaryPolicy, DictionaryPreference, FieldOrdinal,
};
use vortex_array::dtype::{DType, Nullability, PType};

#[test]
fn dictionary_hints_and_masks_take_precedence_over_projection_cost() {
    let selected = FieldOrdinal(1);
    let other = FieldOrdinal(0);
    let fields = ColumnSelection::from_indices(vec![selected]);
    let policy = |random_access| DictionaryPolicy::Projection {
        hints: fields.clone(),
        random_access,
    };
    let only = DictionaryPolicy::Only(fields.clone());
    let dtype = DType::Primitive(PType::I64, Nullability::Nullable);
    let cheap = DictionaryLayout {
        rows: 100,
        uncompressed_bytes: Some(800),
        code_width: 4,
        independent_codes: true,
        null_free: true,
    };
    let expensive = DictionaryLayout {
        uncompressed_bytes: Some(801),
        ..cheap
    };
    assert!(policy(false).retain(other, &dtype, cheap));
    assert!(!only.retain(other, &dtype, cheap));
    assert!(!policy(false).retain(other, &dtype, expensive));
    assert!(policy(true).retain(other, &dtype, expensive));
    for layout in [
        DictionaryLayout {
            independent_codes: false,
            ..cheap
        },
        DictionaryLayout {
            null_free: false,
            ..cheap
        },
        DictionaryLayout {
            uncompressed_bytes: None,
            ..cheap
        },
    ] {
        assert!(!policy(true).retain(other, &dtype, layout));
        assert!(policy(false).retain(selected, &dtype, layout));
        assert!(only.retain(selected, &dtype, layout));
    }
}

#[test]
fn split_plans_and_dictionary_decoding_have_distinct_projection_costs() {
    let field = FieldOrdinal(0);
    let hints = ColumnSelection::from_indices(vec![FieldOrdinal(1)]);
    let projection = |random_access| DictionaryPolicy::Projection {
        hints: hints.clone(),
        random_access,
    };
    let layout = DictionaryLayout {
        rows: 100,
        uncompressed_bytes: Some(400),
        code_width: 4,
        independent_codes: true,
        null_free: true,
    };
    let fixed = DType::Primitive(PType::I64, Nullability::Nullable);
    let text = DType::Utf8(Nullability::Nullable);
    let binary = DType::Binary(Nullability::Nullable);
    let flat = DictionaryPreference::default();
    let both = DictionaryPreference {
        split_plan: true,
        preserve_on_decode: true,
    };
    assert!(projection(false).retain(field, &fixed, layout));
    assert_eq!(projection(false).preference(field, &fixed, layout), flat);
    assert_eq!(
        projection(true).preference(field, &fixed, layout),
        DictionaryPreference {
            split_plan: true,
            preserve_on_decode: false,
        }
    );
    assert_eq!(projection(false).preference(field, &text, layout), both);
    let dependent = DictionaryLayout {
        independent_codes: false,
        ..layout
    };
    for dtype in [&text, &binary] {
        assert_eq!(
            projection(false).preference(field, dtype, dependent),
            DictionaryPreference {
                split_plan: false,
                preserve_on_decode: true,
            }
        );
    }
    let selected = FieldOrdinal(1);
    let only = DictionaryPolicy::Only(hints.clone());
    assert_eq!(only.preference(field, &text, layout), flat);
    for policy in [only, projection(false)] {
        assert_eq!(policy.preference(selected, &fixed, dependent), both);
    }
}
