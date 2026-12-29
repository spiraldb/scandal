use crate::table::*;
use crate::toy::*;
pub struct Shape {
    pub files: usize,
    pub groups: usize,
    pub pages: usize,
    pub page_rows: usize,
    pub open: bool,
    pub layout: Layout,
    /// Columns that nothing filters on are one leaf a group, with an index to refine it by.
    pub refine: bool,
    /// Bytes per page of each column.
    pub pads: [u64; 6],
}

pub fn build(
    seed: u64,
    shape: Shape,
    mut cell: impl FnMut(&mut Rng, usize, usize) -> V,
) -> (Table, Toy) {
    let mut rng = Rng::new(seed);
    let group_rows = shape.pages * shape.page_rows;
    let rows = shape.files * shape.groups * group_rows;
    let columns = (0..COLUMNS)
        .map(|f| {
            (0..rows)
                .map(|r| {
                    Some(if f <= P {
                        cell(&mut rng, f, r)
                    } else {
                        any_value(&mut rng, f)
                    })
                })
                .collect()
        })
        .collect();
    let table = Table {
        rows,
        columns,
        null_roots: None,
    };
    let options = Options {
        file_rows: vec![shape.groups * group_rows; shape.files],
        layout: shape.layout,
        open: vec![shape.open; shape.files],
        group_rows,
        even_groups: true,
        columns: std::array::from_fn(|f| ColumnOptions {
            paging: if shape.refine && f != A {
                Paging::Refine
            } else {
                Paging::Pages
            },
            dict: Dict::None,
            null_entry: false,
            superset: false,
            page_rows: shape.page_rows,
            even: true,
            group_zones: if f < LEAVES {
                Place::Resident
            } else {
                Place::Absent
            },
            page_zones: if f < LEAVES {
                Place::Resident
            } else {
                Place::Absent
            },
            pad: shape.pads.get(f).copied().unwrap_or(0),
        }),
        deletes: Place::Absent,
        deletes_on_groups: false,
        delete_one_in: 1,
        sloppy: false,
        bare_root: false,
        null_roots: false,
        twins: false,
    };
    let toy = Toy::write(&table, options, &mut rng);
    (table, toy)
}

pub fn cell(rng: &mut Rng, field: usize, row: usize) -> V {
    match field {
        ID => V::I(id(row)),
        A => V::I(rng.below(1000) as i64),
        B => V::I(rng.below(1_000_000) as i64),
        F => V::F((rng.below(1000) as f64).to_bits()),
        S => V::S("s".into()),
        _ => V::S("payload".into()),
    }
}
