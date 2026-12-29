//! Keep neighbouring seeds together since many generators cycle through modes.
//! For a single seed, run the module with SCANDAL_SEED and SCANDAL_CASE_COUNT=1.

macro_rules! tests {
    ($name:ident, $default:literal) => {
        shards::tests!($name, {
            let setting = |name, default: u64| {
                std::env::var(name)
                    .ok()
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(default)
            };
            let first = setting("SCANDAL_SEED", 0);
            first..first + setting("SCANDAL_CASE_COUNT", $default)
        });
    };
    ($name:ident, $range:expr) => {
        shards::tests!($name, $range, part_0 0, part_1 1, part_2 2, part_3 3,
            part_4 4, part_5 5, part_6 6, part_7 7);
    };
    ($name:ident, $range:expr, $($test:ident $index:literal),+) => {
        mod $name {
            $(
                #[test]
                fn $test() {
                    let seeds = $range;
                    let count = seeds.end - seeds.start;
                    // Put the remainder first so a single seed always runs in part_0.
                    let start = |i| seeds.start + count / 8 * i + (count % 8).min(i);
                    let range = start($index)..start($index + 1);
                    if !range.is_empty() {
                        super::$name(range);
                    }
                }
            )+
        }
    };
}

pub(crate) use tests;
