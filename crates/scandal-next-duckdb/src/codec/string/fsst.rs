//! Pure-Rust FSST symbol table importer and decompressor (`libfsst.cpp`).

use vortex_error::{VortexResult, vortex_ensure};

use super::super::bitpack::read_u64_le_infallible;

const FSST_VERSION: u64 = 20_190_218;
const FSST_ESC: u8 = 255;
const FSST_CORRUPT: u64 = 32_774_747_032_022_883;

/// Result of importing a serialized DuckDB FSST symbol table (`duckdb_fsst_import`).
#[derive(Clone, Debug)]
pub enum FsstImport {
    Loaded {
        table: Box<FsstSymbolTable>,
        consumed: usize,
    },
    VersionMismatch,
}

/// Pure-Rust FSST symbol table (`libfsst.cpp:441` & `fsst.h:170`, zero `unsafe`).
#[derive(Clone, Debug)]
pub struct FsstSymbolTable {
    zero_terminated: bool,
    lens: [u8; 255],
    symbols: [[u8; 8]; 255],
}

impl FsstSymbolTable {
    /// Imports a serialized FSST symbol table from `buf`.
    pub fn import(buf: &[u8]) -> VortexResult<FsstImport> {
        vortex_ensure!(
            buf.len() >= 17,
            "FSST symbol table buffer too short ({} < 17)",
            buf.len()
        );
        let version = read_u64_le_infallible(buf, 0);
        if (version >> 32) != FSST_VERSION {
            return Ok(FsstImport::VersionMismatch);
        }
        let zero_terminated = (buf[8] & 1) != 0;
        let mut len_histo = [0u8; 8];
        len_histo.copy_from_slice(&buf[9..17]);

        let mut lens = [8u8; 255];
        let mut symbols = [FSST_CORRUPT.to_le_bytes(); 255];
        lens[0] = 1;
        symbols[0] = [0u8; 8];

        let mut code = usize::from(zero_terminated);
        if zero_terminated {
            vortex_ensure!(
                len_histo[0] > 0,
                "Corrupt zeroTerminated FSST lenHisto[0]=0"
            );
            len_histo[0] -= 1;
        }

        let mut pos = 17usize;
        for l in 1..=8usize {
            let hist_idx = l & 7;
            let count = usize::from(len_histo[hist_idx]);
            #[expect(clippy::cast_possible_truncation)]
            let sym_len = (hist_idx + 1) as u8;
            for _ in 0..count {
                vortex_ensure!(code < 255, "FSST symbol table exceeds 255 symbols");
                lens[code] = sym_len;
                let mut sym = [0u8; 8];
                let sl = usize::from(sym_len);
                vortex_ensure!(
                    pos + sl <= buf.len(),
                    "FSST symbol bytes out of bounds ({pos} + {sl} > {})",
                    buf.len()
                );
                sym[..sl].copy_from_slice(&buf[pos..pos + sl]);
                pos += sl;
                symbols[code] = sym;
                code += 1;
            }
        }

        Ok(FsstImport::Loaded {
            table: Box::new(Self {
                zero_terminated,
                lens,
                symbols,
            }),
            consumed: pos,
        })
    }

    /// Decompresses `compressed` into `out` (clearing `out` first).
    pub fn decompress(&self, compressed: &[u8], out: &mut Vec<u8>) -> VortexResult<()> {
        out.clear();
        out.reserve(compressed.len() * 3);
        let mut pos_in = 0usize;
        while pos_in < compressed.len() {
            let code = compressed[pos_in];
            pos_in += 1;
            if code < FSST_ESC {
                let idx = usize::from(code);
                let sl = usize::from(self.lens[idx]);
                out.extend_from_slice(&self.symbols[idx][..sl]);
            } else {
                vortex_ensure!(
                    pos_in < compressed.len(),
                    "Truncated FSST escape sequence at end of compressed string"
                );
                out.push(compressed[pos_in]);
                pos_in += 1;
            }
        }
        let _ = self.zero_terminated;
        Ok(())
    }
}

#[inline]
pub(super) const fn align8(val: usize) -> usize {
    (val + 7) & !7
}
