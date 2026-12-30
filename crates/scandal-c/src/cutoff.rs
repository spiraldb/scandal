//! Monotone host bounds are live inputs to the existing scan predicate.
use super::{Handle, State};
use parking_lot::Mutex;
use std::sync::Arc;
use vortex_array::dtype::DType;
use vortex_array::scalar::ScalarValue;
use vortex_array::scalar_fn::builtin::operators::CompareOperator;
use vortex_buffer::{BufferString, ByteBuffer};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure};
use vortex_expr::{Expression, col, lit, not_eq};
use vortex_functions::expr::dynamic;

pub(super) struct Cutoff {
    pub index: usize,
    descending: bool,
    value: Arc<Mutex<Option<ScalarValue>>>,
    utf8: bool,
}

impl Cutoff {
    pub fn predicate(&mut self, name: &str, dtype: &DType) -> VortexResult<Expression> {
        self.utf8 = match dtype {
            DType::Binary(_) => false,
            DType::Utf8(_) => true,
            _ => vortex_bail!("expected a string or binary order key, got {dtype}"),
        };
        if self.utf8 {
            let mut current = self.value.lock();
            if let Some(ScalarValue::Binary(b)) = current.as_ref() {
                *current = Some(ScalarValue::Utf8(BufferString::try_from(b.clone())?));
            }
        }
        let shared = Arc::clone(&self.value);
        Ok(dynamic(
            if self.descending {
                CompareOperator::Gte
            } else {
                CompareOperator::Lte
            },
            move || shared.lock().clone(),
            dtype.clone(),
            true,
            col(name.to_owned()),
        ))
    }

    fn update(&self, bytes: &[u8]) -> VortexResult<()> {
        let mut current = self.value.lock();
        let previous = match current.as_ref() {
            Some(ScalarValue::Binary(b)) => Some(b.as_slice()),
            Some(ScalarValue::Utf8(s)) => Some(s.as_bytes()),
            _ => None,
        };
        if let Some(old) = previous {
            vortex_ensure!(
                if self.descending {
                    bytes >= old
                } else {
                    bytes <= old
                },
                "order bound cannot widen"
            );
        }
        let b = ByteBuffer::copy_from(bytes);
        *current = Some(if self.utf8 {
            ScalarValue::Utf8(BufferString::try_from(b)?)
        } else {
            ScalarValue::Binary(b)
        });
        Ok(())
    }
}

/// # Safety
/// A non-null pointer must refer to len readable bytes for this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_text_bound(
    h: &mut Handle,
    i: usize,
    descending: i32,
    bytes: *const u8,
    len: usize,
) -> i32 {
    h.call(|h| {
        vortex_ensure!(
            i < h.names.len() && len <= isize::MAX as usize && (!bytes.is_null() || len == 0),
            "invalid text bound"
        );
        let descending = descending != 0;
        if h.cutoff.is_none() {
            vortex_ensure!(
                matches!(h.state, State::Opening(_)),
                "register bound before stepping"
            );
            h.filters.push(super::Filter::Cutoff(i));
        }
        let cutoff = h.cutoff.get_or_insert_with(|| Cutoff {
            index: i,
            descending,
            value: Arc::default(),
            utf8: false,
        });
        vortex_ensure!(
            i == cutoff.index && descending == cutoff.descending,
            "order key changed"
        );
        if !bytes.is_null() {
            // SAFETY: the caller provides a readable slice and we copy it now.
            cutoff.update(unsafe { std::slice::from_raw_parts(bytes, len) })?;
        }
        Ok(0)
    })
}

pub(super) fn nonempty(name: &str, dtype: &DType) -> VortexResult<Expression> {
    let empty = match dtype {
        DType::Utf8(_) => lit(""),
        DType::Binary(_) => lit(ByteBuffer::empty()),
        _ => vortex_bail!("nonempty requires text or binary"),
    };
    Ok(not_eq(col(name.to_owned()), empty))
}

#[unsafe(no_mangle)]
pub extern "C" fn scandal_nonempty(h: &mut Handle, i: usize) -> i32 {
    h.call(|h| {
        vortex_ensure!(
            i < h.names.len() && matches!(h.state, State::Opening(_)),
            "invalid nonempty condition"
        );
        h.filters.push(super::Filter::Nonempty(i));
        Ok(0)
    })
}
