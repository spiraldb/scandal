#[derive(Clone, Copy)]
pub(super) struct Token {
    pub(super) trailer_mask: u32,
    pub(super) base: u16,
    pub(super) consumed: u8,
    pub(super) produced: u8,
}

// Extended literals always fail the wide loop's offset >= length check.
// Inline literals use a valid history distance once 64 bytes have been produced.
pub(super) const TOKENS: [Token; 256] = {
    let mut tokens = [Token {
        trailer_mask: 0,
        base: 0,
        consumed: 0,
        produced: u8::MAX,
    }; 256];
    let mut tag = 0u8;
    loop {
        let kind = tag & 3;
        let len = (tag >> 2) + 1;
        if kind != 0 {
            let width = 1u8 << (kind - 1);
            tokens[tag as usize] = Token {
                trailer_mask: u32::MAX >> (32 - width * 8),
                base: if kind == 1 {
                    ((tag >> 5) as u16) << 8
                } else {
                    0
                },
                consumed: 1 + width,
                produced: if kind == 1 { 4 + ((tag >> 2) & 7) } else { len },
            };
        } else if len <= 60 {
            tokens[tag as usize] = Token {
                trailer_mask: 0,
                base: 64,
                consumed: 1 + len,
                produced: len,
            };
        }
        if tag == u8::MAX {
            break;
        }
        tag += 1;
    }
    tokens
};
