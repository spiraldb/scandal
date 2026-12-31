#[derive(Clone, Copy)]
pub(super) struct Token {
    pub(super) trailer_mask: u32,
    pub(super) base: u16,
    pub(super) produced: u8,
}

// Resolve the next input position independently of the wider token lookup.
pub(super) const CONSUMED: [u8; 256] = {
    let mut sizes = [0; 256];
    let mut tag = 0u8;
    loop {
        sizes[tag as usize] = match tag & 3 {
            0 => 2 + (tag >> 2),
            kind => 1 + (1 << (kind - 1)),
        };
        if tag == u8::MAX {
            break;
        }
        tag += 1;
    }
    sizes
};

// Extended literals always fail the wide loop's offset >= length check.
// Inline literals use a valid history distance once 64 bytes have been produced.
pub(super) const TOKENS: [Token; 256] = {
    let mut tokens = [Token {
        trailer_mask: 0,
        base: 0,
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
                produced: if kind == 1 { 4 + ((tag >> 2) & 7) } else { len },
            };
        } else if len <= 60 {
            tokens[tag as usize] = Token {
                trailer_mask: 0,
                base: 64,
                produced: len,
            };
        }
        if tag == u8::MAX {
            break;
        }
        tag += 1;
    }
    // Route full-length COPY_2 through the run decoder with a zero offset.
    tokens[254].trailer_mask = 0;
    tokens
};
