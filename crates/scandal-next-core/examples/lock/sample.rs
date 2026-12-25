//! A sampler of where the process is, for looking at the cost of the core. Set `LOCK_SAMPLE` to a file.

use std::fmt::Write;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

const DEPTH: usize = 24;
const MOST: usize = 1 << 16;
static STACKS: [[AtomicUsize; DEPTH]; MOST] = [const { [const { AtomicUsize::new(0) }; DEPTH] }; MOST];
static AT: AtomicUsize = AtomicUsize::new(0);

#[repr(C)]
struct Time {
    sec: i64,
    usec: i64,
}

#[repr(C)]
struct Timer {
    interval: Time,
    value: Time,
}

#[repr(C)]
struct Action {
    handler: usize,
    mask: [u64; 16],
    flags: i32,
    restorer: usize,
}

unsafe extern "C" {
    fn sigaction(signal: i32, action: *const Action, old: *mut Action) -> i32;
    fn setitimer(which: i32, new: *const Timer, old: *mut Timer) -> i32;
}

extern "C" fn on(_signal: i32, _info: *mut u8, context: *mut u8) {
    let slot = AT.fetch_add(1, Relaxed);
    if slot >= MOST {
        return;
    }
    let register = |at: usize| unsafe { *(context.add(40 + at * 8) as *const usize) };
    let (mut frame, stack, pc) = (register(10), register(15), register(16));
    STACKS[slot][0].store(pc, Relaxed);
    for depth in 1..DEPTH {
        if frame < stack || frame > stack + (1 << 20) || frame % 8 != 0 {
            break;
        }
        let (next, back) = unsafe { (*(frame as *const usize), *((frame + 8) as *const usize)) };
        STACKS[slot][depth].store(back, Relaxed);
        if next <= frame {
            break;
        }
        frame = next;
    }
}

pub fn start() {
    let action = Action { handler: on as usize, mask: [0; 16], flags: 4 | 0x1000_0000, restorer: 0 };
    let every = || Time { sec: 0, usec: 500 };
    unsafe {
        sigaction(27, &action, std::ptr::null_mut());
        setitimer(2, &Timer { interval: every(), value: every() }, std::ptr::null_mut());
    }
}

pub fn dump(path: &str) {
    let maps = std::fs::read_to_string("/proc/self/maps").unwrap();
    let base = usize::from_str_radix(maps.split('-').next().unwrap(), 16).unwrap();
    let mut out = String::new();
    for stack in STACKS.iter().take(AT.load(Relaxed).min(MOST)) {
        for pc in stack.iter().map(|pc| pc.load(Relaxed)).take_while(|pc| *pc != 0) {
            write!(out, "{:x} ", pc.wrapping_sub(base)).unwrap();
        }
        out.push('\n');
    }
    std::fs::write(path, out).unwrap();
}
