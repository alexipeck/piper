//! Piper's own unbounded multi-producer multi-consumer queue.
//!
//! The queue is a linked list of fixed-size blocks, the same shape as the
//! unbounded flavour of crossbeam-channel: producers claim a slot by advancing
//! the tail index with a compare-and-swap, consumers claim one by advancing the
//! head index, and a slot's state bits hand it from its writer to its reader.
//! It differs where an unbatched Piper link spends its time:
//!
//! - While the queue is short, a drained block is reset and reused instead of
//!   being freed and a fresh one allocated and zeroed, so a link whose
//!   consumer keeps up cycles through the same block or two.
//! - Taking an item never issues a full memory barrier. The store-load
//!   ordering a sleeping receiver needs is paid only on the path that sleeps.
//! - A send looks at one counter to learn that no receiver is asleep, and a
//!   wake-up removes the receiver from that count at once, so a burst of sends
//!   pays for one wake-up per sleeping receiver, not one per item.
//!
//! Status: an experiment, not part of the build. Measured on 2026-11-28 it
//! did not beat crossbeam-channel inside a pipeline; the ledger entry of that
//! date has the numbers. Block reuse is switched off here (`REUSE_BACKLOG` is
//! 0) because it made pipelines slower; set it to `2 * LAP` to turn it on.
//!
//! Order is first-in first-out across all producers (the order in which sends
//! claimed their slots), which the epoch markers rely on.

use parking_lot::Mutex;
use std::collections::VecDeque;
use std::thread::{self, Thread};
use std::alloc::{self, Layout};
use std::cell::UnsafeCell;
use std::mem::MaybeUninit;
use std::ptr;
use std::sync::atomic::{AtomicBool, AtomicPtr, AtomicUsize, Ordering};
use std::time::Instant;

/// Slot state: the value has been written.
const WRITE: usize = 1;
/// Slot state: the value has been read.
const READ: usize = 2;
/// Slot state: the block is being retired; the reader of this slot continues.
const DESTROY: usize = 4;

/// Indices advance by `LAP` per block: `BLOCK_CAP` slots plus one value that
/// means "the next block is being installed, wait".
const LAP: usize = 64;
const BLOCK_CAP: usize = LAP - 1;
/// Index bits below this are flags.
const SHIFT: usize = 1;
/// Head index flag: the head block is not the tail block, so the queue cannot
/// be empty and the tail need not be read.
const HAS_NEXT: usize = 1;
/// Retired blocks kept for reuse.
const SPARES: usize = 4;

#[repr(align(128))]
struct CachePadded<T>(T);

struct Backoff {
    step: u32,
}

impl Backoff {
    const SPIN_LIMIT: u32 = 6;
    const YIELD_LIMIT: u32 = 10;

    fn new() -> Self {
        Self { step: 0 }
    }

    /// Backs off after losing a race to another thread that made progress.
    #[inline]
    fn spin(&mut self) {
        for _ in 0..1u32 << self.step.min(Self::SPIN_LIMIT) {
            std::hint::spin_loop();
        }
        if self.step <= Self::SPIN_LIMIT {
            self.step += 1;
        }
    }

    /// Backs off while waiting for another thread to finish a step.
    #[inline]
    fn snooze(&mut self) {
        if self.step <= Self::SPIN_LIMIT {
            for _ in 0..1u32 << self.step {
                std::hint::spin_loop();
            }
        } else {
            std::thread::yield_now();
        }
        if self.step <= Self::YIELD_LIMIT {
            self.step += 1;
        }
    }

    fn is_completed(&self) -> bool {
        self.step > Self::YIELD_LIMIT
    }
}

struct Slot<T> {
    value: UnsafeCell<MaybeUninit<T>>,
    state: AtomicUsize,
}

impl<T> Slot<T> {
    fn wait_write(&self) {
        let mut backoff = Backoff::new();
        while self.state.load(Ordering::Acquire) & WRITE == 0 {
            backoff.snooze();
        }
    }
}

struct Block<T> {
    next: AtomicPtr<Block<T>>,
    slots: [Slot<T>; BLOCK_CAP],
}

impl<T> Block<T> {
    fn alloc() -> *mut Self {
        let layout = Layout::new::<Self>();
        // SAFETY: the layout is not zero-sized (it holds an `AtomicPtr`), and
        // all-zero bytes are a valid `Block`: a null `next`, zero slot states
        // and uninitialised values.
        let block = unsafe { alloc::alloc_zeroed(layout) }.cast::<Self>();
        if block.is_null() {
            alloc::handle_alloc_error(layout);
        }
        block
    }

    /// # Safety
    /// `block` came from `alloc` and nothing refers to it any more.
    unsafe fn dealloc(block: *mut Self) {
        // SAFETY: same layout as in `alloc`; a block has no destructor.
        unsafe { alloc::dealloc(block.cast(), Layout::new::<Self>()) }
    }

    /// # Safety
    /// `block` is alive, and a producer has claimed its last slot.
    unsafe fn wait_next(block: *mut Self) -> *mut Self {
        let mut backoff = Backoff::new();
        loop {
            // SAFETY: the caller guarantees the block is alive.
            let next = unsafe { (*block).next.load(Ordering::Acquire) };
            if !next.is_null() {
                return next;
            }
            backoff.snooze();
        }
    }
}

struct Position<T> {
    index: AtomicUsize,
    block: AtomicPtr<Block<T>>,
}

/// State that is read on every operation but written only when an endpoint is
/// created or dropped or a receiver goes to sleep.
struct Control {
    /// Receivers waiting for an item that no sender has woken yet.
    sleeping: AtomicUsize,
    senders: AtomicUsize,
    receivers: AtomicUsize,
    senders_gone: AtomicBool,
    receivers_gone: AtomicBool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TryRecv {
    Empty,
    Closed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RecvDeadline {
    Timeout,
    Closed,
}

struct Sleepers {
    /// Ticket and thread of each sleeping receiver.
    waiting: VecDeque<(u64, Thread)>,
    next_ticket: u64,
}

pub(super) struct Queue<T> {
    head: CachePadded<Position<T>>,
    tail: CachePadded<Position<T>>,
    control: CachePadded<Control>,
    spares: CachePadded<[AtomicPtr<Block<T>>; SPARES]>,
    /// Receivers that are asleep, oldest first. `Control::sleeping` mirrors
    /// its length.
    sleepers: Mutex<Sleepers>,
}

// SAFETY: the queue hands each value from exactly one sender to exactly one
// receiver, so it is as thread-safe as sending `T` between threads.
unsafe impl<T: Send> Send for Queue<T> {}
unsafe impl<T: Send> Sync for Queue<T> {}

impl<T> Queue<T> {
    /// A queue with one sender and one receiver registered.
    pub(super) fn new() -> Self {
        let first = Block::<T>::alloc();
        Self {
            head: CachePadded(Position {
                index: AtomicUsize::new(0),
                block: AtomicPtr::new(first),
            }),
            tail: CachePadded(Position {
                index: AtomicUsize::new(0),
                block: AtomicPtr::new(first),
            }),
            control: CachePadded(Control {
                sleeping: AtomicUsize::new(0),
                senders: AtomicUsize::new(1),
                receivers: AtomicUsize::new(1),
                senders_gone: AtomicBool::new(false),
                receivers_gone: AtomicBool::new(false),
            }),
            spares: CachePadded(std::array::from_fn(|_| AtomicPtr::new(ptr::null_mut()))),
            sleepers: Mutex::new(Sleepers {
                waiting: VecDeque::new(),
                next_ticket: 0,
            }),
        }
    }

    /// A drained block is kept for reuse only while fewer than this many
    /// index steps separate the head from the tail.
    const REUSE_BACKLOG: usize = 0;

    fn acquire_block(&self) -> *mut Block<T> {
        for spare in self.spares.0.iter() {
            if !spare.load(Ordering::Relaxed).is_null() {
                let block = spare.swap(ptr::null_mut(), Ordering::Acquire);
                if !block.is_null() {
                    return block;
                }
            }
        }
        Block::alloc()
    }

    /// # Safety
    /// `block` is alive and no thread refers to it any more.
    unsafe fn release_block(&self, block: *mut Block<T>) {
        // SAFETY: the caller guarantees exclusive access to the block.
        unsafe {
            (*block).next.store(ptr::null_mut(), Ordering::Relaxed);
            for slot in (*block).slots.iter() {
                slot.state.store(0, Ordering::Relaxed);
            }
        }
        for spare in self.spares.0.iter() {
            if spare
                .compare_exchange(ptr::null_mut(), block, Ordering::Release, Ordering::Relaxed)
                .is_ok()
            {
                return;
            }
        }
        // SAFETY: as above; the block was not handed to anyone.
        unsafe { Block::dealloc(block) }
    }

    /// Retires a block whose last slot has been claimed by a reader, starting
    /// at slot `start`. If a reader of an earlier slot is still at work, that
    /// reader finishes the job.
    ///
    /// # Safety
    /// `block` is alive, its last slot has been read by the caller's chain of
    /// readers, and slots before `start` have been read.
    unsafe fn retire_block(&self, block: *mut Block<T>, start: usize) {
        // The last slot needs no flag: its reader began the retirement.
        for index in start..BLOCK_CAP - 1 {
            // SAFETY: the block is alive until every slot has been read.
            let slot = unsafe { (*block).slots.get_unchecked(index) };
            if slot.state.load(Ordering::Acquire) & READ == 0
                && slot.state.fetch_or(DESTROY, Ordering::AcqRel) & READ == 0
            {
                return;
            }
        }
        // Reuse is limited to short queues: behind a long backlog a reused
        // block would be written far from where it was read. Measured, reuse
        // did not pay on short queues either (a reused block's lines sit in
        // the consumer's cache when the producer writes them), which is why
        // `REUSE_BACKLOG` is 0.
        let head = self.head.0.index.load(Ordering::Relaxed);
        let tail = self.tail.0.index.load(Ordering::Relaxed);
        let backlog = (tail >> SHIFT).wrapping_sub(head >> SHIFT);
        // SAFETY: every slot has been read and no reader is still in the block.
        unsafe {
            if backlog < Self::REUSE_BACKLOG {
                self.release_block(block);
            } else {
                Block::dealloc(block);
            }
        }
    }

    /// Appends `value`, or hands it back if every receiver is gone.
    pub(super) fn send(&self, value: T) -> Result<(), T> {
        if self.control.0.receivers_gone.load(Ordering::Relaxed) {
            return Err(value);
        }
        let mut backoff = Backoff::new();
        let mut tail = self.tail.0.index.load(Ordering::Acquire);
        let mut block = self.tail.0.block.load(Ordering::Acquire);
        let mut next_block: *mut Block<T> = ptr::null_mut();

        loop {
            let offset = (tail >> SHIFT) % LAP;

            // Another producer claimed the block's last slot and is installing
            // the next block.
            if offset == BLOCK_CAP {
                backoff.snooze();
                tail = self.tail.0.index.load(Ordering::Acquire);
                block = self.tail.0.block.load(Ordering::Acquire);
                continue;
            }

            // About to claim the last slot: have the next block ready so the
            // other producers wait as briefly as possible.
            if offset + 1 == BLOCK_CAP && next_block.is_null() {
                next_block = self.acquire_block();
            }

            // `block` was loaded after `tail`, and the tail block only changes
            // while the index sits on the wait value, so a successful
            // compare-and-swap proves `block` is the block of `tail`.
            match self.tail.0.index.compare_exchange_weak(
                tail,
                tail + (1 << SHIFT),
                Ordering::SeqCst,
                Ordering::Acquire,
            ) {
                // SAFETY: the slot at `offset` of `block` is now ours alone,
                // and the block stays alive until that slot has been read,
                // which waits for the WRITE flag set below.
                Ok(_) => unsafe {
                    if offset + 1 == BLOCK_CAP {
                        self.tail.0.block.store(next_block, Ordering::Release);
                        self.tail.0.index.fetch_add(1 << SHIFT, Ordering::Release);
                        (*block).next.store(next_block, Ordering::Release);
                        next_block = ptr::null_mut();
                    }
                    let slot = (*block).slots.get_unchecked(offset);
                    slot.value.get().write(MaybeUninit::new(value));
                    slot.state.fetch_or(WRITE, Ordering::Release);
                    break;
                },
                Err(current) => {
                    tail = current;
                    block = self.tail.0.block.load(Ordering::Acquire);
                    backoff.spin();
                }
            }
        }

        if !next_block.is_null() {
            // SAFETY: the block was acquired above and never installed.
            unsafe { self.release_block(next_block) }
        }

        // Pairs with the receiver that registers in `sleeping` and then looks
        // at the tail: one of the two sees the other.
        if self.control.0.sleeping.load(Ordering::SeqCst) != 0 {
            self.wake_one();
        }
        Ok(())
    }

    #[cold]
    fn wake_one(&self) {
        // Under the lock every registered receiver is asleep or about to be,
        // so removing one and unparking it wakes exactly that receiver. The
        // sends that follow see the count already lowered and do not pay for a
        // wake-up the receiver has not had time to act on yet.
        let woken = {
            let mut sleepers = self.sleepers.lock();
            let woken = sleepers.waiting.pop_front();
            self.control
                .0
                .sleeping
                .store(sleepers.waiting.len(), Ordering::SeqCst);
            woken
        };
        if let Some((_, thread)) = woken {
            thread.unpark();
        }
    }

    pub(super) fn try_recv(&self) -> Result<T, TryRecv> {
        let mut backoff = Backoff::new();
        let mut head = self.head.0.index.load(Ordering::Acquire);
        let mut block = self.head.0.block.load(Ordering::Acquire);

        loop {
            let offset = (head >> SHIFT) % LAP;

            // Another consumer claimed the block's last slot and is moving the
            // head to the next block.
            if offset == BLOCK_CAP {
                backoff.snooze();
                head = self.head.0.index.load(Ordering::Acquire);
                block = self.head.0.block.load(Ordering::Acquire);
                continue;
            }

            let mut new_head = head + (1 << SHIFT);

            if new_head & HAS_NEXT == 0 {
                let tail = self.tail.0.index.load(Ordering::SeqCst);

                if head >> SHIFT == tail >> SHIFT {
                    if !self.control.0.senders_gone.load(Ordering::SeqCst) {
                        return Err(TryRecv::Empty);
                    }
                    // No send can start any more, so a second look settles it.
                    let tail = self.tail.0.index.load(Ordering::SeqCst);
                    if head >> SHIFT == tail >> SHIFT {
                        return Err(TryRecv::Closed);
                    }
                    continue;
                }

                if (head >> SHIFT) / LAP != (tail >> SHIFT) / LAP {
                    new_head |= HAS_NEXT;
                }
            }

            match self.head.0.index.compare_exchange_weak(
                head,
                new_head,
                Ordering::SeqCst,
                Ordering::Acquire,
            ) {
                // SAFETY: the slot at `offset` of `block` is now ours alone
                // (see `send` for why `block` matches `head`), and the block
                // stays alive until this slot is flagged READ below.
                Ok(_) => unsafe {
                    if offset + 1 == BLOCK_CAP {
                        let next = Block::wait_next(block);
                        let mut next_index = (new_head & !HAS_NEXT).wrapping_add(1 << SHIFT);
                        if !(*next).next.load(Ordering::Relaxed).is_null() {
                            next_index |= HAS_NEXT;
                        }
                        self.head.0.block.store(next, Ordering::Release);
                        self.head.0.index.store(next_index, Ordering::Release);
                    }

                    let slot = (*block).slots.get_unchecked(offset);
                    slot.wait_write();
                    let value = slot.value.get().read().assume_init();

                    if offset + 1 == BLOCK_CAP {
                        self.retire_block(block, 0);
                    } else if slot.state.fetch_or(READ, Ordering::AcqRel) & DESTROY != 0 {
                        self.retire_block(block, offset + 1);
                    }
                    return Ok(value);
                },
                Err(current) => {
                    head = current;
                    block = self.head.0.block.load(Ordering::Acquire);
                    backoff.spin();
                }
            }
        }
    }

    /// Rounds of spinning then yielding a receiver spends looking for an item
    /// before it goes to sleep.
    const PATIENCE_ROUNDS: u32 = 2;

    /// Takes an item, sleeping until one arrives, every sender is gone, or
    /// `deadline` passes.
    pub(super) fn recv(&self, deadline: Option<Instant>) -> Result<T, RecvDeadline> {
        // An item is often only moments away: look a few times before paying
        // for a sleep and a wake-up.
        for _ in 0..Self::PATIENCE_ROUNDS {
            let mut backoff = Backoff::new();
            loop {
                match self.try_recv() {
                    Ok(value) => return Ok(value),
                    Err(TryRecv::Closed) => return Err(RecvDeadline::Closed),
                    Err(TryRecv::Empty) => {}
                }
                if backoff.is_completed() {
                    break;
                }
                backoff.snooze();
            }
        }

        let thread = thread::current();
        let mut sleepers = self.sleepers.lock();
        loop {
            // Register first, then look: a send that this look misses is
            // certain to see the registration (see `send`). Both happen under
            // the lock, so a sender only ever removes a receiver that has
            // finished looking.
            let ticket = sleepers.next_ticket;
            sleepers.next_ticket += 1;
            sleepers.waiting.push_back((ticket, thread.clone()));
            self.control
                .0
                .sleeping
                .store(sleepers.waiting.len(), Ordering::SeqCst);
            let found = match self.try_recv() {
                Ok(value) => Some(Ok(value)),
                Err(TryRecv::Closed) => Some(Err(RecvDeadline::Closed)),
                Err(TryRecv::Empty) => None,
            };
            if let Some(result) = found {
                sleepers.waiting.pop_back();
                self.control
                    .0
                    .sleeping
                    .store(sleepers.waiting.len(), Ordering::SeqCst);
                return result;
            }
            drop(sleepers);

            // Sleep until a sender (or the last sender leaving) removes the
            // registration. `park` can return early, so check each time.
            loop {
                let timed_out = match deadline {
                    None => {
                        thread::park();
                        false
                    }
                    Some(deadline) => {
                        let now = Instant::now();
                        if now < deadline {
                            thread::park_timeout(deadline - now);
                        }
                        now >= deadline
                    }
                };
                sleepers = self.sleepers.lock();
                let position = sleepers
                    .waiting
                    .iter()
                    .position(|(waiting, _)| *waiting == ticket);
                let Some(position) = position else {
                    // Woken: go round again and look for the item.
                    break;
                };
                if timed_out {
                    sleepers.waiting.remove(position);
                    self.control
                        .0
                        .sleeping
                        .store(sleepers.waiting.len(), Ordering::SeqCst);
                    drop(sleepers);
                    return self.try_recv().map_err(|error| match error {
                        TryRecv::Empty => RecvDeadline::Timeout,
                        TryRecv::Closed => RecvDeadline::Closed,
                    });
                }
                drop(sleepers);
            }
        }
    }

    pub(super) fn len(&self) -> usize {
        loop {
            let mut tail = self.tail.0.index.load(Ordering::SeqCst);
            let mut head = self.head.0.index.load(Ordering::SeqCst);

            // Only a pair read with the tail unchanged is consistent.
            if self.tail.0.index.load(Ordering::SeqCst) != tail {
                continue;
            }
            tail &= !((1 << SHIFT) - 1);
            head &= !((1 << SHIFT) - 1);

            // An index on the wait value is about to move to the next block.
            if (tail >> SHIFT) & (LAP - 1) == LAP - 1 {
                tail = tail.wrapping_add(1 << SHIFT);
            }
            if (head >> SHIFT) & (LAP - 1) == LAP - 1 {
                head = head.wrapping_add(1 << SHIFT);
            }

            // Rebase to the head's block, then drop the one wait value per block.
            let lap = (head >> SHIFT) / LAP;
            tail = tail.wrapping_sub((lap * LAP) << SHIFT);
            head = head.wrapping_sub((lap * LAP) << SHIFT);
            tail >>= SHIFT;
            head >>= SHIFT;
            return tail - head - tail / LAP;
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        let head = self.head.0.index.load(Ordering::SeqCst);
        let tail = self.tail.0.index.load(Ordering::SeqCst);
        head >> SHIFT == tail >> SHIFT
    }

    pub(super) fn add_sender(&self) {
        self.control.0.senders.fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn add_receiver(&self) {
        self.control.0.receivers.fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn drop_sender(&self) {
        if self.control.0.senders.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.control.0.senders_gone.store(true, Ordering::SeqCst);
            // Under the lock, so a receiver that saw the flag unset has
            // finished looking and is in the list.
            let woken = {
                let mut sleepers = self.sleepers.lock();
                self.control.0.sleeping.store(0, Ordering::SeqCst);
                std::mem::take(&mut sleepers.waiting)
            };
            for (_, thread) in woken {
                thread.unpark();
            }
        }
    }

    pub(super) fn drop_receiver(&self) {
        if self.control.0.receivers.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.control.0.receivers_gone.store(true, Ordering::SeqCst);
        }
    }

    pub(super) fn senders_gone(&self) -> bool {
        self.control.0.senders_gone.load(Ordering::SeqCst)
    }

    pub(super) fn receivers_gone(&self) -> bool {
        self.control.0.receivers_gone.load(Ordering::SeqCst)
    }
}

impl<T> Drop for Queue<T> {
    fn drop(&mut self) {
        let mut head = *self.head.0.index.get_mut() & !((1 << SHIFT) - 1);
        let tail = *self.tail.0.index.get_mut() & !((1 << SHIFT) - 1);
        let mut block = *self.head.0.block.get_mut();

        // SAFETY: `&mut self` means no operation is in flight, so every slot
        // between head and tail holds a written, unread value, and the blocks
        // from the head block on are owned by the queue.
        unsafe {
            while head != tail {
                let offset = (head >> SHIFT) % LAP;
                if offset < BLOCK_CAP {
                    let slot = (*block).slots.get_unchecked_mut(offset);
                    slot.value.get_mut().assume_init_drop();
                } else {
                    let next = *(*block).next.get_mut();
                    Block::dealloc(block);
                    block = next;
                }
                head = head.wrapping_add(1 << SHIFT);
            }
            if !block.is_null() {
                Block::dealloc(block);
            }
            for spare in self.spares.0.iter_mut() {
                let spare = *spare.get_mut();
                if !spare.is_null() {
                    Block::dealloc(spare);
                }
            }
        }
    }
}
