use rtrb::{chunks::ChunkError, RingBuffer};

#[test]
fn iterators() {
    let (mut p, mut c) = RingBuffer::new(3);
    if let Ok(chunk) = p.write_chunk_uninit(3) {
        chunk.fill_from_iter([10, 11]);
    } else {
        unreachable!();
    }
    assert_eq!(c.slots(), 2);
    if let Ok(chunk) = c.read_chunk(2) {
        let mut iter = chunk.into_iter();
        assert_eq!(iter.len(), 2);
        assert_eq!(iter.next().unwrap(), 10);
        assert_eq!(iter.len(), 1);
    }
    assert_eq!(c.slots(), 1);
    if let Ok(chunk) = p.write_chunk_uninit(p.slots()) {
        chunk.fill_from_iter([20, 21]);
    } else {
        unreachable!();
    }
    if let Ok(chunk) = c.read_chunk(c.slots()) {
        let mut iter = chunk.into_iter();
        assert_eq!(iter.len(), 3);
        assert_eq!(iter.next().unwrap(), 11);
        assert_eq!(iter.len(), 2);
        assert_eq!(iter.next().unwrap(), 20);
        assert_eq!(iter.len(), 1);
        assert_eq!(iter.next().unwrap(), 21);
        assert_eq!(iter.len(), 0);
        assert!(iter.next().is_none());
        for _ in 0..1000 {
            // FusedIterator continues to yield None:
            assert!(iter.next().is_none());
        }
    }
}

#[test]
fn zero_capacity() {
    let (mut p, mut c) = RingBuffer::<i32>::new(0);

    assert_eq!(p.write_chunk(1).unwrap_err(), ChunkError::TooFewSlots(0));
    assert_eq!(c.read_chunk(1).unwrap_err(), ChunkError::TooFewSlots(0));

    if let Ok(mut chunk) = p.write_chunk(0) {
        assert_eq!(chunk.len(), 0);
        assert!(chunk.is_empty());
        let (first, second) = chunk.as_mut_slices();
        assert!(first.is_empty());
        assert!(second.is_empty());
        chunk.commit_all();
    } else {
        unreachable!();
    }

    if let Ok(chunk) = c.read_chunk(0) {
        assert_eq!(chunk.len(), 0);
        assert!(chunk.is_empty());
        let (first, second) = chunk.as_slices();
        assert!(first.is_empty());
        assert!(second.is_empty());
        chunk.commit_all();
    } else {
        unreachable!();
    }
}

#[test]
fn single_capacity() {
    let (mut p, mut c) = RingBuffer::<i32>::new(1);

    if let Ok(mut chunk) = p.write_chunk(1) {
        assert_eq!(chunk.len(), 1);
        assert!(!chunk.is_empty());
        let (first, second) = chunk.as_mut_slices();
        first[0] = 2;
        assert!(second.is_empty());
        chunk.commit_all();
    } else {
        unreachable!();
    }

    if let Ok(mut chunk) = c.read_chunk(1) {
        assert_eq!(chunk.len(), 1);
        assert!(!chunk.is_empty());
        {
            let (first, second) = chunk.as_mut_slices();
            assert_eq!(first[0], 2);
            first[0] *= 2;
            assert!(second.is_empty());
        }
        {
            let (first, second) = chunk.as_slices();
            assert_eq!(first[0], 4);
            assert!(second.is_empty());
        }
        chunk.commit_all();
    } else {
        unreachable!();
    }
}

#[test]
fn drop_write_chunk() {
    // Static variable to count all drop() invocations
    static mut DROP_COUNT: i32 = 0;

    #[derive(Default)]
    struct Thing;

    impl Drop for Thing {
        fn drop(&mut self) {
            unsafe {
                DROP_COUNT += 1;
            }
        }
    }

    {
        let (mut p, mut c) = RingBuffer::new(3);

        if let Ok(mut chunk) = p.write_chunk(3) {
            let (first, _second) = chunk.as_mut_slices();
            assert_eq!(unsafe { DROP_COUNT }, 0);
            first[0] = Thing;
            // Overwriting drops the original Default element:
            assert_eq!(unsafe { DROP_COUNT }, 1);
            chunk.commit(1);
            // After committing, 2 (unwritten) slots are dropped
            assert_eq!(unsafe { DROP_COUNT }, 3);
        } else {
            unreachable!();
        }

        let chunk = c.read_chunk(1).unwrap();
        // Drop count is unchanged:
        assert_eq!(unsafe { DROP_COUNT }, 3);
        chunk.commit_all();
        // The stored element is never read, but it is dropped:
        assert_eq!(unsafe { DROP_COUNT }, 4);

        let chunk = p.write_chunk(3).unwrap();
        // Drop count is unchanged:
        assert_eq!(unsafe { DROP_COUNT }, 4);
        drop(chunk);
        // All three slots of the chunk are dropped:
        assert_eq!(unsafe { DROP_COUNT }, 7);
    }
    // RingBuffer was already empty, nothing is dropped:
    assert_eq!(unsafe { DROP_COUNT }, 7);
}

#[test]
fn read_chunk_with_panic_in_drop() {
    struct PanicWhenDropping2(i32);
    impl Drop for PanicWhenDropping2 {
        fn drop(&mut self) {
            if self.0 == 2 {
                panic!("This should be caught");
            }
        }
    }

    let (mut p, mut c) = RingBuffer::new(3);
    p.push(PanicWhenDropping2(1)).unwrap();
    p.push(PanicWhenDropping2(2)).unwrap();
    p.push(PanicWhenDropping2(3)).unwrap();
    let chunk = c.read_chunk(3).unwrap();
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        chunk.commit_all();
    }))
    .is_err());
    // Element 1 has been dropped, element 2 has panicked, element 3 should still be there.
    assert_eq!(c.pop().unwrap().0, 3);
}

#[test]
fn trait_impls() {
    let (mut p, mut c) = RingBuffer::<u8>::new(0);

    if let Ok(chunk) = p.write_chunk(0) {
        assert!(format!("{:?}", chunk).starts_with("WriteChunk"));
    } else {
        unreachable!();
    }
    if let Ok(chunk) = p.write_chunk_uninit(0) {
        assert!(format!("{:?}", chunk).starts_with("WriteChunkUninit"));
    } else {
        unreachable!();
    }
    if let Ok(chunk) = c.read_chunk(0) {
        assert!(format!("{:?}", chunk).starts_with("ReadChunk"));
        let iter = chunk.into_iter();
        assert!(format!("{:?}", iter).starts_with("ReadChunkIntoIter"));
    } else {
        unreachable!();
    }
    let e = c.read_chunk(100).unwrap_err();
    assert_eq!(format!("{:?}", e), "TooFewSlots(0)");
    assert_eq!(e.to_string(), "too few slots available in ring buffer");
}

#[test]
fn push_pop_partial_slice() {
    let mut buf = [0; 16];
    let (mut p, mut c) = RingBuffer::<u8>::new(8);

    let (pushed, rest) = p.push_partial_slice(&[1, 2, 3]);
    assert_eq!(pushed, [1, 2, 3]);
    assert_eq!(rest.len(), 0);
    let (pushed, _) = p.push_partial_slice(&[4, 5]);
    assert_eq!(pushed, &[4, 5]);

    let buf_len = buf.len();
    let (popped, unused) = c.pop_partial_slice(&mut buf);
    assert_eq!(popped, &[1, 2, 3, 4, 5]);
    assert_eq!(unused.len(), buf_len - popped.len());
    let (pushed, _) = p.push_partial_slice(popped);
    assert_eq!(pushed.len(), 5);

    let (pushed, rest) = p.push_partial_slice(&[1, 2, 3, 4, 5]);
    assert_eq!(pushed, &[1, 2, 3]);
    assert_eq!(rest, &[4, 5]);

    let (popped, unused) = c.pop_partial_slice(&mut buf);
    assert_eq!(popped, &[1, 2, 3, 4, 5, 1, 2, 3]);
    assert_eq!(unused.len(), buf_len - popped.len());
    let (pushed, _) = p.push_partial_slice(popped);
    assert_eq!(pushed.len(), 8);

    let mut short_buf = [0; 3];
    let (popped, unused) = c.pop_partial_slice(&mut short_buf);
    assert_eq!(unused.len(), 0);
    assert_eq!(popped, &[1, 2, 3]);
}

#[test]
fn read_chunk_iterator_should_consume_even_if_forgotten() {
    let (mut producer, mut consumer) = RingBuffer::new(8);
    // We are using a Box to make it easier to detect a double free.
    assert!(producer.push(Box::new(10)).is_ok());
    let mut iter = consumer.read_chunk(1).unwrap().into_iter();
    assert_eq!(*iter.next().unwrap(), 10);
    std::mem::forget(iter);
    // The iterator's drop() has not been called, but the item has still been consumed:
    assert!(consumer.pop().is_err());
}

#[test]
fn slice_transfer_wraparound_and_edge_cases() {
    use core::mem::MaybeUninit;

    // Zero-capacity buffer: empty slices succeed, non-empty return empty/TooFewSlots(0)
    {
        let (mut p, mut c) = RingBuffer::<u8>::new(0);
        assert_eq!(p.push_partial_slice(&[]), (&[][..], &[][..]));
        assert_eq!(p.push_partial_slice(&[1, 2]), (&[][..], &[1, 2][..]));
        assert_eq!(p.push_entire_slice(&[]), Ok(()));
        assert_eq!(p.push_entire_slice(&[1]), Err(ChunkError::TooFewSlots(0)));

        let mut dst = [0xAAu8; 2];
        assert_eq!(c.pop_partial_slice(&mut []), (&mut [][..], &mut [][..]));
        assert_eq!(
            c.pop_partial_slice(&mut dst),
            (&mut [][..], &mut [0xAA, 0xAA][..])
        );
        assert_eq!(c.pop_entire_slice(&mut []), Ok(()));
        assert_eq!(
            c.pop_entire_slice(&mut dst),
            Err(ChunkError::TooFewSlots(0))
        );
        assert_eq!(dst, [0xAA, 0xAA]);

        let mut uninit = [MaybeUninit::new(0x55u8); 2];
        let (popped, rem) = c.pop_partial_slice_uninit(&mut uninit);
        assert!(popped.is_empty());
        assert_eq!(rem.len(), 2);
        assert_eq!(
            c.pop_entire_slice_uninit(&mut uninit),
            Err(ChunkError::TooFewSlots(0))
        );
        assert_eq!(c.pop_entire_slice_uninit(&mut []), Ok(&mut [][..]));
    }

    // Wraparound across all offsets for both contiguous (second_len == 0) and split (second_len > 0)
    for &cap in &[1usize, 2, 3, 7, 16] {
        let (mut p, mut c) = RingBuffer::<u32>::new(cap);
        let mut next_val: u32 = 1;
        let mut expected = std::collections::VecDeque::new();

        // Advance through more than 2 * cap full cycles to exercise every position in 0..2*cap
        for step in 0..(4 * cap + 5) {
            let chunk_len = (step % cap) + 1;
            let src: Vec<u32> = (0..chunk_len)
                .map(|_| {
                    let v = next_val;
                    next_val += 1;
                    v
                })
                .collect();

            if step % 2 == 0 {
                // Entire slice push (including stale-cache refresh and TooFewSlots check)
                let avail = cap - expected.len();
                if chunk_len > avail {
                    assert_eq!(
                        p.push_entire_slice(&src),
                        Err(ChunkError::TooFewSlots(avail))
                    );
                } else {
                    assert_eq!(p.push_entire_slice(&src), Ok(()));
                    expected.extend(&src);
                }
            } else {
                // Partial slice push (including 0-slot full poll and partial split)
                let avail = cap - expected.len();
                let exp_n = chunk_len.min(avail);
                let (pushed, rem) = p.push_partial_slice(&src);
                assert_eq!(pushed, &src[..exp_n]);
                assert_eq!(rem, &src[exp_n..]);
                expected.extend(pushed);
            }

            // Empty slice no-op on non-empty/full buffer
            assert_eq!(p.push_entire_slice(&[]), Ok(()));
            assert_eq!(c.pop_entire_slice(&mut []), Ok(()));

            let read_len = ((step * 3) % (cap + 2)) + 1;
            if step % 3 == 0 {
                let mut dst = vec![0xDEAD_BEEFu32; read_len];
                let avail = expected.len();
                if read_len > avail {
                    assert_eq!(
                        c.pop_entire_slice(&mut dst),
                        Err(ChunkError::TooFewSlots(avail))
                    );
                    assert!(dst.iter().all(|&x| x == 0xDEAD_BEEF));
                } else {
                    assert_eq!(c.pop_entire_slice(&mut dst), Ok(()));
                    for v in dst {
                        assert_eq!(Some(v), expected.pop_front());
                    }
                }
            } else if step % 3 == 1 {
                let mut uninit: Vec<MaybeUninit<u32>> =
                    (0..read_len).map(|_| MaybeUninit::uninit()).collect();
                let avail = expected.len();
                let exp_n = read_len.min(avail);
                let (popped, rem) = c.pop_partial_slice_uninit(&mut uninit);
                assert_eq!(popped.len(), exp_n);
                assert_eq!(rem.len(), read_len - exp_n);
                for &v in popped.iter() {
                    assert_eq!(Some(v), expected.pop_front());
                }
            } else {
                let mut dst = vec![0xCAFE_BABEu32; read_len];
                let avail = expected.len();
                let exp_n = read_len.min(avail);
                let (popped, rem) = c.pop_partial_slice(&mut dst);
                assert_eq!(popped.len(), exp_n);
                assert_eq!(rem.len(), read_len - exp_n);
                for &v in popped.iter() {
                    assert_eq!(Some(v), expected.pop_front());
                }
                assert!(rem.iter().all(|&x| x == 0xCAFE_BABE));
            }
        }

        // Verify full-buffer poll leaves buffer and slots intact
        let remaining_space = cap - expected.len();
        let filler: Vec<u32> = (0..remaining_space).map(|i| 10_000 + i as u32).collect();
        assert_eq!(p.push_entire_slice(&filler), Ok(()));
        expected.extend(&filler);
        assert_eq!(p.push_partial_slice(&[99, 100]), (&[][..], &[99, 100][..]));
        assert_eq!(p.push_entire_slice(&[99]), Err(ChunkError::TooFewSlots(0)));

        // Drain all and verify empty-buffer poll
        let mut drain = vec![0u32; cap];
        assert_eq!(c.pop_entire_slice(&mut drain), Ok(()));
        for v in drain {
            assert_eq!(Some(v), expected.pop_front());
        }
        assert!(expected.is_empty());
        let mut probe = [7u32; 2];
        assert_eq!(
            c.pop_partial_slice(&mut probe),
            (&mut [][..], &mut [7, 7][..])
        );
        assert_eq!(
            c.pop_entire_slice(&mut probe),
            Err(ChunkError::TooFewSlots(0))
        );
    }

    // Zero-sized type slice transfers
    {
        let (mut p, mut c) = RingBuffer::<()>::new(5);
        assert_eq!(p.push_entire_slice(&[(); 3]), Ok(()));
        let (pushed, rem) = p.push_partial_slice(&[(); 4]);
        assert_eq!(pushed.len(), 2);
        assert_eq!(rem.len(), 2);
        let mut dst = [(); 4];
        assert_eq!(c.pop_entire_slice(&mut dst), Ok(()));
        let (popped, prem) = c.pop_partial_slice(&mut dst);
        assert_eq!(popped.len(), 1);
        assert_eq!(prem.len(), 3);
    }
}
