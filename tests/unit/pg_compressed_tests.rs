use super::*;
use std::io::Write;

fn stream(data: &[u8], cache: &Cache) -> Stream {
    let mut file = tempfile::tempfile().unwrap();
    file.write_all(&zstd::stream::encode_all(data, 1).unwrap())
        .unwrap();
    Stream::new(Arc::new(file), Codec::Zstd, cache)
}

#[test]
fn shared_cache_handles_eviction_backward_seeks_and_short_pages() {
    let cache = Cache::default();
    let a = stream(&vec![42; PAGE as usize + 3], &cache);
    let b = stream(&vec![99; PAGE as usize + 3], &cache);
    let mut buf = [0; 6];
    a.read_exact_at(&mut buf, PAGE - 3).unwrap();
    assert_eq!(buf, [42; 6]);
    for i in 0..CAPACITY {
        let other = stream(&[i as u8], &cache);
        other.read_exact_at(&mut buf[..1], 0).unwrap();
        assert_eq!(buf[0], i as u8);
    }
    b.read_exact_at(&mut buf, PAGE - 3).unwrap();
    assert_eq!(buf, [99; 6]);
    a.read_exact_at(&mut buf, PAGE - 3).unwrap();
    assert_eq!(buf, [42; 6]);
    assert!(a.read_exact_at(&mut buf, PAGE - 2).is_err());
    let state = cache.0.lock();
    assert_eq!(state.pages.len(), CAPACITY);
    assert_eq!(state.order.len(), CAPACITY);
}

#[test]
fn tar_end_is_exact_even_if_trailing_bytes_are_zeroes() {
    let cache = Cache::default();
    for len in [1023, 1024, 1025] {
        let s = stream(&vec![0; len], &cache);
        assert_eq!(s.scan(&mut Sha256::new()).is_ok(), len == 1024);
    }
}
