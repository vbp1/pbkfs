/// Deterministic high-entropy input for testing the FULL fallback.
pub fn dense_page(seed: u8) -> [u8; 8192] {
    let mut state = u32::from(seed);
    std::array::from_fn(|_| {
        let byte = state as u8;
        state ^= state << 13;
        state ^= state >> 17;
        state ^= state << 5;
        byte
    })
}
