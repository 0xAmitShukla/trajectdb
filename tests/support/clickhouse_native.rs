use std::io::Read;
use trajectdb::server::clickhouse_tcp::read_ch_string;

/// Decode one nonempty Native LowCardinality(String) column, including its state prefix.
pub fn read_dictionary_strings(s: &mut impl Read, nrows: usize) -> Vec<String> {
    fn read_u64(s: &mut impl Read) -> u64 {
        let mut bytes = [0; 8];
        s.read_exact(&mut bytes).unwrap();
        u64::from_le_bytes(bytes)
    }

    assert_eq!(read_u64(s), 1, "unexpected LowCardinality version");
    let flags = read_u64(s);
    let key_type = flags & 0xf;
    assert!(key_type <= 3, "invalid dictionary key type {key_type}");
    let key_width = 1usize << key_type;
    assert_ne!(flags & (1 << 9), 0, "missing dictionary keys");
    let dict_len = read_u64(s);
    let mut dictionary = Vec::new();
    for _ in 0..dict_len {
        dictionary.push(read_ch_string(s, 1024 * 1024).unwrap());
    }
    assert_eq!(read_u64(s), nrows as u64, "wrong dictionary key count");
    let mut out = Vec::with_capacity(nrows);
    for _ in 0..nrows {
        let mut key = [0; 8];
        s.read_exact(&mut key[..key_width]).unwrap();
        let index = usize::try_from(u64::from_le_bytes(key)).unwrap();
        out.push(
            dictionary
                .get(index)
                .expect("invalid dictionary index")
                .clone(),
        );
    }
    out
}
