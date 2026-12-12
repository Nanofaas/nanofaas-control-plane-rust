//! Wire representation of the coordinate and error exchanged by P2P pings.

const MAX_COORDINATE_MS: f64 = 1_000_000.0;

pub(crate) fn encode([x, y, z]: [f64; 3], error: f64) -> [u8; 32] {
    let mut bytes = [0; 32];
    let (words, _) = bytes.as_chunks_mut::<8>();
    for (word, value) in words.iter_mut().zip([x, y, z, error]) {
        *word = value.to_be_bytes();
    }
    bytes
}

pub(crate) fn decode(bytes: &[u8]) -> Option<([f64; 3], f64)> {
    let ([x, y, z, error], []) = bytes.as_chunks::<8>() else {
        return None;
    };
    let coord = [*x, *y, *z].map(f64::from_be_bytes);
    let error = f64::from_be_bytes(*error);
    if coord.iter().all(|value| value.abs() <= MAX_COORDINATE_MS) && (0.0..=1.0).contains(&error) {
        Some((coord, error))
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::{decode, encode};

    #[test]
    fn p2p_latency_matches_the_java_big_endian_payload() {
        // ByteBuffer.allocate(32).putDouble(1.0).putDouble(-2.0)
        //     .putDouble(3.0).putDouble(0.25).array()
        let java = [
            0x3f, 0xf0, 0, 0, 0, 0, 0, 0, 0xc0, 0x00, 0, 0, 0, 0, 0, 0, 0x40, 0x08, 0, 0, 0, 0, 0,
            0, 0x3f, 0xd0, 0, 0, 0, 0, 0, 0,
        ];
        assert_eq!(encode([1.0, -2.0, 3.0], 0.25), java);
        assert_eq!(decode(&java), Some(([1.0, -2.0, 3.0], 0.25)));
    }

    #[test]
    fn p2p_latency_rejects_bad_payloads_before_measuring() {
        assert_eq!(decode(&[0; 31]), None);
        assert_eq!(decode(&[0; 33]), None);
        for value in [f64::NAN, f64::INFINITY, 1_000_001.0, -1_000_001.0] {
            assert_eq!(decode(&encode([0.0, value, 0.0], 0.0)), None);
        }
        for error in [f64::NAN, f64::INFINITY, -0.01, 1.01] {
            assert_eq!(decode(&encode([0.0; 3], error)), None);
        }
        let bound = [1_000_000.0, -1_000_000.0, 0.0];
        assert_eq!(decode(&encode(bound, 1.0)), Some((bound, 1.0)));
    }
}
