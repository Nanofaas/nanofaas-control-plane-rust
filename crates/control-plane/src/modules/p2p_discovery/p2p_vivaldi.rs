//! Vivaldi coordinates owned by the P2P service.

const ORIGIN: [f64; 3] = [0.0; 3];
const EPSILON: f64 = 1e-9;
const TIMESTEP: f64 = 0.25;
const ERROR_WEIGHT: f64 = 0.25;

pub(crate) struct Vivaldi {
    coord: [f64; 3],
    error: f64,
}

impl Default for Vivaldi {
    fn default() -> Self {
        Self {
            coord: ORIGIN,
            error: 1.0,
        }
    }
}

impl Vivaldi {
    pub(crate) fn coord(&self) -> [f64; 3] {
        self.coord
    }

    pub(crate) fn error(&self) -> f64 {
        self.error
    }

    pub(crate) fn restore(&mut self, values: Option<&[f64]>, error: Option<f64>) {
        let error = error.unwrap_or(1.0);
        if !error.is_finite() {
            *self = Self::default();
            return;
        }
        let values = values.unwrap_or_default();
        self.coord = match values {
            [x, y, z, ..] if values.iter().all(|value| value.is_finite()) => [*x, *y, *z],
            _ => ORIGIN,
        };
        self.error = error.clamp(0.0, 1.0);
    }

    /// The caller validates and accepts the probe before updating the coordinate.
    /// A fallback direction is sampled only if the two positions coincide.
    pub(crate) fn update(
        &mut self,
        rtt_ms: f64,
        remote: [f64; 3],
        remote_error: f64,
        fallback: impl FnOnce() -> [f64; 3],
    ) {
        if !rtt_ms.is_finite() || rtt_ms <= 0.0 || !(0.0..=1.0).contains(&remote_error) {
            return;
        }
        let delta = std::array::from_fn(|i| self.coord[i] - remote[i]);
        let distance = magnitude(delta);
        if !distance.is_finite() {
            return;
        }
        let direction = if distance > EPSILON {
            delta.map(|axis| axis / distance)
        } else {
            let vector = fallback();
            let length = magnitude(vector);
            if !length.is_finite() || length == 0.0 {
                return;
            }
            vector.map(|axis| axis / length)
        };

        let weight = self.error / (self.error + remote_error).max(EPSILON);
        let sample_error = (distance - rtt_ms).abs() / rtt_ms;
        let next_error = (sample_error * ERROR_WEIGHT * weight
            + self.error * (1.0 - ERROR_WEIGHT * weight))
            .clamp(0.0, 1.0);
        let force = TIMESTEP * weight * (rtt_ms - distance);
        let next_coord = std::array::from_fn(|i| self.coord[i] + force * direction[i]);
        if next_error.is_finite() && next_coord.iter().all(|value| value.is_finite()) {
            self.coord = next_coord;
            self.error = next_error;
        }
    }
}

fn magnitude([x, y, z]: [f64; 3]) -> f64 {
    (x * x + y * y + z * z).sqrt()
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn p2p_vivaldi_one_update_matches_the_java_oracle_bit_for_bit() {
        // Raw double bits from the same restore/update sequence in Java Vivaldi at 8a681ff4.
        let mut node = Vivaldi::default();
        node.restore(Some(&[3.0, 0.0, 0.0]), Some(0.5));
        node.update(10.0, [0.0; 3], 0.25, || {
            panic!("measured direction was available")
        });
        let position = node.coord();
        assert_eq!(position[0].to_bits(), 0x4010_aaaa_aaaa_aaaa);
        assert_eq!(position[1..], [0.0, 0.0]);
        assert_eq!(node.error().to_bits(), 0x3fe1_1111_1111_1111);
    }

    #[test]
    fn p2p_vivaldi_restores_the_java_defaults() {
        let mut node = Vivaldi::default();
        node.restore(Some(&[1.0, 2.0, 3.0]), None);
        assert_eq!((node.coord(), node.error()), ([1.0, 2.0, 3.0], 1.0));
        node.restore(Some(&[1.0, 2.0, 3.0, f64::NAN]), Some(0.5));
        assert_eq!((node.coord(), node.error()), (ORIGIN, 0.5));
        node.restore(Some(&[1.0, 2.0, 3.0]), Some(f64::INFINITY));
        assert_eq!((node.coord(), node.error()), (ORIGIN, 1.0));
        for coordinate in [
            None,
            Some(&[1.0][..]),
            Some(&[f64::NAN, 0.0, 0.0][..]),
            Some(&[1.0, f64::INFINITY, 0.0][..]),
        ] {
            node.restore(coordinate, None);
            assert_eq!((node.coord(), node.error()), (ORIGIN, 1.0));
        }
    }

    #[test]
    fn p2p_vivaldi_drops_bad_updates_and_separates_coincident_nodes() {
        let mut node = Vivaldi::default();
        node.update(0.0, [1.0; 3], 1.0, || panic!("zero RTT"));
        node.update(-1.0, ORIGIN, 1.0, || panic!("negative RTT"));
        node.update(f64::INFINITY, ORIGIN, 1.0, || panic!("infinite RTT"));
        node.update(50.0, [1e300; 3], 0.5, || panic!("distance overflow"));
        node.update(40.0, ORIGIN, 1.0, || ORIGIN);
        assert_eq!((node.coord(), node.error()), (ORIGIN, 1.0));
        node.update(40.0, ORIGIN, 1.0, || [3.0, 0.0, 0.0]);
        assert_eq!((node.coord(), node.error()), ([5.0, 0.0, 0.0], 1.0));
    }

    #[test]
    fn p2p_vivaldi_two_nodes_converge_from_the_same_origin() {
        let mut a = Vivaldi::default();
        let mut b = Vivaldi::default();
        a.update(50.0, b.coord(), b.error(), || [1.0, 0.0, 0.0]);
        for _ in 0..300 {
            b.update(50.0, a.coord(), a.error(), || panic!("nodes are distinct"));
            a.update(50.0, b.coord(), b.error(), || panic!("nodes are distinct"));
        }
        let delta = std::array::from_fn(|axis| a.coord()[axis] - b.coord()[axis]);
        assert!((magnitude(delta) - 50.0).abs() <= 3.0);
    }

    #[test]
    fn p2p_vivaldi_converges_to_three_measured_distances() {
        let mut nodes: [Vivaldi; 3] = std::array::from_fn(|_| Vivaldi::default());
        nodes[1].restore(Some(&[1.0, 0.0, 0.0]), None);
        nodes[2].restore(Some(&[0.0, 1.0, 0.0]), None);
        let rtt = [[0.0, 30.0, 40.0], [30.0, 0.0, 50.0], [40.0, 50.0, 0.0]];
        for _ in 0..600 {
            for i in 0..3 {
                for j in 0..3 {
                    if i != j {
                        let (coord, error) = (nodes[j].coord(), nodes[j].error());
                        nodes[i].update(rtt[i][j], coord, error, || {
                            panic!("expected distinct coordinates")
                        });
                    }
                }
            }
        }
        for (i, node) in nodes.iter().enumerate() {
            for (j, other) in nodes.iter().enumerate().skip(i + 1) {
                let delta = std::array::from_fn(|axis| node.coord()[axis] - other.coord()[axis]);
                assert!((magnitude(delta) - rtt[i][j]).abs() < 6.0);
            }
        }
    }
}
