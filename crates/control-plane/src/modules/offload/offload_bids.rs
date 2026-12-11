//! Buyer-side bid calculation for the one-shot auction.

use std::collections::HashSet;

pub(crate) const MAX_MESSAGES: usize = 10_000;
pub(crate) const MAX_EXACT_UNITS: i64 = (1 << 53) - 1;

#[derive(Debug, Clone)]
pub(crate) struct Offer {
    pub(crate) seller_id: String,
    pub(crate) incarnation: String,
    pub(crate) function: String,
    pub(crate) version: String,
    pub(crate) generation: i64,
    pub(crate) quantity: i64,
    pub(crate) residual_memory_mib: i64,
    pub(crate) memory_mib: i64,
    pub(crate) demand_seconds: f64,
    pub(crate) utilization: f64,
    pub(crate) price: f64,
    pub(crate) beta: f64,
    pub(crate) latency_seconds: f64,
    pub(crate) fairness: f64,
}

impl Offer {
    pub(crate) fn is_valid(&self) -> bool {
        self.generation > 0
            && (0..=MAX_EXACT_UNITS).contains(&self.quantity)
            && self.memory_mib > 0
            && self.residual_memory_mib >= 0
            && self.demand_seconds.is_finite()
            && self.demand_seconds > 0.0
            && self.utilization.is_finite()
            && self.utilization > 0.0
            && self.price.is_finite()
            && self.beta.is_finite()
            && self.latency_seconds.is_finite()
            && self.latency_seconds >= 0.0
            && self.fairness.is_finite()
            && self.fairness >= 0.0
    }
}

pub(crate) struct Demand<'a> {
    pub(crate) function: &'a str,
    pub(crate) version: &'a str,
    pub(crate) generation: i64,
    pub(crate) wanted: i64,
    pub(crate) gamma: f64,
}

#[derive(Debug)]
pub(crate) struct BidProposal {
    pub(crate) target: String,
    pub(crate) bid: Bid,
}

#[derive(Debug, Clone)]
pub(crate) struct Bid {
    pub(crate) function: String,
    pub(crate) version: String,
    pub(crate) buyer_generation: i64,
    pub(crate) quantity: i64,
    pub(crate) price: f64,
    pub(crate) memory_only: bool,
}

impl Demand<'_> {
    fn propose(&self, seller: &str, quantity: i64, price: f64, memory_only: bool) -> BidProposal {
        BidProposal {
            target: seller.into(),
            bid: Bid {
                function: self.function.into(),
                version: self.version.into(),
                buyer_generation: self.generation,
                quantity,
                price,
                memory_only,
            },
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BidError {
    InvalidOptions,
    InvalidDemand,
    PriceOverflow,
    TooManyBids,
}

#[derive(Clone, Copy)]
pub(crate) struct BidOptions {
    epsilon: f64,
    latency_weight: f64,
    fairness_weight: f64,
    unit_bids: bool,
}

impl BidOptions {
    pub(crate) fn new(
        epsilon: f64,
        latency_weight: f64,
        fairness_weight: f64,
        unit_bids: bool,
    ) -> Result<Self, BidError> {
        if epsilon <= 0.0
            || [epsilon, latency_weight, fairness_weight]
                .into_iter()
                .any(|value| !value.is_finite() || value < 0.0)
        {
            return Err(BidError::InvalidOptions);
        }
        Ok(Self {
            epsilon,
            latency_weight,
            fairness_weight,
            unit_bids,
        })
    }

    pub(crate) fn define_bids<'a>(
        &self,
        demand: Demand<'_>,
        offers: impl ExactSizeIterator<Item = &'a Offer>,
    ) -> Result<Vec<BidProposal>, BidError> {
        if demand.wanted < 0
            || demand.generation < 1
            || !demand.gamma.is_finite()
            || demand.gamma < 0.0
            || offers.len() > MAX_MESSAGES
        {
            return Err(BidError::InvalidDemand);
        }
        if demand.wanted == 0 {
            return Ok(Vec::new());
        }
        let mut compatible: Vec<_> = offers
            .filter(|offer| {
                offer.is_valid()
                    && offer.function == demand.function
                    && offer.version == demand.version
            })
            .collect();
        let mut ranked: Vec<_> = compatible
            .iter()
            .filter_map(|&offer| {
                let utility = offer.beta
                    - offer.price
                    - self.latency_weight * offer.latency_seconds
                    - self.fairness_weight * offer.fairness;
                (offer.quantity > 0 && utility > -demand.gamma).then_some((offer, utility))
            })
            .collect();
        // Java uses descending utility, then descending UTF-16 seller ID.
        // Stable ordering retains the supplied order when both keys tie.
        ranked.sort_by(|(left, left_score), (right, right_score)| {
            right_score.total_cmp(left_score).then_with(|| {
                right
                    .seller_id
                    .encode_utf16()
                    .cmp(left.seller_id.encode_utf16())
            })
        });

        let mut bids = Vec::new();
        let mut remaining = demand.wanted;
        for (index, (offer, utility)) in ranked.iter().enumerate() {
            let gap = ranked
                .get(index + 1)
                .map_or(0.0, |(_, next)| utility - next);
            let price = offer.price + self.epsilon + gap;
            if !price.is_finite() {
                return Err(BidError::PriceOverflow);
            }
            let quantity = offer.quantity.min(remaining);
            let count = if self.unit_bids { quantity } else { 1 };
            if count > (MAX_MESSAGES - bids.len()) as i64 {
                return Err(BidError::TooManyBids);
            }
            let bid_quantity = if self.unit_bids { 1 } else { quantity };
            bids.extend(
                (0..count).map(|_| demand.propose(&offer.seller_id, bid_quantity, price, false)),
            );
            remaining -= quantity;
            if remaining == 0 {
                return Ok(bids);
            }
        }

        let eligible_sellers: HashSet<_> = ranked
            .iter()
            .map(|(offer, _)| offer.seller_id.as_str())
            .collect();
        compatible.sort_by(|left, right| {
            left.seller_id
                .encode_utf16()
                .cmp(right.seller_id.encode_utf16())
        });
        for offer in compatible {
            if offer.residual_memory_mib > 0
                && (offer.quantity == 0 || eligible_sellers.contains(offer.seller_id.as_str()))
            {
                if bids.len() == MAX_MESSAGES {
                    return Err(BidError::TooManyBids);
                }
                bids.push(demand.propose(&offer.seller_id, 0, 0.0, true));
            }
        }
        Ok(bids)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn offer(
        seller: &str,
        quantity: i64,
        residual_memory_mib: i64,
        price: f64,
        beta: f64,
    ) -> Offer {
        Offer {
            seller_id: seller.into(),
            incarnation: "run".into(),
            function: "f".into(),
            version: "v1".into(),
            generation: 1,
            quantity,
            residual_memory_mib,
            memory_mib: 128,
            demand_seconds: 1.0,
            utilization: 1.0,
            price,
            beta,
            latency_seconds: 0.0,
            fairness: 0.0,
        }
    }

    #[test]
    fn buyer_bids_match_java_order_prices_and_limits() {
        let tie = [
            offer("node-1", 2, 0, 0.0, 1.0),
            offer("node-2", 2, 0, 0.0, 1.0),
        ];
        let mut weighted = [offer("a", 2, 0, 0.1, 1.0), offer("b", 2, 0, 0.2, 0.95)];
        weighted[0].latency_seconds = 0.6;
        weighted[0].fairness = 0.2;
        weighted[1].latency_seconds = 0.1;
        weighted[1].fairness = 0.1;
        let mut spare = [
            offer("a", 2, 128, 0.1, 1.0),
            offer("b", 1, 128, 0.4, 0.8),
            offer("c", 2, 128, 100.0, 0.0),
            offer("d", 0, 64, 100.0, 0.0),
            offer("other-version", 21, 128, 0.0, 1.0),
            offer("invalid", -1, 128, 0.0, 1.0),
        ];
        spare[4].version = "v2".into();
        let unicode = [
            offer("node-😀", 1, 0, 0.0, 1.0),
            offer("node-\u{e000}", 1, 0, 0.0, 1.0),
        ];
        let large = [offer("seller", 9_007_199_254_740_991, 0, 0.0, 1.0)];
        let base = BidOptions::new(0.01, 0.0, 0.0, false).unwrap();
        let units = BidOptions::new(0.01, 0.0, 0.0, true).unwrap();
        let costs = BidOptions::new(0.01, 0.5, 0.25, false).unwrap();
        let check = |label: &str, options: BidOptions, wanted: i64, offers: &[Offer]| {
            let expected =
                include_str!("../../../../../tools/java-oracles/one-shot-auction/bids.tsv");
            let expected = expected
                .lines()
                .find(|line| line.split_once('\t').unwrap().0 == label)
                .unwrap();
            let demand = Demand {
                function: "f",
                version: "v1",
                generation: 3,
                wanted,
                gamma: 0.1,
            };
            let actual = match options.define_bids(demand, offers.iter()) {
                Ok(bids) if bids.is_empty() => "none".into(),
                Ok(bids) => bids
                    .into_iter()
                    .map(|proposal| {
                        let bid = proposal.bid;
                        assert_eq!(
                            (
                                bid.function.as_str(),
                                bid.version.as_str(),
                                bid.buyer_generation
                            ),
                            ("f", "v1", 3)
                        );
                        format!(
                            "{},{},{:016x},{}",
                            proposal.target,
                            bid.quantity,
                            bid.price.to_bits(),
                            bid.memory_only
                        )
                    })
                    .collect::<Vec<_>>()
                    .join(";"),
                Err(BidError::TooManyBids) => "bid count limit".into(),
                Err(error) => panic!("{error:?}"),
            };
            assert_eq!(format!("{label}\t{actual}"), expected);
        };
        check("reference_aggregate", base, 3, &tie);
        check("reference_unit", units, 3, &tie);
        check("weighted", costs, 3, &weighted);
        check("memory_residual", base, 7, &spare);
        check("utf16_tie", base, 1, &unicode);
        check("large_aggregate", base, 9_007_199_254_740_991, &large);
        check("large_units", units, 10001, &large);
        check("zero_wanted", base, 0, &tie);
    }

    #[test]
    fn aggregate_and_unit_bids_preserve_demand_with_memory_residual() {
        use std::collections::BTreeMap;

        let mut offers = [
            offer("a", 2, 128, 0.1, 1.0),
            offer("b", 1, 128, 0.4, 0.8),
            offer("other-version", 20, 128, 0.0, 1.0),
            offer("other-function", 20, 128, 0.0, 1.0),
        ];
        offers[2].version = "v2".into();
        offers[3].function = "g".into();

        for wanted in [0, 1, 3, 7] {
            let summarize = |unit_bids| {
                let demand = Demand {
                    function: "f",
                    version: "v1",
                    generation: 3,
                    wanted,
                    gamma: 0.1,
                };
                let bids = BidOptions::new(0.01, 0.0, 0.0, unit_bids)
                    .unwrap()
                    .define_bids(demand, offers.iter())
                    .unwrap();
                let mut summary = BTreeMap::new();
                for BidProposal { target, bid } in bids {
                    assert!(matches!(target.as_str(), "a" | "b"));
                    assert_eq!(
                        (&*bid.function, &*bid.version, bid.buyer_generation),
                        ("f", "v1", 3)
                    );
                    let quantity = if bid.memory_only {
                        assert_eq!(bid.quantity, 0);
                        1
                    } else {
                        if unit_bids {
                            assert_eq!(bid.quantity, 1);
                        }
                        bid.quantity
                    };
                    *summary
                        .entry((target, bid.price.to_bits(), bid.memory_only))
                        .or_insert(0) += quantity;
                }
                summary
            };
            let aggregate = summarize(false);
            assert_eq!(aggregate, summarize(true), "wanted={wanted}");
            for (seller, traffic) in [("a", wanted.min(2)), ("b", (wanted - 2).clamp(0, 1))] {
                let sum = |memory_only| {
                    aggregate
                        .iter()
                        .filter(|((target, _, memory), _)| {
                            target == seller && *memory == memory_only
                        })
                        .map(|(_, quantity)| *quantity)
                        .sum::<i64>()
                };
                assert_eq!(sum(false), traffic, "{seller}: wanted={wanted}");
                assert_eq!(
                    sum(true),
                    i64::from(wanted > 3),
                    "{seller}: wanted={wanted}"
                );
            }
        }
    }

    #[test]
    fn invalid_options_and_overflow_cannot_return_partial_bids() {
        assert!(matches!(
            BidOptions::new(0.0, 0.0, 0.0, false),
            Err(BidError::InvalidOptions)
        ));
        let options = BidOptions::new(1.0, 0.0, 0.0, false).unwrap();
        let demand = Demand {
            function: "f",
            version: "v1",
            generation: 1,
            wanted: 2,
            gamma: f64::MAX,
        };
        let offers = [
            offer("a", 1, 0, f64::MAX, f64::MAX),
            offer("b", 1, 0, f64::MAX / 2.0, 0.0),
        ];
        assert!(matches!(
            options.define_bids(demand, offers.iter()),
            Err(BidError::PriceOverflow)
        ));
    }
}
