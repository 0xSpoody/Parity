use super::{Change, DepthKind, Fault, Level, MAX_CHANGES, MAX_DEPTH, Precision, Result, Side};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BookView {
    pub kind: DepthKind,
    pub bids: Vec<Level>,
    pub asks: Vec<Level>,
}

impl BookView {
    pub(crate) fn validate(
        kind: DepthKind,
        bids: &[Level],
        asks: &[Level],
        terms: Precision,
    ) -> Result<()> {
        let limit = match kind {
            DepthKind::Top(n) if n > 0 => usize::from(n),
            DepthKind::Full => MAX_DEPTH,
            _ => return Err(Fault::InvalidBook),
        };
        if limit > MAX_DEPTH || bids.len() > limit || asks.len() > limit {
            return Err(Fault::Limit);
        }
        for (side, levels) in [(Side::Bid, bids), (Side::Ask, asks)] {
            for level in levels {
                active(*level, terms)?;
            }
            if levels.windows(2).any(|p| match side {
                Side::Bid => p[0].price <= p[1].price,
                Side::Ask => p[0].price >= p[1].price,
            }) {
                return Err(Fault::InvalidBook);
            }
        }
        uncrossed(bids.first().copied(), asks.first().copied())
    }

    pub(crate) fn replace(
        slot: &mut Option<Box<Self>>,
        kind: DepthKind,
        bids: &[Level],
        asks: &[Level],
    ) {
        let book = slot.get_or_insert_with(|| {
            Box::new(Self {
                kind,
                bids: Vec::new(),
                asks: Vec::new(),
            })
        });
        book.kind = kind;
        book.bids.clear();
        book.bids.extend_from_slice(bids);
        book.asks.clear();
        book.asks.extend_from_slice(asks);
    }

    pub(crate) fn update(&mut self, changes: &[Change], terms: Precision) -> Result<()> {
        if self.kind != DepthKind::Full || changes.is_empty() || changes.len() > MAX_CHANGES {
            return Err(Fault::InvalidBook);
        }
        // Validate and simulate in bounded stack scratch. Commit only the complete batch.
        let zero = Level {
            price: 0,
            quantity: 0,
        };
        let mut bids = [zero; MAX_DEPTH + MAX_CHANGES];
        let mut asks = [zero; MAX_DEPTH + MAX_CHANGES];
        let (mut b, mut a) = (self.bids.len(), self.asks.len());
        bids[..b].copy_from_slice(&self.bids);
        asks[..a].copy_from_slice(&self.asks);
        for (i, change) in changes.iter().enumerate() {
            terms.check_price(change.level.price)?;
            terms.check_quantity(change.level.quantity)?;
            if changes[..i]
                .iter()
                .any(|old| old.side == change.side && old.level.price == change.level.price)
            {
                return Err(Fault::InvalidBook);
            }
            match change.side {
                Side::Bid => apply(&mut bids, &mut b, change.level, true)?,
                Side::Ask => apply(&mut asks, &mut a, change.level, false)?,
            }
        }
        if a > MAX_DEPTH || b > MAX_DEPTH {
            return Err(Fault::Limit);
        }
        uncrossed(bids[..b].first().copied(), asks[..a].first().copied())?;
        self.bids.clear();
        self.bids.extend_from_slice(&bids[..b]);
        self.asks.clear();
        self.asks.extend_from_slice(&asks[..a]);
        Ok(())
    }
}

fn apply(levels: &mut [Level], len: &mut usize, change: Level, bid: bool) -> Result<()> {
    let key = levels[..*len].binary_search_by(|level| {
        if bid {
            change.price.cmp(&level.price)
        } else {
            level.price.cmp(&change.price)
        }
    });
    match (key, change.quantity) {
        (Ok(i), 0) => {
            levels.copy_within(i + 1..*len, i);
            *len -= 1;
        }
        (Ok(i), _) => levels[i] = change,
        (Err(_), 0) => return Err(Fault::InvalidBook),
        (Err(i), _) => {
            levels.copy_within(i..*len, i + 1);
            levels[i] = change;
            *len += 1;
        }
    }
    Ok(())
}

pub(crate) fn active(level: Level, terms: Precision) -> Result<()> {
    terms.check_price(level.price)?;
    if terms.check_quantity(level.quantity)? == 0 {
        return Err(Fault::InvalidNumber);
    }
    Ok(())
}

pub(crate) fn uncrossed(bid: Option<Level>, ask: Option<Level>) -> Result<()> {
    if bid.zip(ask).is_some_and(|(bid, ask)| bid.price > ask.price) {
        Err(Fault::InvalidBook)
    } else {
        Ok(())
    }
}
