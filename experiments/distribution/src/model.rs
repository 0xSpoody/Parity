use anyhow::{Result, ensure};

pub const MAX_RECORDS: usize = 512;
pub const MAX_FRAME: usize = 64 * 1024;
pub const PRICE0: u8 = 1;
pub const QUANTITY: u8 = 16;
pub const EXTENT: u8 = 32;
pub const TRADES: u8 = 64;
pub const IDENTITY: u8 = 128;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Kind {
    Last = 1,
    Quote,
    Depth,
    Active,
    Final,
    Correction,
    History,
    Subscribe,
    Dictionary,
    Snapshot,
    Trade,
    Invalidate,
    Ack,
}

impl Kind {
    pub fn parse(number: u8) -> Result<Self> {
        Ok(match number {
            1 => Self::Last,
            2 => Self::Quote,
            3 => Self::Depth,
            4 => Self::Active,
            5 => Self::Final,
            6 => Self::Correction,
            7 => Self::History,
            8 => Self::Subscribe,
            9 => Self::Dictionary,
            10 => Self::Snapshot,
            11 => Self::Trade,
            12 => Self::Invalidate,
            13 => Self::Ack,
            _ => anyhow::bail!("unsupported message kind"),
        })
    }
    pub fn replaceable(self) -> bool {
        matches!(self, Self::Last | Self::Quote | Self::Active)
    }
}

/// Benchmark DTO. A dictionary entry maps a short key to the permanent
/// canonical identity of this synthetic series. Prices retain signed bits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Record {
    pub kind: Kind,
    pub price_scale: u8,
    pub quantity_scale: u8,
    pub presence: u8,
    pub quality: u16,
    pub period: u16,
    pub instrument: u32,
    pub timestamp: i64,
    pub revision: u64,
    pub prices: [i64; 4],
    pub quantity: i128,
    pub evidence: u128,
    pub extent: i64,
    pub observations: u32,
    pub trades: u32,
}

impl Record {
    pub fn valid(self) -> bool {
        let has = |flag| self.presence & flag != 0;
        if self.price_scale > 18
            || self.quantity_scale > 18
            || self.instrument == 0
            || self.quality & !0x03ff != 0
            || self.revision == u64::MAX
            || self
                .prices
                .iter()
                .enumerate()
                .any(|(i, &p)| !has(1 << i) && p != 0)
            || (!has(QUANTITY) && self.quantity != 0)
            || self.quantity < 0
            || (!has(EXTENT) && self.extent != 0)
            || (!has(TRADES) && self.trades != 0)
            || self.trades > self.observations
            || (!has(IDENTITY) && self.evidence != 0)
        {
            return false;
        }
        match self.kind {
            Kind::Last => self.presence == PRICE0,
            Kind::Quote => self.presence & !(0x0f | QUANTITY) == 0 && has(PRICE0),
            Kind::Depth => self.presence == (PRICE0 | QUANTITY) && self.period < 128,
            Kind::Trade => self.presence == (PRICE0 | QUANTITY) && self.quantity > 0,
            Kind::Active | Kind::Final | Kind::Correction | Kind::History => {
                self.revision > 0
                    && self.period > 0
                    && has(EXTENT)
                    && self.timestamp < self.extent
                    && (self.kind == Kind::Correction && self.presence == EXTENT
                        || self.presence & 0x0f == 0x0f
                            && self.prices[2] <= self.prices[0].min(self.prices[3])
                            && self.prices[1] >= self.prices[0].max(self.prices[3]))
            }
            Kind::Dictionary => self.presence == IDENTITY && self.evidence != 0,
            Kind::Snapshot => self.presence == PRICE0,
            Kind::Subscribe | Kind::Invalidate | Kind::Ack => self.presence == 0,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Batch {
    pub catalog: u64,
    pub session: u64,
    pub sequence: u64,
    pub records: Vec<Record>,
}
impl Batch {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            (1..u64::MAX).contains(&self.catalog)
                && (1..u64::MAX).contains(&self.session)
                && self.sequence < u64::MAX,
            "invalid epoch or sequence"
        );
        ensure!(
            (1..=MAX_RECORDS).contains(&self.records.len()),
            "invalid record count"
        );
        ensure!(self.records.iter().all(|r| r.valid()), "invalid record");
        Ok(())
    }
}

pub fn fixture(kind: Kind, instrument: u32, index: u64) -> Record {
    let timestamp = 1_790_000_000_000_000 + index as i64;
    let value = 100_483 + (index % 1000) as i64;
    let mut record = Record {
        kind,
        instrument,
        timestamp,
        revision: 0,
        price_scale: 2,
        quantity_scale: 0,
        presence: 0,
        quality: 0,
        period: 0,
        prices: [0; 4],
        quantity: 0,
        evidence: 0,
        extent: 0,
        observations: 0,
        trades: 0,
    };
    match kind {
        Kind::Last | Kind::Snapshot => {
            record.presence = PRICE0;
            record.prices[0] = value;
        }
        Kind::Quote => {
            record.presence = 7 | QUANTITY;
            record.prices = [value, value - 5, value + 5, 0];
            record.quantity = i128::from(index * 100);
        }
        Kind::Depth | Kind::Trade => {
            record.presence = PRICE0 | QUANTITY;
            record.prices[0] = value;
            record.quantity = 1234;
            record.period = (index % 10) as u16;
        }
        Kind::Active | Kind::Final | Kind::Correction | Kind::History => {
            record.presence = 15 | QUANTITY | EXTENT | TRADES;
            record.revision = index + 1;
            record.period = 60;
            record.prices = [value, value + 30, value - 10, value - 3];
            record.extent = timestamp + 60_000_000;
            record.observations = 23;
            record.trades = 22;
            record.quantity = (1i128 << 64) | 37;
            if kind == Kind::Correction {
                record.quality = 4;
            }
        }
        Kind::Dictionary => {
            record.presence = IDENTITY;
            record.evidence = (0x789a_u128 << 64) | u128::from(instrument);
        }
        Kind::Subscribe | Kind::Invalidate | Kind::Ack => (),
    }
    record
}
