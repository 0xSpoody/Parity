use crate::model::{Batch, Kind, MAX_FRAME, MAX_RECORDS, Record};
use anyhow::{Result, anyhow, ensure};
use bytes::{Buf, BufMut, Bytes};
use clap::ValueEnum;
use parity_eval_sbe::{
    ReadBuf, WriteBuf,
    batch_codec::{self, BatchDecoder, BatchEncoder, encoder::RecordsEncoder},
    message_header_codec::{self, MessageHeaderDecoder},
};
use prost::Message;

#[derive(Clone, Copy, Debug, ValueEnum)]
pub enum Codec {
    Fixed,
    Proto,
    Sbe,
}

const FIXED_HEAD: usize = 28;
const SBE_HEAD: usize = 36;
const ROW: usize = 108;

impl Codec {
    pub fn encode(self, batch: &Batch) -> Result<Bytes> {
        batch.validate()?;
        let data = match self {
            Self::Fixed => encode_fixed(batch),
            Self::Proto => PbBatch::from(batch).encode_to_vec(),
            Self::Sbe => encode_sbe(batch)?,
        };
        ensure!(data.len() <= MAX_FRAME, "encoded frame too large");
        Ok(data.into())
    }
    pub fn decode(self, bytes: &[u8]) -> Result<Batch> {
        ensure!(!bytes.is_empty() && bytes.len() <= MAX_FRAME, "frame size");
        let result = match self {
            Self::Fixed => decode_fixed(bytes)?,
            Self::Proto => PbBatch::decode(bytes)?.try_into()?,
            Self::Sbe => decode_sbe(bytes)?,
        };
        result.validate()?;
        Ok(result)
    }
}

fn encode_fixed(batch: &Batch) -> Vec<u8> {
    let mut out = Vec::with_capacity(FIXED_HEAD + ROW * batch.records.len());
    out.put_slice(b"P1");
    out.put_u16_le(batch.records.len() as u16);
    out.put_u64_le(batch.catalog);
    out.put_u64_le(batch.session);
    out.put_u64_le(batch.sequence);
    for r in &batch.records {
        for n in [r.kind as u8, r.price_scale, r.quantity_scale, r.presence] {
            out.put_u8(n);
        }
        out.put_u16_le(r.quality);
        out.put_u16_le(r.period);
        out.put_u32_le(r.instrument);
        out.put_i64_le(r.timestamp);
        out.put_u64_le(r.revision);
        for p in r.prices {
            out.put_i64_le(p);
        }
        out.put_i128_le(r.quantity);
        out.put_u128_le(r.evidence);
        out.put_i64_le(r.extent);
        out.put_u32_le(r.observations);
        out.put_u32_le(r.trades);
    }
    out
}

fn decode_fixed(mut bytes: &[u8]) -> Result<Batch> {
    ensure!(
        bytes.len() >= FIXED_HEAD && &bytes[..2] == b"P1",
        "fixed header"
    );
    bytes.advance(2);
    let count = usize::from(bytes.get_u16_le());
    let mut batch = Batch {
        catalog: bytes.get_u64_le(),
        session: bytes.get_u64_le(),
        sequence: bytes.get_u64_le(),
        records: Vec::new(),
    };
    ensure!(
        count <= MAX_RECORDS && bytes.len() == count * ROW,
        "fixed row count"
    );
    batch.records.reserve_exact(count);
    for _ in 0..count {
        batch.records.push(Record {
            kind: Kind::parse(bytes.get_u8())?,
            price_scale: bytes.get_u8(),
            quantity_scale: bytes.get_u8(),
            presence: bytes.get_u8(),
            quality: bytes.get_u16_le(),
            period: bytes.get_u16_le(),
            instrument: bytes.get_u32_le(),
            timestamp: bytes.get_i64_le(),
            revision: bytes.get_u64_le(),
            prices: std::array::from_fn(|_| bytes.get_i64_le()),
            quantity: bytes.get_i128_le(),
            evidence: bytes.get_u128_le(),
            extent: bytes.get_i64_le(),
            observations: bytes.get_u32_le(),
            trades: bytes.get_u32_le(),
        });
    }
    Ok(batch)
}

fn encode_sbe(batch: &Batch) -> Result<Vec<u8>> {
    let mut out = vec![0; SBE_HEAD + ROW * batch.records.len()];
    let mut header = BatchEncoder::default()
        .wrap(WriteBuf::new(&mut out), 8)
        .header(0);
    let mut encoder = header.parent().map_err(|e| anyhow!("{e:?}"))?;
    encoder
        .catalog(batch.catalog)
        .session(batch.session)
        .sequence(batch.sequence);
    let mut rows = encoder.records_encoder(batch.records.len() as u16, RecordsEncoder::default());
    for r in &batch.records {
        ensure!(
            rows.advance().map_err(|e| anyhow!("{e:?}"))?.is_some(),
            "SBE group exhausted"
        );
        rows.kind(r.kind as u8)
            .price_scale(r.price_scale)
            .quantity_scale(r.quantity_scale)
            .presence(r.presence)
            .quality(r.quality)
            .period(r.period)
            .instrument(r.instrument)
            .timestamp(r.timestamp)
            .revision(r.revision)
            .prices(&r.prices)
            .quantity_high((r.quantity >> 64) as i64)
            .quantity_low(r.quantity as u64)
            .evidence_high((r.evidence >> 64) as u64)
            .evidence_low(r.evidence as u64)
            .extent(r.extent)
            .observations(r.observations)
            .trades(r.trades);
    }
    Ok(out)
}

fn decode_sbe(bytes: &[u8]) -> Result<Batch> {
    ensure!(bytes.len() >= SBE_HEAD, "SBE header");
    let header = MessageHeaderDecoder::default().wrap(ReadBuf::new(bytes), 0);
    ensure!(
        header.block_length() == batch_codec::SBE_BLOCK_LENGTH
            && header.template_id() == batch_codec::SBE_TEMPLATE_ID
            && header.schema_id() == parity_eval_sbe::SBE_SCHEMA_ID
            && header.version() == parity_eval_sbe::SBE_SCHEMA_VERSION
            && message_header_codec::ENCODED_LENGTH == 8,
        "unsupported SBE schema"
    );
    let block = u16::from_le_bytes([bytes[32], bytes[33]]) as usize;
    let count = u16::from_le_bytes([bytes[34], bytes[35]]) as usize;
    ensure!(
        block == ROW && count <= MAX_RECORDS && bytes.len() == SBE_HEAD + count * ROW,
        "SBE group bounds"
    );
    let decoder = BatchDecoder::default().header(header, 0);
    let mut batch = Batch {
        catalog: decoder.catalog(),
        session: decoder.session(),
        sequence: decoder.sequence(),
        records: Vec::with_capacity(count),
    };
    let mut rows = decoder.records_decoder();
    while rows.advance().map_err(|e| anyhow!("{e:?}"))?.is_some() {
        batch.records.push(Record {
            kind: Kind::parse(rows.kind())?,
            price_scale: rows.price_scale(),
            quantity_scale: rows.quantity_scale(),
            presence: rows.presence(),
            quality: rows.quality(),
            period: rows.period(),
            instrument: rows.instrument(),
            timestamp: rows.timestamp(),
            revision: rows.revision(),
            prices: rows.prices(),
            quantity: join(rows.quantity_high(), rows.quantity_low()),
            evidence: (u128::from(rows.evidence_high()) << 64) | u128::from(rows.evidence_low()),
            extent: rows.extent(),
            observations: rows.observations(),
            trades: rows.trades(),
        });
    }
    Ok(batch)
}

fn join(high: i64, low: u64) -> i128 {
    (i128::from(high) << 64) | i128::from(low)
}

#[derive(Clone, PartialEq, Message)]
struct PbBatch {
    #[prost(uint64, tag = "1")]
    catalog: u64,
    #[prost(uint64, tag = "2")]
    session: u64,
    #[prost(uint64, tag = "3")]
    sequence: u64,
    #[prost(message, repeated, tag = "4")]
    records: Vec<PbRecord>,
    #[prost(uint32, tag = "5")]
    version: u32,
}

#[derive(Clone, PartialEq, Message)]
struct PbRecord {
    #[prost(uint32, tag = "1")]
    kind: u32,
    #[prost(uint32, tag = "2")]
    price_scale: u32,
    #[prost(uint32, tag = "3")]
    quantity_scale: u32,
    #[prost(uint32, tag = "4")]
    presence: u32,
    #[prost(uint32, tag = "5")]
    quality: u32,
    #[prost(uint32, tag = "6")]
    period: u32,
    #[prost(uint32, tag = "7")]
    instrument: u32,
    #[prost(sint64, tag = "8")]
    timestamp: i64,
    #[prost(uint64, tag = "9")]
    revision: u64,
    #[prost(sint64, repeated, packed = "true", tag = "10")]
    prices: Vec<i64>,
    #[prost(sint64, tag = "11")]
    quantity_high: i64,
    #[prost(uint64, tag = "12")]
    quantity_low: u64,
    #[prost(fixed64, tag = "13")]
    evidence_high: u64,
    #[prost(fixed64, tag = "14")]
    evidence_low: u64,
    #[prost(sint64, tag = "15")]
    extent: i64,
    #[prost(uint32, tag = "16")]
    observations: u32,
    #[prost(uint32, tag = "17")]
    trades: u32,
}

impl From<&Batch> for PbBatch {
    fn from(value: &Batch) -> Self {
        let records = value
            .records
            .iter()
            .map(|r| PbRecord {
                kind: r.kind as u32,
                price_scale: r.price_scale.into(),
                quantity_scale: r.quantity_scale.into(),
                presence: r.presence.into(),
                quality: r.quality.into(),
                period: r.period.into(),
                instrument: r.instrument,
                timestamp: r.timestamp,
                revision: r.revision,
                prices: r.prices.to_vec(),
                quantity_high: (r.quantity >> 64) as i64,
                quantity_low: r.quantity as u64,
                evidence_high: (r.evidence >> 64) as u64,
                evidence_low: r.evidence as u64,
                extent: r.extent,
                observations: r.observations,
                trades: r.trades,
            })
            .collect();
        Self {
            catalog: value.catalog,
            session: value.session,
            sequence: value.sequence,
            records,
            version: 1,
        }
    }
}
impl TryFrom<PbBatch> for Batch {
    type Error = anyhow::Error;
    fn try_from(p: PbBatch) -> Result<Self> {
        ensure!(
            p.version == 1 && p.records.len() <= MAX_RECORDS,
            "unsupported Protobuf schema or record count"
        );
        let records = p
            .records
            .into_iter()
            .map(|r| {
                Ok(Record {
                    kind: Kind::parse(r.kind.try_into()?)?,
                    price_scale: r.price_scale.try_into()?,
                    quantity_scale: r.quantity_scale.try_into()?,
                    presence: r.presence.try_into()?,
                    quality: r.quality.try_into()?,
                    period: r.period.try_into()?,
                    instrument: r.instrument,
                    timestamp: r.timestamp,
                    revision: r.revision,
                    prices: r
                        .prices
                        .try_into()
                        .map_err(|_| anyhow!("invalid OHLC width"))?,
                    quantity: join(r.quantity_high, r.quantity_low),
                    evidence: (u128::from(r.evidence_high) << 64) | u128::from(r.evidence_low),
                    extent: r.extent,
                    observations: r.observations,
                    trades: r.trades,
                })
            })
            .collect::<Result<_>>()?;
        Ok(Self {
            catalog: p.catalog,
            session: p.session,
            sequence: p.sequence,
            records,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{EXTENT, PRICE0, QUANTITY, fixture};
    #[test]
    fn exact_roundtrip_and_bounds() {
        for codec in [Codec::Fixed, Codec::Sbe, Codec::Proto] {
            let records = (1..=13)
                .map(|k| fixture(Kind::parse(k).unwrap(), k.into(), 11))
                .collect();
            let mut batch = Batch {
                catalog: 2,
                session: 3,
                sequence: 4,
                records,
            };
            batch.records[0].prices[0] = 0;
            batch.records[1].prices[0] = -12;
            batch.records[1].quantity = 0;
            let mut missing_quantity = batch.records[1];
            missing_quantity.presence &= !QUANTITY;
            batch.records.push(missing_quantity);
            let mut tombstone = fixture(Kind::Correction, 4, 0);
            tombstone.presence = EXTENT;
            tombstone.prices = [0; 4];
            tombstone.quantity = 0;
            tombstone.trades = 0;
            tombstone.observations = 0;
            batch.records.push(tombstone);
            let mut boundary = fixture(Kind::Trade, 5, 0);
            boundary.presence = PRICE0 | QUANTITY;
            boundary.prices[0] = i64::MIN + 1;
            boundary.quantity = i128::MAX - 1;
            batch.records.push(boundary);
            let data = codec.encode(&batch).unwrap();
            assert_eq!(codec.decode(&data).unwrap(), batch);
            let mut altered = data.to_vec();
            match codec {
                Codec::Fixed => altered[1] = b'2',
                Codec::Sbe => altered[6] = 1,
                Codec::Proto => altered.extend_from_slice(&[0x28, 2]),
            }
            assert!(codec.decode(&altered).is_err());
            if matches!(codec, Codec::Proto) {
                let mut additive = data.to_vec();
                additive.extend_from_slice(&[0xf0, 0x01, 1]);
                assert_eq!(codec.decode(&additive).unwrap(), batch);
            }
            assert!(codec.decode(&data[..data.len() - 1]).is_err());
            assert!(codec.decode(&vec![0; MAX_FRAME + 1]).is_err());
            batch.records[0].price_scale = 19;
            assert!(codec.encode(&batch).is_err());
        }
    }
}
