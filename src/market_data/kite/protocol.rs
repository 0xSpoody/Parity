use super::super::{Fault, Result};
use serde::{Deserialize, Serialize};

pub const MAX_PACKETS: usize = 3_000;
pub const MAX_BINARY: usize = 2 + MAX_PACKETS * (2 + 184);
pub const MAX_TEXT: usize = 16 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Mode {
    Ltp,
    Quote,
    Full,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Segment {
    Nse = 1,
    Nfo = 2,
    Cds = 3,
    Bse = 4,
    Bfo = 5,
    Bcd = 6,
    Mcx = 7,
    Index = 9,
    Nco = 12,
}

impl Segment {
    pub fn from_token(token: u32) -> Result<Self> {
        match token.to_le_bytes()[0] {
            1 => Ok(Self::Nse),
            2 => Ok(Self::Nfo),
            3 => Ok(Self::Cds),
            4 => Ok(Self::Bse),
            5 => Ok(Self::Bfo),
            6 => Ok(Self::Bcd),
            7 => Ok(Self::Mcx),
            9 => Ok(Self::Index),
            12 => Ok(Self::Nco),
            _ => Err(Fault::Unsupported),
        }
    }

    pub fn scale(self) -> u8 {
        match self {
            Self::Cds => 7,
            Self::Bcd | Self::Nco => 4,
            _ => 2,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub enum Frame<'a> {
    Heartbeat,
    Packets(Packets<'a>),
}

impl<'a> Frame<'a> {
    pub fn decode(bytes: &'a [u8]) -> Result<Self> {
        if bytes.len() == 1 {
            return Ok(Self::Heartbeat);
        }
        if bytes.len() > MAX_BINARY {
            return Err(Fault::Limit);
        }
        let (head, mut body) = bytes.split_first_chunk::<2>().ok_or(Fault::Malformed)?;
        let count = usize::from(u16::from_be_bytes(*head));
        if count == 0 {
            return Err(Fault::Malformed);
        }
        if count > MAX_PACKETS {
            return Err(Fault::Limit);
        }
        let packets = Packets { body, count };
        // Validate framing before admitting any packet. Known packet fields
        // are subsequently read through validated variants and fixed offsets.
        for _ in 0..count {
            let (packet, rest) = split(body).ok_or(Fault::Malformed)?;
            if !matches!(packet.len(), 8 | 28 | 32 | 44 | 184) {
                return Err(Fault::Unsupported);
            }
            body = rest;
        }
        if !body.is_empty() {
            return Err(Fault::Malformed);
        }
        Ok(Self::Packets(packets))
    }
}

fn split(body: &[u8]) -> Option<(&[u8], &[u8])> {
    let (length, rest) = body.split_first_chunk::<2>()?;
    rest.split_at_checked(usize::from(u16::from_be_bytes(*length)))
}

#[derive(Debug, Clone, Copy)]
pub struct Packets<'a> {
    body: &'a [u8],
    count: usize,
}
impl<'a> Iterator for Packets<'a> {
    type Item = Packet<'a>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.count == 0 {
            return None;
        }
        let (body, rest) = split(self.body).expect("validated frame");
        self.body = rest;
        self.count -= 1;
        Some(Packet(body))
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.count, Some(self.count))
    }
}
impl ExactSizeIterator for Packets<'_> {}

#[derive(Debug, Clone, Copy)]
pub struct Packet<'a>(&'a [u8]);

impl<'a> Packet<'a> {
    pub fn token(self) -> u32 {
        self.word(0)
    }
    pub fn segment(self) -> Result<Segment> {
        let segment = Segment::from_token(self.token())?;
        if matches!(self.0.len(), 28 | 32) && segment != Segment::Index
            || matches!(self.0.len(), 44 | 184) && segment == Segment::Index
        {
            return Err(Fault::Malformed);
        }
        Ok(segment)
    }
    pub fn mode(self) -> Mode {
        match self.0.len() {
            8 => Mode::Ltp,
            28 | 44 => Mode::Quote,
            _ => Mode::Full,
        }
    }
    pub(super) fn word(self, offset: usize) -> u32 {
        u32::from_be_bytes(
            self.0[offset..offset + 4]
                .try_into()
                .expect("packet layout"),
        )
    }
    pub(super) fn price(self, offset: usize) -> i64 {
        i64::from(self.word(offset) as i32)
    }
    pub(super) fn depth(self) -> impl ExactSizeIterator<Item = (u32, i64, u16)> + 'a {
        self.0[64..].as_chunks::<12>().0.iter().map(|row| {
            (
                u32::from_be_bytes(row[..4].try_into().expect("depth quantity")),
                i64::from(i32::from_be_bytes(
                    row[4..8].try_into().expect("depth price"),
                )),
                u16::from_be_bytes(row[8..10].try_into().expect("depth orders")),
            )
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TextControl {
    ProviderError,
    Notice,
    OrderPostback,
    Unknown,
}

pub fn decode_text(text: &str) -> Result<TextControl> {
    if text.len() > MAX_TEXT {
        return Err(Fault::Limit);
    }
    let msg: serde_json::Value = serde_json::from_str(text).map_err(|_| Fault::Malformed)?;
    let data = msg.get("data");
    match msg.get("type").and_then(|value| value.as_str()) {
        Some("error") if data.is_some_and(serde_json::Value::is_string) => {
            Ok(TextControl::ProviderError)
        }
        Some("message") if data.is_some_and(serde_json::Value::is_string) => {
            Ok(TextControl::Notice)
        }
        Some("order") if data.is_some_and(serde_json::Value::is_object) => {
            Ok(TextControl::OrderPostback)
        }
        Some("error" | "message" | "order") | None => Err(Fault::Malformed),
        Some(_) => Ok(TextControl::Unknown),
    }
}
