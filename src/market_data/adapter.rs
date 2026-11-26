use std::time::{Duration, Instant};

use uuid::Uuid;

use crate::runtime::{
    CatalogStore, MarketFilter, ProviderPurpose, ProviderRoute, Resolution, Scope,
};

use super::*;

/// Feed-source authorization is separate from runtime identifier resolution.
#[derive(Debug, Clone, Copy)]
pub struct FeedAuthorization {
    source: Source,
    synthetic: bool,
}

impl FeedAuthorization {
    pub fn synthetic(source: Source) -> Result<Self> {
        Self::new(source, true)
    }
    pub fn source(self) -> Source {
        self.source
    }
    pub(super) fn is_synthetic(self) -> bool {
        self.synthetic
    }
    pub(super) fn approved_native(source: Source) -> Result<Self> {
        Self::new(source, false)
    }
    fn new(source: Source, synthetic: bool) -> Result<Self> {
        if source.provider.is_nil() || source.dataset.is_nil() {
            return Err(Fault::AccessDenied);
        }
        Ok(Self { source, synthetic })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Authentication {
    Synthetic,
    ProviderCredentials,
}

#[derive(Debug, Clone, Copy)]
pub struct FeedLimits {
    pub max_subscriptions: usize,
    pub messages_per_second: u32,
    pub max_message_bytes: usize,
}

#[derive(Debug, Clone, Copy)]
pub struct AdapterDescription {
    pub authentication: Authentication,
    pub limits: FeedLimits,
    pub capabilities: Capabilities,
}

#[derive(Debug, Clone, Copy)]
pub struct SubscribeRequest<'a> {
    pub token: &'a str,
    pub series: Option<&'a str>,
    pub scope: Scope,
    pub market: MarketFilter,
}

#[derive(Debug, Clone, Copy)]
pub struct SubscriptionAck {
    pub connection: Uuid,
    /// Provider session-local numeric dispatch slot, populated by the adapter.
    pub dispatch: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransportEvent {
    Frame(usize),
    Heartbeat,
    Disconnected,
    End,
}

/// Host-driven adapter lifecycle. Read must honor the supplied deadline and
/// return only a frame fitting the caller's bounded receive buffer.
pub trait Transport {
    fn description(&self) -> AdapterDescription;
    fn connect(&mut self, authorization: FeedAuthorization, connection: Uuid) -> Result<()>;
    fn subscribe(&mut self, request: SubscribeRequest<'_>) -> Result<SubscriptionAck>;
    fn unsubscribe(&mut self, subscription: SubscriptionAck) -> Result<()>;
    fn request_snapshot(&mut self, subscription: SubscriptionAck) -> Result<()>;
    fn receive(&mut self, buffer: &mut [u8], deadline: Instant) -> Result<TransportEvent>;
    fn close(&mut self);
}

pub trait Decoder {
    type Decoded<'a>;
    fn decode<'a>(&mut self, frame: &'a [u8]) -> Result<Self::Decoded<'a>>;
}

/// Resolves only for subscription/control plane. Callers can drop the runtime
/// snapshot after copying the binding, so engine consumers retain no old catalogs.
pub fn bind_catalog(
    store: &CatalogStore,
    authorization: FeedAuthorization,
    route: ProviderRoute,
    request: SubscribeRequest<'_>,
    max_age: Duration,
) -> Result<(Binding, Instant)> {
    bind(store, authorization, route, request, max_age, None)
}

/// A reference observation without a listing requires an independently
/// verified precision and a provider mapping to that reference instrument.
pub fn bind_catalog_reference(
    store: &CatalogStore,
    authorization: FeedAuthorization,
    route: ProviderRoute,
    request: SubscribeRequest<'_>,
    max_age: Duration,
    precision: Precision,
) -> Result<(Binding, Instant)> {
    bind(
        store,
        authorization,
        route,
        request,
        max_age,
        Some(precision),
    )
}

fn bind(
    store: &CatalogStore,
    authorization: FeedAuthorization,
    route: ProviderRoute,
    request: SubscribeRequest<'_>,
    max_age: Duration,
    reference_precision: Option<Precision>,
) -> Result<(Binding, Instant)> {
    if route.purpose != ProviderPurpose::MarketData
        || route.provider != authorization.source().provider
    {
        return Err(Fault::AccessDenied);
    }
    if request.token.is_empty()
        || request.token.len() > 255
        || request.series.is_some_and(|s| s.len() > 80)
    {
        return Err(Fault::Malformed);
    }
    let catalog = store
        .acquire_fresh(max_age)
        .map_err(|_| Fault::StaleCatalog)?;
    let resolved =
        match catalog.provider_identifier(route, request.scope, request.token, request.series) {
            Resolution::Found(target) => target,
            Resolution::NotFound => return Err(Fault::UnknownIdentifier),
            Resolution::Ambiguous => return Err(Fault::Ambiguous),
            Resolution::Expired => return Err(Fault::Expired),
            Resolution::Unsupported => return Err(Fault::Unsupported),
            Resolution::Unresolved => return Err(Fault::Unresolved),
        };
    let (listing, precision) = match resolved.target.listing {
        Some(listing) => {
            if reference_precision.is_some() {
                return Err(Fault::Unsupported);
            }
            if request
                .market
                .venue
                .is_some_and(|id| id != listing.venue_id)
                || request
                    .market
                    .segment
                    .is_some_and(|id| id != listing.segment_id)
            {
                return Err(Fault::UnknownIdentifier);
            }
            let terms = catalog.listing_terms(listing.id).ok_or(Fault::Unresolved)?;
            let precision = Precision::new(
                terms
                    .price_scale
                    .try_into()
                    .map_err(|_| Fault::InvalidNumber)?,
                terms
                    .quantity_scale
                    .try_into()
                    .map_err(|_| Fault::InvalidNumber)?,
                terms.price_tick.to_plain_string().parse()?,
                terms.quantity_step.to_plain_string().parse()?,
            )?;
            (Some(listing.id), precision)
        }
        None => {
            use crate::runtime::Kind;
            if !matches!(
                resolved.target.instrument.kind,
                Kind::Benchmark | Kind::Commodity | Kind::CurrencyPair
            ) || request.market != MarketFilter::default()
            {
                return Err(Fault::Unsupported);
            }
            let precision = reference_precision.ok_or(Fault::Unresolved)?;
            (None, precision)
        }
    };
    let version = catalog.version();
    let deadline = version.usable_until(max_age).ok_or(Fault::StaleCatalog)?;
    if Instant::now() >= deadline {
        return Err(Fault::StaleCatalog);
    }
    Ok((
        Binding {
            source: authorization.source(),
            instrument: resolved.target.instrument.id,
            listing,
            catalog_generation: catalog.generation(),
            catalog_version: version.publication,
            precision,
            valid_from: resolved.effective.from,
            valid_until: resolved.effective.until,
        },
        deadline,
    ))
}

pub struct Reconnect {
    base: Duration,
    maximum: Duration,
    attempts: u32,
    seed: u64,
}

impl Reconnect {
    pub fn new(base: Duration, maximum: Duration, seed: u64) -> Result<Self> {
        if base.is_zero() || base > maximum || maximum > Duration::from_secs(3600) {
            return Err(Fault::Limit);
        }
        Ok(Self {
            base,
            maximum,
            attempts: 0,
            seed: seed.max(1),
        })
    }
    pub fn next_delay(&mut self) -> Duration {
        let ceiling = self
            .base
            .saturating_mul(1u32 << self.attempts.min(31))
            .min(self.maximum);
        self.attempts = self.attempts.saturating_add(1);
        self.seed ^= self.seed << 13;
        self.seed ^= self.seed >> 7;
        self.seed ^= self.seed << 17;
        let half = (ceiling / 2).as_nanos() as u64;
        ceiling / 2 + Duration::from_nanos(self.seed % (half + 1))
    }
    pub fn reset(&mut self) {
        self.attempts = 0;
    }
}
