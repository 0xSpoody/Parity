use std::{
    collections::{HashMap, VecDeque},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::{Result, ensure};
use chrono::{DateTime, TimeDelta, Utc};
use parity_db::{
    execution::{Account, Principal, Product},
    history::ObservationId,
    market_data::{self as m, Decimal},
    portfolio::{
        self as p, Asset, Availability, CashKind, Fact, Mark, MarkKind, PositionKey, Scope,
        analytics as a,
        live::{Coverage, Holding, LivePortfolios, Summary},
    },
};
use serde::Deserialize;
use serde_json::{Value, json};
use sqlx::{
    PgConnection, PgPool,
    postgres::{PgConnectOptions, PgPoolOptions},
};
use tokio::sync::{Semaphore, mpsc, watch};
use uuid::Uuid;

const SOURCE: m::Source = m::synthetic::SOURCE;
const PAGE: usize = 32;

#[derive(Clone, Copy, Debug, sqlx::FromRow)]
struct Binding {
    listing: Uuid,
    instrument: Uuid,
    specification: Uuid,
    currency: Uuid,
    money_scale: i16,
    quantity_scale: i16,
}

#[derive(Clone, Copy)]
struct Book {
    scope: Scope,
    actor: Principal,
}

#[derive(Clone, Copy)]
struct Sample {
    at: DateTime<Utc>,
    market: u64,
    revision: i64,
    total: i128,
}

struct State {
    live: LivePortfolios,
    samples: [VecDeque<Sample>; 2],
    healthy: [bool; 2],
    epochs: [Uuid; 2],
    source_open: bool,
}

pub(super) struct Api {
    store: p::PortfolioStore,
    pool: PgPool,
    books: [Book; 2],
    generation: Uuid,
    currency: Uuid,
    scale: u8,
    currency_code: String,
    equity: Binding,
    marks: mpsc::Sender<Mark>,
    receiver: Mutex<Option<mpsc::Receiver<Mark>>>,
    ingress_dropped: AtomicU64,
    requests: Semaphore,
    calculations: Arc<Semaphore>,
    profile: Option<String>,
    state: Mutex<State>,
}

pub(super) struct Feed<C> {
    pub inner: C,
    pub api: Option<Arc<Api>>,
}

impl<C: m::Consumer> m::Consumer for Feed<C> {
    fn consume(&mut self, binding: m::Binding, event: &m::Event<'_>, applied: Instant) -> bool {
        if let Some(api) = &self.api
            && binding.listing == Some(api.equity.listing)
            && binding.instrument == api.equity.instrument
            && binding.catalog_generation == api.generation
            && binding.source == SOURCE
            && let (m::Observation::Trade { price, .. }, Some(sequence), Some(effective)) =
                (event.observation, event.sequence, event.times.exchange)
        {
            let mark = Mark {
                instrument: binding.instrument,
                listing: binding.listing,
                currency: api.equity.currency,
                specification: api.equity.specification,
                source: binding.source,
                observation: ObservationId::SourceSequence {
                    scope: api.generation,
                    sequence,
                },
                revision: 0,
                effective_at: effective,
                recorded_at: event.times.received_utc,
                fresh_until: effective + TimeDelta::seconds(5),
                kind: MarkKind::Trade,
                price: Decimal::new(i128::from(price), binding.precision.price_scale),
            };
            if api.marks.try_send(mark).is_err() {
                api.ingress_dropped.fetch_add(1, Ordering::Relaxed);
            }
        }
        self.inner.consume(binding, event, applied)
    }
}

impl Api {
    pub(super) async fn prepare(
        db: &mut PgConnection,
        writer: PgConnectOptions,
        generation: Uuid,
        accounts: [(Account, Principal); 2],
    ) -> Result<Arc<Self>> {
        p::migrate_synthetic(db).await?;
        // Fixture-only authority. The role cannot create or change permissions.
        sqlx::raw_sql(
            "GRANT USAGE ON SCHEMA source TO parity_portfolio;
             GRANT SELECT ON source.dataset_permission TO parity_portfolio",
        )
        .execute(&mut *db)
        .await?;
        sqlx::query("INSERT INTO source.provider(id,code,name) VALUES($1,'synthetic-mobile-marks','Synthetic mobile marks') ON CONFLICT(id) DO NOTHING")
            .bind(SOURCE.provider).execute(&mut *db).await?;
        sqlx::query("INSERT INTO source.dataset(id,provider_id,code,description) VALUES($1,$2,'synthetic-mobile-marks','Loopback-only market observations') ON CONFLICT(id) DO NOTHING")
            .bind(SOURCE.dataset).bind(SOURCE.provider).execute(&mut *db).await?;
        sqlx::query("INSERT INTO source.dataset_permission (dataset_id,use_code,scope_code,decision,terms_ref,effective_during)
            SELECT $1,op,'mobile-portfolio','allow','isolated synthetic fixture',tstzrange(transaction_timestamp()-interval '1 second', NULL,'[)')
            FROM unnest(ARRAY['derive','display']) AS op")
            .bind(SOURCE.dataset).execute(&mut *db).await?;
        let equity:Binding=sqlx::query_as(
            "SELECT l.id listing,l.instrument_id instrument,t.id specification,t.quote_currency_id currency,
             c.minor_unit money_scale,t.quantity_scale
             FROM instrument.listing l JOIN instrument.listing_terms t ON t.listing_id=l.id
             JOIN reference.currency c ON c.id=t.quote_currency_id
             WHERE l.id=md5('exec-listing-equity')::uuid
             AND t.effective_during @> transaction_timestamp() AND upper_inf(t.recorded_during)",
        ).fetch_one(&mut *db).await?;
        let scale = equity.money_scale.try_into()?;
        let currency_code: String =
            sqlx::query_scalar("SELECT code FROM reference.currency WHERE id=$1")
                .bind(equity.currency)
                .fetch_one(&mut *db)
                .await?;
        let books = accounts.map(|(account, actor)| Book {
            scope: Scope {
                portfolio: Uuid::new_v4(),
                account,
            },
            actor,
        });
        for book in books {
            sqlx::query("INSERT INTO portfolio.book (id,tenant,account,policy) VALUES($1,$2,$3,1)")
                .bind(book.scope.portfolio)
                .bind(book.scope.account.tenant)
                .bind(book.scope.account.id)
                .execute(&mut *db)
                .await?;
            sqlx::query("INSERT INTO portfolio.grant VALUES($1,$2,true,clock_timestamp()+interval '1 hour',false)")
                .bind(book.scope.portfolio).bind(book.actor.0).execute(&mut *db).await?;
        }
        let pool = PgPoolOptions::new()
            .max_connections(4)
            .acquire_timeout(Duration::from_millis(750))
            .connect_with(writer.options([
                ("role", "parity_portfolio"),
                ("statement_timeout", "1500"),
                ("lock_timeout", "500"),
            ]))
            .await?;
        let store = p::PortfolioStore::new(pool.clone());
        let book = books[0];
        let provider: Uuid =
            sqlx::query_scalar("SELECT provider FROM execution.account WHERE tenant=$1 AND id=$2")
                .bind(book.scope.account.tenant)
                .bind(book.scope.account.id)
                .fetch_one(&mut *db)
                .await?;
        let opened =
            DateTime::<Utc>::from_timestamp_micros(Utc::now().timestamp_micros() - 10_000_000)
                .ok_or(p::Fault::Invalid)?;
        let money = |minor| Decimal::new(minor, scale);
        let key = PositionKey {
            instrument: equity.instrument,
            listing: Some(equity.listing),
            book: PositionKey::book(Product::Delivery),
        };
        let terms = p::Terms {
            asset: Asset::Equity,
            specification: equity.specification,
            currency: equity.currency,
            money_scale: scale,
            quantity_scale: equity.quantity_scale.try_into()?,
            multiplier: Decimal::new(1, 0),
        };
        for (ordinal, fact) in [
            Fact::Cash {
                currency: equity.currency,
                scale,
                amount: money(150_000),
                category: CashKind::Deposit,
                movement: None,
            },
            Fact::Trade {
                key,
                terms,
                quantity: Decimal::new(25, 0),
                price: Decimal::new(10, 0),
                charges: Some(money(0)),
            },
        ]
        .into_iter()
        .enumerate()
        {
            store
                .append(
                    book.scope,
                    book.actor,
                    &p::Event {
                        id: Uuid::new_v4(),
                        version: 1,
                        effective_at: opened,
                        ordinal: ordinal as u32,
                        trade_date: Some(opened.date_naive()),
                        settlement_date: None,
                        provenance: p::Provenance {
                            source: provider,
                            external_id: format!("mobile-portfolio-opening/{ordinal}"),
                            evidence: format!("synthetic opening fixture {ordinal}"),
                            observed_at: opened,
                        },
                        action: p::Action::Apply { fact },
                    },
                )
                .await?;
        }
        let mut live = LivePortfolios::new(generation, SOURCE)?;
        for book in books {
            let (revision, accounting) = store.snapshot(book.scope, book.actor).await?;
            live.install(book.scope, revision, equity.currency, scale, &accounting)?;
        }
        let (marks, receiver) = mpsc::channel(256);
        Ok(Arc::new(Self {
            store,
            pool,
            books,
            generation,
            currency: equity.currency,
            scale,
            currency_code,
            equity,
            marks,
            receiver: Mutex::new(Some(receiver)),
            ingress_dropped: AtomicU64::new(0),
            requests: Semaphore::new(12),
            calculations: Arc::new(Semaphore::new(2)),
            profile: std::env::var("PARITY_PORTFOLIO_PROFILE").ok(),
            state: Mutex::new(State {
                live,
                samples: Default::default(),
                healthy: [true; 2],
                epochs: [Uuid::new_v4(), Uuid::new_v4()],
                source_open: true,
            }),
        }))
    }

    async fn update_books(&self) {
        for (slot, book) in self.books.iter().enumerate() {
            let refreshed = async {
                let pending = self.store.pending_fills(book.scope, book.actor, 16).await?;
                for (order, fill) in pending {
                    self.store
                        .import_fill(book.scope, book.actor, order, fill)
                        .await?;
                }
                let version = self
                    .store
                    .authorized_revision(book.scope, book.actor)
                    .await?;
                let install = self
                    .state
                    .lock()
                    .unwrap()
                    .live
                    .summary(book.scope, Utc::now())
                    .map_or(true, |prior| prior.accounting != version);
                if install {
                    let (revision, accounting) =
                        self.store.snapshot(book.scope, book.actor).await?;
                    self.state.lock().unwrap().live.install(
                        book.scope,
                        revision,
                        self.currency,
                        self.scale,
                        &accounting,
                    )?;
                    self.state.lock().unwrap().samples[slot].clear();
                }
                Ok::<_, anyhow::Error>(())
            }
            .await;
            let mut state = self.state.lock().unwrap();
            state.healthy[slot] = refreshed.is_ok();
            if refreshed
                .as_ref()
                .err()
                .is_some_and(|err| err.downcast_ref() == Some(&p::Fault::Scope))
            {
                state.live.remove(book.scope.portfolio);
                state.samples[slot].clear();
                state.epochs[slot] = Uuid::new_v4();
            }
        }
    }

    pub(super) async fn run(&self, mut stop: watch::Receiver<bool>) {
        let Some(mut feed) = self.receiver.lock().unwrap().take() else {
            return;
        };
        let mut timer = tokio::time::interval(Duration::from_secs(1));
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut dropped = 0;
        loop {
            tokio::select! {
                _=stop.changed()=>break,
                Some(mark)=feed.recv()=>{
                    let right_now=Utc::now().max(mark.recorded_at);
                    let mut state=self.state.lock().unwrap();
                    if !state.source_open { continue }
                    if state.live.update_price(self.generation,mark,right_now).is_err() {
                        self.ingress_dropped.fetch_add(1,Ordering::Relaxed);
                    } else if mark.revision>0 {
                        state.samples.iter_mut().for_each(VecDeque::clear);
                    }
                }
                _=timer.tick()=>{
                    if self.permit_market().await.is_err() {
                        {
                            let mut state=self.state.lock().unwrap();
                            if state.source_open {
                                state.source_open=false;
                                state.healthy=[false;2];
                                state.epochs=[Uuid::new_v4(),Uuid::new_v4()];
                                state.samples.iter_mut().for_each(VecDeque::clear);
                                if state.live.reset(self.generation,SOURCE).is_err() { break }
                            }
                        }
                        self.update_books().await;
                        continue;
                    }
                    self.state.lock().unwrap().source_open=true;
                    self.update_books().await;
                    self.sample();
                    let latest=self.ingress_dropped.load(Ordering::Relaxed);
                    if latest != dropped {
                        self.state.lock().unwrap().samples.iter_mut().for_each(VecDeque::clear);
                        println!("MOBILE_PORTFOLIO_DISPLAY_PRESSURE dropped={latest}");
                        dropped=latest;
                    }
                }
            }
        }
    }

    fn sample(&self) {
        let mut state = self.state.lock().unwrap();
        let now = Utc::now();
        for (slot, book) in self.books.iter().enumerate() {
            let Ok(snapshot) = state.live.summary(book.scope, now) else {
                continue;
            };
            if !state.healthy[slot] || snapshot.coverage != Coverage::Complete {
                continue;
            }
            let (Some(amounts), Some(at)) = (
                snapshot.amounts,
                DateTime::from_timestamp(now.timestamp(), 0),
            ) else {
                continue;
            };
            let data = &mut state.samples[slot];
            if data.back().is_some_and(|point| point.at >= at) {
                continue;
            }
            if data.len() == 256 {
                data.pop_front();
            }
            data.push_back(Sample {
                at,
                market: snapshot.market,
                revision: snapshot.accounting,
                total: amounts.economic,
            });
        }
    }

    pub(super) async fn permit_market(&self) -> Result<()> {
        let grants:i64=sqlx::query_scalar("SELECT count(DISTINCT use_code) FROM source.dataset_permission
            WHERE dataset_id=$1 AND scope_code='mobile-portfolio' AND use_code IN ('derive','display')
            AND decision='allow' AND effective_during @> statement_timestamp() AND recorded_during @> statement_timestamp()")
            .bind(SOURCE.dataset).fetch_one(&self.pool).await?;
        ensure!(grants == 2, p::Fault::Scope);
        Ok(())
    }

    pub(super) async fn permit_account(&self, account: Account, actor: Principal) -> Result<()> {
        let book = self
            .books
            .iter()
            .find(|book| book.scope.account == account && book.actor == actor)
            .ok_or(p::Fault::Scope)?;
        self.authorize(book.scope, actor).await?;
        Ok(())
    }

    async fn authorize(
        &self,
        scope: Scope,
        actor: Principal,
    ) -> Result<(i64, Option<(u128, u128)>)> {
        if self.profile.as_deref() == Some("split") {
            let (authorization, version) = tokio::join!(
                self.permit_market(),
                self.store.authorized_revision(scope, actor)
            );
            authorization?;
            Ok((version?, None))
        } else {
            let (version, pool, sql) = self
                .store
                .authorized_display_revision(scope, actor, SOURCE.dataset, "mobile-portfolio")
                .await?;
            Ok((version, Some((pool, sql))))
        }
    }

    pub(super) async fn query(
        &self,
        account: Account,
        actor: Principal,
        query: Query,
    ) -> Result<Value> {
        let _request = self
            .requests
            .try_acquire()
            .map_err(|_| parity_db::execution::Denial::Busy)?;
        let (slot, book) = self
            .books
            .iter()
            .enumerate()
            .find(|(_, b)| b.scope.account == account && b.actor == actor)
            .ok_or(p::Fault::Scope)?;
        let now = Utc::now();
        let started = Instant::now();
        let profile = self.profile.is_some() && matches!(&query, Query::Snapshot);
        let (version, first_sql) = self.authorize(book.scope, actor).await?;
        let first = started.elapsed();
        let mut reply = match query {
            Query::Snapshot => {
                let state = self.state.lock().unwrap();
                let summary = state.live.summary(book.scope, now)?;
                let pending = summary.accounting != version || !state.healthy[slot];
                summary_wire(self, state.epochs[slot], summary, version, pending)
            }
            Query::Delta {
                epoch,
                after,
                market,
            } => {
                ensure!((0..=version).contains(&after), p::Fault::Conflict);
                let (head, events) = self
                    .store
                    .history(book.scope, actor, after, PAGE as u16)
                    .await?;
                ensure!(
                    events
                        .iter()
                        .enumerate()
                        .all(|(i, row)| row.sequence == after + i as i64 + 1),
                    p::Fault::Corrupt
                );
                let through = events.last().map_or(after, |entry| entry.sequence);
                let state = self.state.lock().unwrap();
                ensure!(epoch == state.epochs[slot], p::Fault::Conflict);
                let summary = state.live.summary(book.scope, now)?;
                ensure!(market <= summary.market, p::Fault::Conflict);
                let pending = head != summary.accounting || !state.healthy[slot];
                let display = (!pending && through == head)
                    .then(|| summary_wire(self, epoch, summary, head, false));
                json!({"version":1,"epoch":epoch,"after":after,"through":through,"head":head,"entries":journal(&events),"display":display})
            }
            Query::Holdings { revision, after } => {
                let state = self.state.lock().unwrap();
                let summary = state.live.summary(book.scope, now)?;
                ensure!(
                    state.healthy[slot] && revision == version && summary.accounting == revision,
                    p::Fault::Conflict
                );
                let mut rows = state.live.holdings(book.scope, after, PAGE + 1, now)?;
                let more = rows.len() > PAGE;
                rows.truncate(PAGE);
                let next = more.then(|| rows.last().expect("bounded full page").key);
                json!({"version":1,"revision":revision,"rows":rows.into_iter().map(|r| holding(r,
                    (r.key.listing==Some(self.equity.listing)).then_some("SYN-EQUITY")
                )).collect::<Vec<_>>(),"next":next})
            }
            Query::Lots {
                key,
                revision,
                offset,
            } => {
                ensure!(revision == version && offset <= 4096, p::Fault::Conflict);
                let (captured, position) = self.store.position(book.scope, actor, key).await?;
                ensure!(captured == revision, p::Fault::Conflict);
                let rows = position.ok_or(p::Fault::Scope)?;
                let q = rows.terms.quantity_scale;
                let m = rows.terms.money_scale;
                let lots:Vec<_>=rows.lots.iter().skip(offset).take(PAGE).map(|lot|json!({
                    "id":lot.event,"acquired_at":lot.acquired_at,"quantity":decimal(Decimal::new(lot.units,q)),"gross":decimal(Decimal::new(lot.gross,m)),
                    "charges":decimal(Decimal::new(lot.charges,m))
                })).collect();
                let next = (offset + lots.len() < rows.lots.len()).then_some(offset + lots.len());
                json!({"version":1,"revision":revision,"policy":"FIFO v1","rows":lots,"next":next})
            }
            Query::Transactions { after, revision } => {
                ensure!(
                    revision == version && (0..=revision).contains(&after),
                    p::Fault::Conflict
                );
                let (head, events) = self
                    .store
                    .history(book.scope, actor, after, PAGE as u16)
                    .await?;
                ensure!(head == revision, p::Fault::Conflict);
                let through = events.last().map_or(after, |event| event.sequence);
                json!({"version":1,"revision":head,"rows":journal(&events),"next":(through<head).then_some(through)})
            }
            Query::Analytics => {
                let (samples, current) = {
                    let state = self.state.lock().unwrap();
                    let summary = state.live.summary(book.scope, now)?;
                    (
                        state.samples[slot].iter().copied().collect::<Vec<_>>(),
                        summary.market,
                    )
                };
                let guard = self
                    .calculations
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| parity_db::execution::Denial::Busy)?;
                let currency = self.currency;
                let scale = self.scale;
                tokio::task::spawn_blocking(move || {
                    let _guard = guard;
                    analytics(currency, scale, version, current, &samples)
                })
                .await?
            }
            Query::Scenario { revision, shock } => {
                ensure!(
                    revision == version && shock.is_finite() && (-0.5..=0.5).contains(&shock),
                    p::Fault::Invalid
                );
                let (summary, rows) = {
                    let state = self.state.lock().unwrap();
                    let summary = state.live.summary(book.scope, now)?;
                    ensure!(
                        state.healthy[slot]
                            && summary.accounting == version
                            && summary.coverage == Coverage::Complete
                            && summary.open_positions <= PAGE,
                        p::Fault::Conflict
                    );
                    (summary, state.live.holdings(book.scope, None, PAGE, now)?)
                };
                let guard = self
                    .calculations
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| parity_db::execution::Denial::Busy)?;
                tokio::task::spawn_blocking(move || {
                    let _guard = guard;
                    scenario(summary, &rows, shock)
                })
                .await??
            }
        };
        // Recheck independent rights after computation. An accounting edit can
        // advance the current book, while the reply retains its captured version.
        let computed = started.elapsed();
        let finalized = Instant::now();
        let (_, last_sql) = if self.profile.as_deref() == Some("split") {
            self.permit_market().await?;
            (
                self.store.authorized_revision(book.scope, actor).await?,
                None,
            )
        } else {
            self.authorize(book.scope, actor).await?
        };
        if profile {
            let authorization_recheck = finalized.elapsed().as_micros();
            let build = computed.saturating_sub(first).as_micros();
            let size_started = Instant::now();
            let bytes = serde_json::to_vec(&reply)?.len();
            reply["timings_us"] = json!({
                "first_authorization":first.as_micros(),"snapshot_value_build":build,
                "last_authorization":authorization_recheck,"sample_serialization":size_started.elapsed().as_micros(),
                "first_pool":first_sql.map(|x|x.0),"first_sqlx_statement_commit":first_sql.map(|x|x.1),
                "last_pool":last_sql.map(|x|x.0),"last_sqlx_statement_commit":last_sql.map(|x|x.1),
                "sample_payload_bytes":bytes,
            });
        }
        Ok(reply)
    }
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum Query {
    Snapshot,
    Delta {
        epoch: Uuid,
        after: i64,
        market: u64,
    },
    Holdings {
        revision: i64,
        after: Option<PositionKey>,
    },
    Lots {
        key: PositionKey,
        revision: i64,
        offset: usize,
    },
    Transactions {
        after: i64,
        revision: i64,
    },
    Analytics,
    Scenario {
        revision: i64,
        shock: f64,
    },
}

fn decimal(value: Decimal) -> Value {
    json!({"coefficient":value.coefficient.to_string(),"scale":value.scale})
}
fn available(value: Availability<Decimal>) -> Option<Value> {
    if let Availability::Available(value) = value {
        Some(decimal(value))
    } else {
        None
    }
}

fn summary_wire(api: &Api, epoch: Uuid, summary: Summary, version: i64, pending: bool) -> Value {
    let amounts = summary.amounts.unwrap_or_default();
    let money = |x| decimal(Decimal::new(x, summary.scale));
    let complete = summary.coverage == Coverage::Complete && !pending;
    let allocation: Vec<_> = summary
        .asset_value
        .into_iter()
        .filter(|_| complete)
        .map(|(asset, amount)| json!({"asset":asset,"value":money(amount)}))
        .collect();
    json!({"version":1,"epoch":epoch,"generation":summary.generation,"book":summary.scope.portfolio,
        "account":summary.scope.account.id,"revision":version,"valued_revision":summary.accounting,"market":summary.market,
        "methodology":a::METHODOLOGY_VERSION,"coverage":summary.coverage,"pending":pending,
        "currency":summary.currency,"currency_code":api.currency_code,"observed":Utc::now(),"open_positions":summary.open_positions,
        "priced_positions":summary.priced_positions,"unpriced_exposure":summary.unpriced_exposure,
        "economic":complete.then(||money(amounts.economic)),"cash":(!pending&&summary.cash_available).then(||money(amounts.cash)),
        "capital":(!pending&&summary.cash_available).then(||money(amounts.capital)),
        "income":(!pending&&summary.cash_available).then(||money(amounts.income)),
        "realized":(!pending&&summary.cash_available).then(||money(amounts.realized_gross)),
        "unrealized":complete.then(||money(amounts.unrealized_gross)),
        "long":complete.then(||money(amounts.long)),"short":complete.then(||money(amounts.short)),
        "gross":amounts.long.checked_add(amounts.short).filter(|_|complete).map(money),
        "net":amounts.long.checked_sub(amounts.short).filter(|_|complete).map(money),"allocation":allocation,
        "notional":complete.then(||money(amounts.notional))})
}

fn holding(row: Holding, symbol: Option<&str>) -> Value {
    json!({"key":row.key,"asset":row.asset,"currency":row.currency,"symbol":symbol,"quantity":decimal(row.units),
        "basis":decimal(row.basis),"realized":decimal(row.gross_realized),"value":available(row.local_value),
        "unrealized":available(row.local_unrealized),"price":row.mark.map(|m|decimal(m.price)),
        "observed":row.mark.map(|m|m.effective_at)})
}

fn journal(events: &[p::JournalEntry]) -> Vec<Value> {
    events.iter().map(|row|{
        let event=&row.event;
        let (kind,fact)=match &event.action {
            p::Action::Apply {fact}=>("apply",Some(fact)),
            p::Action::Replace {fact,..}=>("correction",Some(fact)),
            p::Action::Reverse {..}=>("reversal",None),
        };
        let (classification,quantity,amount,charges)=match fact {
            Some(Fact::Trade {quantity,price,charges,..})=>("trade",Some(decimal(*quantity)),Some(decimal(*price)),charges.map(decimal)),
            Some(Fact::Cash {amount,category,..})=>(
                match category {CashKind::Deposit=>"deposit",CashKind::Withdrawal=>"withdrawal",CashKind::Transfer=>"transfer",_=>"cash"},
                None,Some(decimal(*amount)),None),
            Some(Fact::Income {amount,..})=>("income",None,Some(decimal(*amount)),None),
            Some(Fact::Split {..}|Fact::Bonus {..}|Fact::IdentityNotice {..})=>("corporate_action",None,None,None),
            Some(Fact::Variation {observed_cash,..})=>("variation",None,Some(decimal(*observed_cash)),None),
            _=>("accounting",None,None,None),
        };
        json!({"sequence":row.sequence,"id":event.id,"kind":kind,"classification":classification,
            "quantity":quantity,"amount":amount,"charges":charges,"effective":event.effective_at,"recorded":row.recorded_at})
    }).collect()
}

fn analytics(currency: Uuid, scale: u8, revision: i64, current: u64, data: &[Sample]) -> Value {
    let values: Vec<_> = data
        .iter()
        .map(|row| {
            json!({"at":row.at,"value":decimal(Decimal::new(row.total,scale)),
        "revision":row.revision,"market":row.market})
        })
        .collect();
    let tail = data
        .iter()
        .rev()
        .take_while(|row| row.revision == revision)
        .count();
    let metrics = (|| {
        let sample = &data[data.len() - tail..];
        let first = sample.first()?;
        let last = sample.last()?;
        if sample.len() < 2
            || sample
                .windows(2)
                .any(|p| p[1].at - p[0].at != TimeDelta::seconds(1))
        {
            return None;
        }
        let mut returns = Vec::with_capacity(sample.len() - 1);
        for pair in sample.windows(2) {
            let period = a::Period::new(pair[0].at, pair[1].at).ok()?;
            let r = a::InvestmentPeriod {
                period,
                opening: pair[0].total,
                closing: pair[1].total,
            }
            .holding_period()
            .ok()?;
            returns.push(a::ReturnObservation { period, value: r });
        }
        let series = a::ReturnSeries::new(currency, a::ReturnConvention::NetTotal, returns).ok()?;
        let drawdown = a::drawdowns(&series).ok()?;
        let losses: Vec<_> = series.observations().iter().map(|row| -row.value).collect();
        let risk = a::tail_risk(
            &losses,
            0.95,
            a::LossUnit::FractionalReturn,
            a::TailModel::Historical,
            false,
        )
        .ok();
        Some(
            json!({"start":first.at,"end":last.at,"cumulative":series.cumulative().ok(),
            "absolute":last.total.checked_sub(first.total).map(|x|decimal(Decimal::new(x,scale))),
            "maximum_drawdown":drawdown.maximum.loss,"current_drawdown":drawdown.current_loss,
            "peak":drawdown.maximum.peak,"trough":drawdown.maximum.trough,"recovered":drawdown.maximum.recovered,
            "underwater_seconds":drawdown.maximum.underwater_seconds(),
            "var":risk.map(|r|r.var),"expected_shortfall":risk.map(|r|r.expected_shortfall),"confidence":0.95,
            "samples":losses.len(),"market":last.market}),
        )
    })();
    json!({"version":1,"methodology":a::METHODOLOGY_VERSION,"revision":revision,"current_market":current,
        "series":"economic_value","observation_interval_seconds":1,"metrics":metrics,"points":values})
}

fn scenario(summary: Summary, rows: &[Holding], shock: f64) -> Result<Value> {
    let currency = a::ReportingCurrency {
        id: summary.currency,
        scale: summary.scale,
    };
    let lines: Vec<_> = rows
        .iter()
        .map(|row| {
            ensure!(
                row.currency == currency.id && matches!(row.asset, Asset::Equity | Asset::Trust),
                p::Fault::Unsupported
            );
            let Availability::Available(value) = row.local_value else {
                anyhow::bail!(p::Fault::Invalid)
            };
            Ok(a::ExposureLine {
                account: summary.scope.account,
                key: Some(row.key),
                class: a::ExposureClass::from(row.asset),
                local_currency: row.currency,
                classification: None,
                economic: value.coefficient,
                market: Some(value.coefficient),
                contract_notional: None,
                premium: None,
                invested_basis: row.basis.coefficient,
                derivative_cash: 0,
            })
        })
        .collect::<Result<_>>()?;
    let mut result = a::scenario(
        &a::Exposure {
            currency,
            lines,
            total: Default::default(),
            conversion_rounding: 0,
            by_class: Default::default(),
            by_instrument: Default::default(),
            by_currency: Default::default(),
            by_sector: Default::default(),
            by_industry: Default::default(),
            by_geography: Default::default(),
            by_counterparty: Default::default(),
            by_maturity: Default::default(),
            by_expiry: Default::default(),
        },
        a::Scenario {
            shocks: &[a::Shock {
                target: a::ShockTarget::Class(a::ExposureClass::Equity),
                change: shock,
            }],
            rate_shift: 0.0,
            bond_risk: &HashMap::new(),
            allocation: &HashMap::new(),
        },
    )?;
    let cash =
        summary.amounts.unwrap_or_default().cash as f64 / 10_f64.powi(i32::from(summary.scale));
    result.economic_before += cash;
    result.economic_after_supported += cash;
    Ok(
        json!({"version":1,"methodology":a::METHODOLOGY_VERSION,"revision":summary.accounting,
        "market":summary.market,"shock":shock,"before":result.economic_before,"after":result.economic_after_supported,
        "delta":result.market_change_supported,"gross":result.gross_market,"net":result.net_market}),
    )
}
