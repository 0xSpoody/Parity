use super::*;
use chrono::Datelike;

pub(super) async fn verify(
    service: &HistoryService,
    cfg: &PgConnectOptions,
    out: &Path,
) -> Result<()> {
    let at = DateTime::parse_from_rfc3339("2025-11-03T09:00:00Z")?.to_utc();
    let until = at + TimeDelta::seconds(60);
    let mut source = md::synthetic::Session::new(28, Instant::now(), md::Policy::default())?;
    let generation = source.engine.catalog_generation();
    let template = Fixture::new(Uuid::new_v4(), Uuid::new_v4(), None, at, until)?.epoch;
    let underlier = md::synthetic::binding(0, generation, 1).instrument;
    let mut db = PgConnection::connect_with(cfg).await?;
    sqlx::raw_sql(
        "CREATE TEMP TABLE projected_contract (
          instrument uuid PRIMARY KEY, listing uuid NOT NULL, dataset uuid NOT NULL,
          specification uuid NOT NULL, underlying uuid NOT NULL,
          expiry timestamptz NOT NULL, strike numeric(16,2) NOT NULL,
          right_code text NOT NULL CHECK(right_code IN ('call','put'))
        )",
    )
    .execute(&mut db)
    .await?;
    let definitions = [
        (
            3,
            underlier,
            at + TimeDelta::days(2),
            "100.25",
            "call",
            10,
            15,
        ),
        (
            11,
            underlier,
            at + TimeDelta::days(2),
            "100.25",
            "put",
            15,
            0,
        ),
        (
            19,
            underlier,
            at + TimeDelta::seconds(2),
            "90.00",
            "call",
            100,
            900,
        ),
        (
            27,
            Uuid::new_v4(),
            at + TimeDelta::days(2),
            "100.25",
            "call",
            80,
            900,
        ),
    ];
    let mut writer = History::connect(cfg.clone()).await?;
    let dir = tempfile::tempdir()?;
    let mut sequence = 0_u64;
    for (slot, underlying, expiry, strike, right, first, latest) in definitions {
        let binding = md::synthetic::binding(slot, generation, 1);
        let mut epoch = template.clone();
        epoch.stream = Uuid::new_v4();
        epoch.epoch = Uuid::new_v4();
        epoch.series.instrument = binding.instrument;
        epoch.series.listing = binding.listing;
        epoch.series.specification = Uuid::new_v4();
        epoch.series.price_scale = binding.precision.price_scale;
        epoch.series.quantity_scale = binding.precision.quantity_scale;
        epoch.catalog_generation = generation;
        let access = super::access(Uuid::new_v4(), "synthetic-internal", &[epoch.series], &USES);
        let evidence = Evidence {
            currency: None,
            multiplier: Some(Decimal::new(5, 0)),
            quality: Quality::Observed,
            permission: service
                .admit_capture(&access, epoch.series, true, false)
                .await?
                .unwrap(),
        };
        let (spool, capture) = stream_capture(
            &dir.path().join(format!("option-{slot}")),
            epoch.clone(),
            16,
            SegmentOptions::default(),
            |_| {},
        )?;
        let scope = source.engine.connection();
        for (seconds, quantity) in [(0, first), (1, latest)] {
            sequence += 1;
            let time = at + TimeDelta::seconds(seconds);
            let mut wire = Vec::new();
            wire.push(12); // PAR2 open-interest observation.
            wire.extend_from_slice(&(slot as u32).to_le_bytes());
            wire.extend_from_slice(&sequence.to_le_bytes());
            wire.extend_from_slice(&time.date_naive().num_days_from_ce().to_le_bytes());
            wire.extend_from_slice(&time.timestamp_micros().to_le_bytes());
            wire.extend_from_slice(&[
                binding.precision.price_scale,
                binding.precision.quantity_scale,
                0,
                0,
                0,
                0,
            ]);
            wire.extend_from_slice(&i64::to_le_bytes(quantity));
            let frame = md::Frame::new(&wire, time, Instant::now())?;
            let mut consumer = InterestSink {
                epoch: &epoch,
                scope,
                evidence,
                capture: &capture,
                error: None,
            };
            source.on_frame(&frame, &mut consumer)?;
            if let Some(error) = consumer.error {
                return Err(error);
            }
        }
        capture.finish(true)?;
        let report = spool
            .drain_authorized(
                cfg.clone(),
                DrainOptions::default(),
                service,
                &access,
                |_| {},
            )
            .await?;
        assert!(report.sealed && report.gap.is_none());
        assert_eq!(report.through, 3);
        assert_eq!(writer.confirmed(&epoch).await?.unwrap().through, 3);
        sqlx::query(
            "INSERT INTO projected_contract VALUES($1,$2,$3,$4,$5,$6,$7::text::numeric,$8)",
        )
        .bind(binding.instrument)
        .bind(binding.listing)
        .bind(binding.source.dataset)
        .bind(epoch.series.specification)
        .bind(underlying)
        .bind(expiry)
        .bind(strike)
        .bind(right)
        .execute(&mut db)
        .await?;
    }
    let query="SELECT c.right_code,c.strike::text,old.amount,new.amount,(new.amount::numeric-old.amount::numeric)::text
        FROM projected_contract c JOIN history_slice.stream s
          ON s.series->>'instrument'=c.instrument::text AND s.series->>'listing'=c.listing::text
          AND s.series->>'specification'=c.specification::text AND s.series->'source'->>'dataset'=c.dataset::text
        JOIN LATERAL (
          SELECT (i.body->'payload'->>'value')::bigint amount FROM history_slice.observation f
          JOIN history_slice.observation_identity i USING(stream,identity,effective)
          WHERE f.stream=s.id AND f.kind='open_interest' AND f.effective >= $1 AND f.effective < $2
          ORDER BY f.effective LIMIT 1
        ) old ON true
        JOIN LATERAL (
          SELECT (i.body->'payload'->>'value')::bigint amount FROM history_slice.observation f
          JOIN history_slice.observation_identity i USING(stream,identity,effective)
          WHERE f.stream=s.id AND f.kind='open_interest' AND f.effective >= $1 AND f.effective < $2
          ORDER BY f.effective DESC LIMIT 1
        ) new ON true
        WHERE c.underlying=$3 AND c.expiry >= $2 AND c.expiry <= $4
        ORDER BY c.strike,c.right_code";
    let mut elapsed = Vec::new();
    for _ in 0..30 {
        let now = Instant::now();
        let rows: Vec<(String, String, i64, i64, String)> = sqlx::query_as(query)
            .bind(at)
            .bind(until)
            .bind(underlier)
            .bind(at + TimeDelta::days(3))
            .persistent(false)
            .fetch_all(&mut db)
            .await?;
        elapsed.push(now.elapsed().as_nanos());
        assert_eq!(
            rows,
            [
                ("call".into(), "100.25".into(), 10, 15, "5".into()),
                ("put".into(), "100.25".into(), 15, 0, "-15".into())
            ]
        );
    }
    let explain = format!("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {query}");
    let plan: Json<serde_json::Value> = sqlx::query_scalar(&explain)
        .bind(at)
        .bind(until)
        .bind(underlier)
        .bind(at + TimeDelta::days(3))
        .persistent(false)
        .fetch_one(&mut db)
        .await?;
    std::fs::write(
        out.join("derivative-chain.json"),
        serde_json::to_vec_pretty(&json!({
            "contracts":4, "eligible_contracts":2,"samples_ns":elapsed,"plan":plan.0,
            "oracle":"exact strike, signed OI delta, zero, live expiry, listing, source, and underlying",
        }))?,
    )?;
    Ok(())
}

struct InterestSink<'a> {
    epoch: &'a parity_db::history::Epoch,
    scope: Uuid,
    evidence: Evidence,
    capture: &'a parity_db::history::Capture,
    error: Option<anyhow::Error>,
}

impl md::Consumer for InterestSink<'_> {
    fn consume(&mut self, binding: md::Binding, event: &md::Event<'_>, _at: Instant) -> bool {
        let id = ObservationId::SourceSequence {
            scope: self.scope,
            sequence: event.sequence.expect("PAR2 sequence"),
        };
        match ObservationRecord::accepted(
            self.epoch,
            binding,
            event,
            id,
            Clock::Exchange,
            self.evidence,
        ) {
            Ok(record) => self.capture.offer(Frame::observed(record, Vec::new())),
            Err(error) => {
                self.error = Some(error);
                false
            }
        }
    }
}
