use super::*;
use crate::execution::{
    AccountReport, Instruction, OrderRequest, OrderType, Product, Rejection, ReportedBalance,
    ReportedHolding, Validity,
};

fn request(q: &str, limit: Option<&str>, trigger: Option<&str>) -> OrderRequest {
    OrderRequest {
        quantity: q.parse().unwrap(),
        limit: limit.map(|v| v.parse().unwrap()),
        trigger: trigger.map(|v| v.parse().unwrap()),
    }
}

fn instruction(order_type: OrderType, product: Product, validity: Validity) -> Instruction {
    Instruction {
        order_type,
        product,
        validity,
    }
}

#[derive(Clone, Copy)]
struct Asset {
    account: Account,
    actor: Principal,
    instrument: Uuid,
    listing: Uuid,
}

impl Asset {
    async fn new(admin: &PgPool, provider: Uuid, name: &str, number: u128) -> Self {
        let (instrument, listing) = sqlx::query_as(
            "SELECT md5('exec-instrument-'||$1)::uuid,md5('exec-listing-'||$1)::uuid",
        )
        .bind(name)
        .fetch_one(admin)
        .await
        .unwrap();
        let (account, actor) = add_account(admin, number, listing, provider).await;
        Self {
            account,
            actor,
            instrument,
            listing,
        }
    }
    fn place(self, side: Side, instruction: Instruction, terms: OrderRequest) -> Command {
        change(
            self.account,
            Action::PlaceOrder {
                instrument: self.instrument,
                listing: self.listing,
                side,
                instruction,
                terms,
            },
        )
    }
    async fn submit(self, engine: &Engine<SyntheticBroker>, command: Command) -> Receipt {
        let receipt = engine.accept(self.actor, command).await.unwrap();
        assert_eq!(engine.work_once().await.unwrap().result, Step::Recorded);
        receipt
    }
    async fn project(self, engine: &Engine<SyntheticBroker>, receipt: &Receipt) -> Projection {
        order(engine, self.actor, self.account, receipt).await
    }
}

pub(super) async fn scenarios(
    admin: &PgPool,
    mock: &PgPool,
    engine: &Engine<SyntheticBroker>,
    provider: Uuid,
) {
    let equity = Asset::new(admin, provider, "equity", 40).await;
    let market = instruction(OrderType::Market, Product::Delivery, Validity::Ioc);
    denied(
        engine
            .accept(
                equity.actor,
                equity.place(Side::Buy, market, request("4", Some("0"), None)),
            )
            .await,
        Denial::InvalidTerms,
    );
    let ordinary = instruction(OrderType::Limit, Product::Delivery, Validity::Day);
    for terms in [
        request("9223372036854775808", Some("100.25"), None),
        request("5", Some("92233720368547758.25"), None),
        request("5", Some("100.251"), None),
        request("5", None, None),
        request("5", Some("0"), None),
    ] {
        denied(
            engine
                .accept(equity.actor, equity.place(Side::Buy, ordinary, terms))
                .await,
            Denial::InvalidTerms,
        );
    }
    let carry = instruction(OrderType::Limit, Product::Carry, Validity::Day);
    denied(
        engine
            .accept(
                equity.actor,
                equity.place(Side::Buy, carry, request("5", Some("100.25"), None)),
            )
            .await,
        Denial::Unsupported,
    );
    denied(
        engine
            .accept(
                equity.actor,
                equity.place(
                    Side::Buy,
                    instruction(OrderType::Limit, Product::Delivery, Validity::Gtc),
                    request("4", Some("10"), None),
                ),
            )
            .await,
        Denial::Unsupported,
    );
    denied(
        engine
            .broker_account(
                equity.actor,
                equity.account,
                equity.listing,
                Duration::from_secs(30),
            )
            .await,
        Denial::BrokerUnavailable,
    );
    let cash_cur: Uuid = sqlx::query_scalar("SELECT md5('fixture-xts')::uuid")
        .fetch_one(admin)
        .await
        .unwrap();
    let observation = AccountReport {
        account: equity.account,
        provider,
        observed_at: Utc::now() - chrono::Duration::hours(1),
        balances: vec![ReportedBalance {
            currency: cash_cur,
            available_funds: Some("250.125".parse().unwrap()),
            available_margin: None,
            utilized_margin: Some("0".parse().unwrap()),
            margin_requirement: Some("2.125".parse().unwrap()),
        }],
        positions: vec![],
        holdings: vec![ReportedHolding {
            listing: equity.listing,
            currency: cash_cur,
            quantity: "7".parse().unwrap(),
        }],
    };
    sqlx::query("INSERT INTO synthetic_broker.account_observation VALUES($1,$2)")
        .bind(equity.account.id)
        .bind(Json(&observation))
        .execute(mock)
        .await
        .unwrap();
    denied(
        engine
            .broker_account(
                equity.actor,
                equity.account,
                equity.listing,
                Duration::from_secs(30),
            )
            .await,
        Denial::BrokerStale,
    );
    let mut observation = AccountReport {
        observed_at: Utc::now(),
        ..observation
    };
    observation.balances.push(observation.balances[0].clone());
    save_observation(mock, &observation).await;
    denied(
        engine
            .broker_account(
                equity.actor,
                equity.account,
                equity.listing,
                Duration::from_secs(30),
            )
            .await,
        Denial::BrokerConflict,
    );
    observation.balances.pop();
    save_observation(mock, &observation).await;
    denied(
        engine
            .broker_account(
                operator(),
                equity.account,
                equity.listing,
                Duration::from_secs(30),
            )
            .await,
        Denial::Unauthorized,
    );

    engine
        .broker
        .script(Script {
            immediate_fill: Some((3, 1025)),
            ..Script::default()
        })
        .unwrap();
    let original = equity.place(Side::Buy, market, request("4", None, None));
    // Drop the client-side acknowledgement and recover with the original key.
    let _ = engine.accept(equity.actor, original.clone()).await.unwrap();
    let known = engine
        .store
        .command_status(equity.actor, equity.account, original.key)
        .await
        .unwrap();
    let buy = equity.submit(engine, original).await;
    assert_eq!(known.receipt, buy);
    let profile_versions: Vec<i16> =
        sqlx::query_scalar("SELECT DISTINCT version FROM execution.outbox WHERE order_id=$1")
            .bind(buy.order)
            .fetch_all(admin)
            .await
            .unwrap();
    assert_eq!(profile_versions, [2]);
    let projection = equity.project(engine, &buy).await;
    assert_eq!(
        (
            projection.status,
            projection.filled,
            projection.working.limit
        ),
        (Status::Expired, 3, None)
    );
    let history = engine
        .broker_order_history(equity.actor, equity.account, buy.order)
        .await
        .unwrap();
    assert_eq!(
        history.iter().filter_map(|r| r.fill).collect::<Vec<_>>()[0].price,
        1025
    );
    let report = engine
        .broker_account(
            equity.actor,
            equity.account,
            equity.listing,
            Duration::from_secs(30),
        )
        .await
        .unwrap();
    assert_eq!(report.positions[0].quantity, "3".parse().unwrap());
    assert_eq!(report.balances[0].available_margin, None);
    assert_eq!(
        report.balances[0].utilized_margin,
        Some("0".parse().unwrap())
    );
    assert_eq!(report.holdings[0].quantity, "7".parse().unwrap());

    let exit = |expected: &str| {
        change(
            equity.account,
            Action::ExitPosition {
                instrument: equity.instrument,
                listing: equity.listing,
                side: Side::Sell,
                product: Product::Delivery,
                quantity: "2".parse().unwrap(),
                expected_position: expected.parse().unwrap(),
            },
        )
    };
    let rejected = equity.submit(engine, exit("4")).await;
    assert_eq!(
        state(admin, &rejected).await.1.as_deref(),
        Some("broker_position_changed")
    );
    engine
        .broker
        .script(Script {
            immediate_fill: Some((2, 1050)),
            ..Script::default()
        })
        .unwrap();
    let reduced = equity.submit(engine, exit("3")).await;
    assert_eq!(
        equity.project(engine, &reduced).await.status,
        Status::Filled
    );
    let report = engine
        .broker_account(
            equity.actor,
            equity.account,
            equity.listing,
            Duration::from_secs(30),
        )
        .await
        .unwrap();
    assert_eq!(report.positions[0].quantity, "1".parse().unwrap());
    let final_exit = || {
        change(
            equity.account,
            Action::ExitPosition {
                instrument: equity.instrument,
                listing: equity.listing,
                side: Side::Sell,
                product: Product::Delivery,
                quantity: "1".parse().unwrap(),
                expected_position: "1".parse().unwrap(),
            },
        )
    };
    let (one, two) = tokio::join!(
        engine.accept(equity.actor, final_exit()),
        engine.accept(equity.actor, final_exit()),
    );
    let (one, two) = (one.unwrap(), two.unwrap());
    engine
        .broker
        .script(Script {
            immediate_fill: Some((1, 1050)),
            ..Script::default()
        })
        .unwrap();
    assert_eq!(engine.work_once().await.unwrap().result, Step::Recorded);
    assert_eq!(engine.work_once().await.unwrap().result, Step::Recorded);
    let (one, two) = (state(admin, &one).await, state(admin, &two).await);
    let mut outcomes = [one.1.as_deref(), two.1.as_deref()];
    outcomes.sort_unstable();
    assert_eq!(
        outcomes,
        [Some("broker_accepted"), Some("broker_position_changed")]
    );
    println!("EXECUTION_FINAL competing_guarded_exits one_fill one_position_rejection");
    for reason in [Rejection::Funds, Rejection::Margin, Rejection::Product] {
        engine
            .broker
            .script(Script {
                place_rejection: Some(reason),
                ..Script::default()
            })
            .unwrap();
        let rejected = equity
            .submit(
                engine,
                equity.place(Side::Buy, market, request("1", None, None)),
            )
            .await;
        let history = engine
            .broker_order_history(equity.actor, equity.account, rejected.order)
            .await
            .unwrap();
        assert_eq!(
            history[0].outcome.unwrap().1,
            crate::execution::Disposition::Rejected(reason)
        );
    }
    let financing = equity
        .submit(
            engine,
            equity.place(
                Side::Buy,
                instruction(OrderType::Limit, Product::Financing, Validity::Day),
                request("2", Some("100"), None),
            ),
        )
        .await;
    assert_eq!(
        equity
            .project(engine, &financing)
            .await
            .working
            .instruction
            .product,
        Product::Financing
    );

    for (index, name) in [
        "etf",
        "stock-future",
        "stock-option",
        "commodity-future",
        "commodity-option",
        "currency-future",
        "currency-option",
    ]
    .into_iter()
    .enumerate()
    {
        let asset = Asset::new(admin, provider, name, 41 + index as u128).await;
        let currency = name.starts_with("currency");
        let signed = name == "commodity-future";
        let product = if index == 0 {
            Product::Delivery
        } else {
            Product::Carry
        };
        let limit = if signed {
            "0"
        } else if currency {
            "1.005"
        } else {
            "100.25"
        };
        let fill = if signed {
            -25
        } else if currency {
            1005
        } else {
            10025
        };
        let qty = if currency { "0.5" } else { "5" };
        let order_request = asset.place(
            Side::Buy,
            instruction(OrderType::Limit, product, Validity::Day),
            request(qty, Some(limit), None),
        );
        let accepted = asset.submit(engine, order_request).await;
        let p = asset.project(engine, &accepted).await;
        let report = engine
            .broker
            .fill(asset.account, p.broker_order.unwrap(), 5, fill, Utc::now())
            .await
            .unwrap();
        engine.receive(report).await.unwrap();
        let p = asset.project(engine, &accepted).await;
        let (quantity, price): (String, String) = sqlx::query_as(
            "SELECT quantity::text,price::text FROM execution.fill WHERE order_id=$1",
        )
        .bind(accepted.order)
        .fetch_one(admin)
        .await
        .unwrap();
        assert_eq!(quantity, qty);
        assert_eq!(price, if signed { "-0.25" } else { limit });
        assert_eq!((p.status, p.filled), (Status::Filled, 5));
        if currency {
            let pinned: (usize, usize) =
                (p.working.total as usize, p.working.limit.unwrap() as usize);
            assert_eq!(pinned, (5, 1005));
        }
    }
    for (index, (name, denial)) in [
        ("unmapped", Denial::Mapping),
        ("inactive", Denial::Mapping),
        ("expired", Denial::Mapping),
        ("fund", Denial::Specification),
    ]
    .into_iter()
    .enumerate()
    {
        let asset = Asset::new(admin, provider, name, 50 + index as u128).await;
        denied(
            engine
                .accept(
                    asset.actor,
                    asset.place(
                        Side::Buy,
                        instruction(OrderType::Limit, Product::Carry, Validity::Day),
                        request("5", Some("100.25"), None),
                    ),
                )
                .await,
            denial,
        );
    }

    let asset = Asset::new(admin, provider, "stock-future", 60).await;
    let stop = instruction(OrderType::StopLimit, Product::Intraday, Validity::Day);
    let r = asset
        .submit(
            engine,
            asset.place(Side::Buy, stop, request("10", Some("101.25"), Some("100"))),
        )
        .await;
    let p = asset.project(engine, &r).await;
    assert_eq!(p.status, Status::AwaitingTrigger);
    let broker_id = p.broker_order.unwrap();
    assert!(
        engine
            .broker
            .fill(asset.account, broker_id, 5, 10025, Utc::now())
            .await
            .is_err()
    );
    let change_trigger = change(
        asset.account,
        Action::AmendOrder {
            order: r.order,
            expected: p.version,
            terms: request("10", Some("101.25"), Some("100.50")),
        },
    );
    let amendment = engine.accept(asset.actor, change_trigger).await.unwrap();
    engine
        .broker
        .script(Script {
            lose_response: true,
            ..Script::default()
        })
        .unwrap();
    assert_eq!(engine.work_once().await.unwrap().result, Step::Unknown);
    assert_eq!(engine.reconcile_next().await.unwrap(), Some(true));
    assert_eq!(state(admin, &amendment).await.0, "resolved");
    assert!(
        engine
            .broker
            .observe(asset.account, broker_id, 10025, Utc::now())
            .await
            .unwrap()
            .is_none()
    );
    let trigger = engine
        .broker
        .observe(asset.account, broker_id, 10300, Utc::now())
        .await
        .unwrap()
        .unwrap();
    assert!(engine.receive(trigger).await.unwrap());
    assert_eq!(asset.project(engine, &r).await.status, Status::Triggered);
    assert!(
        engine
            .broker
            .fill(asset.account, broker_id, 5, 10300, Utc::now())
            .await
            .is_err()
    );
    let fill = engine
        .broker
        .fill(asset.account, broker_id, 5, 10100, Utc::now())
        .await
        .unwrap();
    assert!(engine.receive(fill.clone()).await.unwrap());
    let p = asset.project(engine, &r).await;
    assert!(engine.receive(fill).await.unwrap());
    assert_eq!(asset.project(engine, &r).await, p);
    let amendment = asset
        .submit(
            engine,
            change(
                asset.account,
                Action::AmendOrder {
                    order: r.order,
                    expected: p.version,
                    terms: request("10", Some("101.00"), Some("100.50")),
                },
            ),
        )
        .await;
    assert_eq!(state(admin, &amendment).await.0, "resolved");
    engine
        .set_enabled(operator(), asset.account, false)
        .await
        .unwrap();
    let p = asset.project(engine, &r).await;
    denied(
        engine
            .accept(
                asset.actor,
                change(
                    asset.account,
                    Action::AmendOrder {
                        order: r.order,
                        expected: p.version,
                        terms: request("10", Some("101.00"), Some("100.50")),
                    },
                ),
            )
            .await,
        Denial::Disabled,
    );
    let cancel = change(
        asset.account,
        Action::Cancel {
            order: r.order,
            expected: p.version,
        },
    );
    engine
        .set_cancellations_enabled(operator(), asset.account, false)
        .await
        .unwrap();
    denied(
        engine.accept(asset.actor, cancel.clone()).await,
        Denial::Disabled,
    );
    engine
        .set_cancellations_enabled(operator(), asset.account, true)
        .await
        .unwrap();
    let cancel_ack = engine.accept(asset.actor, cancel).await.unwrap();
    engine
        .broker
        .script(Script {
            lose_response: true,
            ..Script::default()
        })
        .unwrap();
    assert_eq!(engine.work_once().await.unwrap().result, Step::Unknown);
    assert_eq!(engine.reconcile_next().await.unwrap(), Some(true));
    assert_eq!(state(admin, &cancel_ack).await.0, "resolved");
    assert_eq!(asset.project(engine, &r).await.status, Status::Canceled);
    engine
        .set_enabled(operator(), asset.account, true)
        .await
        .unwrap();

    let sell = instruction(OrderType::StopMarket, Product::Carry, Validity::Day);
    let mut limited = engine.broker.capabilities();
    limited.stop_market = false;
    denied(
        engine
            .store
            .accept(
                asset.actor,
                asset.place(Side::Sell, sell, request("5", None, Some("100"))),
                limited,
            )
            .await,
        Denial::Unsupported,
    );
    let before = asset
        .submit(
            engine,
            asset.place(Side::Sell, sell, request("5", None, Some("100"))),
        )
        .await;
    let pending = asset.project(engine, &before).await;
    asset
        .submit(
            engine,
            change(
                asset.account,
                Action::Cancel {
                    order: before.order,
                    expected: pending.version,
                },
            ),
        )
        .await;
    assert_eq!(
        asset.project(engine, &before).await.status,
        Status::Canceled
    );
    assert!(
        engine
            .broker
            .observe(
                asset.account,
                pending.broker_order.unwrap(),
                9700,
                Utc::now()
            )
            .await
            .unwrap()
            .is_none()
    );
    let r = engine
        .accept(
            asset.actor,
            asset.place(Side::Sell, sell, request("10", None, Some("100"))),
        )
        .await
        .unwrap();
    engine
        .broker
        .script(Script {
            lose_response: true,
            ..Script::default()
        })
        .unwrap();
    assert_eq!(engine.work_once().await.unwrap().result, Step::Unknown);
    assert_eq!(engine.reconcile_next().await.unwrap(), Some(true));
    let id = asset.project(engine, &r).await.broker_order.unwrap();
    assert!(
        engine
            .broker
            .observe(asset.account, id, 10100, Utc::now())
            .await
            .unwrap()
            .is_none()
    );
    let trigger = engine
        .broker
        .observe(asset.account, id, 9700, Utc::now())
        .await
        .unwrap()
        .unwrap();
    let fill = engine
        .broker
        .fill(asset.account, id, 10, 9675, Utc::now())
        .await
        .unwrap();
    engine.receive(fill).await.unwrap();
    assert_eq!(asset.project(engine, &r).await.quality, Quality::Incomplete);
    engine.receive(trigger).await.unwrap();
    let p = asset.project(engine, &r).await;
    assert_eq!(
        (p.status, p.filled, p.working.limit),
        (Status::Filled, 10, None)
    );
    let history = engine
        .broker_order_history(asset.actor, asset.account, r.order)
        .await
        .unwrap();
    assert_eq!(history.last().unwrap().fill.unwrap().price, 9675);
    let quarantined = asset
        .submit(
            engine,
            asset.place(Side::Sell, sell, request("5", None, Some("100"))),
        )
        .await;
    let id = asset
        .project(engine, &quarantined)
        .await
        .broker_order
        .unwrap();
    let mut bogus = engine
        .broker
        .observe(asset.account, id, 9700, Utc::now())
        .await
        .unwrap()
        .unwrap();
    assert!(engine.receive(bogus.clone()).await.unwrap());
    bogus.sequence += 1;
    bogus.status = Status::Registered;
    bogus.trigger_observed = None;
    assert!(!engine.receive(bogus).await.unwrap());
    let projection = asset.project(engine, &quarantined).await;
    assert_eq!(
        (projection.status, projection.quality),
        (Status::Triggered, Quality::Conflicted)
    );
    catalog_generation(admin, engine, asset).await;
    let total:i64=sqlx::query_scalar(
        "SELECT count(*) FROM (SELECT account,command FROM synthetic_broker.mutations GROUP BY account,command HAVING count(*)>1) repeats",
    ).fetch_one(mock).await.unwrap();
    assert_eq!(total, 0);
    println!(
        "EXPANDED_ORACLE core_order_types=4 signed_price_currency_lots=true exact_position_exit=true repeat_external_mutations={total}"
    );
}

async fn catalog_generation(admin: &PgPool, engine: &Engine<SyntheticBroker>, asset: Asset) {
    let command = || {
        asset.place(
            Side::Buy,
            instruction(OrderType::Limit, Product::Carry, Validity::Day),
            request("5", Some("100.25"), None),
        )
    };
    let live = asset.submit(engine, command()).await;
    let queued = engine.accept(asset.actor, command()).await.unwrap();
    sqlx::raw_sql(
        "INSERT INTO source.artifact(id,dataset_id,format_version,sha256,source_revision,storage_uri,byte_size,captured_at)
         VALUES (md5('execution-generation-artifact')::uuid,md5('reference-fixture-dataset')::uuid,
         'synthetic',decode(repeat('6d',32),'hex'),'execution-generation','fixture:execution-generation',0,clock_timestamp());
         BEGIN;
         INSERT INTO ops.ingestion_run(id,dataset_id,artifact_id,importer_version)
         VALUES (md5('execution-generation-run')::uuid,md5('reference-fixture-dataset')::uuid,
             md5('execution-generation-artifact')::uuid,'execution-fixture');
         SELECT ops.begin_publication(md5('execution-generation-run')::uuid);
         SELECT ops.finish_publication(0,'synthetic-execution-generation','initial',NULL);
         COMMIT;",
    ).execute(admin).await.unwrap();
    assert_eq!(engine.work_once().await.unwrap().result, Step::Denied);
    assert_eq!(
        state(admin, &queued).await.1.as_deref(),
        Some("StaleCatalog")
    );
    denied(
        engine.accept(asset.actor, command()).await,
        Denial::StaleCatalog,
    );
    let p = asset.project(engine, &live).await;
    asset
        .submit(
            engine,
            change(
                asset.account,
                Action::Cancel {
                    order: live.order,
                    expected: p.version,
                },
            ),
        )
        .await;
    assert_eq!(asset.project(engine, &live).await.status, Status::Canceled);
}

async fn save_observation(mock: &PgPool, observation: &AccountReport) {
    sqlx::query("UPDATE synthetic_broker.account_observation SET payload=$2 WHERE account=$1")
        .bind(observation.account.id)
        .bind(Json(observation))
        .execute(mock)
        .await
        .unwrap();
}
