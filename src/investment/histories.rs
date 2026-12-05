use crate::reference::history::History;

pub(super) const SCHEME: History = History {
    table: "scheme_profile",
    payload: "SELECT * FROM jsonb_to_recordset($1) p(scheme_id uuid,name text,vehicle text,structure text,category text,term_date date,
        benchmark_id uuid,benchmark_role text,successor_scheme_id uuid,scheme_status text,evidence_id uuid)",
    matches: "h.scheme_id=p.scheme_id",
    columns: &["scheme_id","name","vehicle","structure","category","term_date","benchmark_id","benchmark_role","successor_scheme_id","scheme_status"],
    values: &["p.scheme_id","p.name","p.vehicle","p.structure","p.category","p.term_date","p.benchmark_id","p.benchmark_role","p.successor_scheme_id","p.scheme_status"],
    present: "true",
};

pub(super) const DEBT_TERMS: History = History {
    table: "debt_terms",
    payload: "SELECT * FROM jsonb_to_recordset($1) p(instrument_id uuid,issue_date date,maturity_date date,maturity_kind text,face_value numeric,
        coupon_kind text,fixed_coupon_rate numeric,floating_reference text,coupon_description text,
        coupon_frequency text,redemption_kind text,secured boolean,seniority text,callable boolean,
        puttable boolean,evidence_id uuid)",
    matches: "h.instrument_id=p.instrument_id",
    columns: &["instrument_id","issue_date","maturity_date","maturity_kind","face_value","coupon_kind","fixed_coupon_rate","floating_reference","coupon_description","coupon_frequency","redemption_kind","secured","seniority","callable","puttable"],
    values: &["p.instrument_id","p.issue_date","p.maturity_date","p.maturity_kind","p.face_value","p.coupon_kind","p.fixed_coupon_rate","p.floating_reference","p.coupon_description","p.coupon_frequency","p.redemption_kind","p.secured","p.seniority","p.callable","p.puttable"],
    present: "true",
};

pub(super) const DEBT_STATUS: History = History {
    table: "debt_status",
    payload: "SELECT * FROM jsonb_to_recordset($1) p(instrument_id uuid,obligation text,status text,evidence_id uuid)",
    matches: "h.instrument_id=p.instrument_id AND h.obligation=p.obligation",
    columns: &["instrument_id", "obligation", "status"],
    values: &["p.instrument_id", "p.obligation", "p.status"],
    present: "true",
};

pub(super) const PREFERENCE: History = History {
    table: "preference_terms",
    payload: "SELECT * FROM jsonb_to_recordset($1) p(instrument_id uuid,redeemable boolean,convertible boolean,redemption_date date,
        conversion_date date,evidence_id uuid)",
    matches: "h.instrument_id=p.instrument_id",
    columns: &["instrument_id","redeemable","convertible","redemption_date","conversion_date"],
    values: &["p.instrument_id","p.redeemable","p.convertible","p.redemption_date","p.conversion_date"],
    present: "true",
};

pub(super) const FUND_CODE: History = History {
    table: "fund_external_code",
    payload: "SELECT * FROM jsonb_to_recordset($1) p(authority_id uuid,external_code text,variant text,instrument_id uuid,evidence_id uuid)",
    matches: "h.authority_id=p.authority_id AND h.external_code=p.external_code AND h.variant=p.variant",
    columns: &["authority_id", "external_code", "variant", "instrument_id"],
    values: &[
        "p.authority_id",
        "p.external_code",
        "p.variant",
        "p.instrument_id",
    ],
    present: "true",
};

pub(super) const LISTING_TERMS: History = History {
    table: "listing_terms",
    payload: "SELECT * FROM jsonb_to_recordset($1) p(listing_id uuid,quote_currency_id uuid,price_scale smallint,quantity_scale smallint,
        price_tick numeric,quantity_step numeric,evidence_id uuid)",
    matches: "h.listing_id=p.listing_id",
    columns: &["listing_id","quote_currency_id","price_scale","quantity_scale","price_tick","quantity_step"],
    values: &["p.listing_id","p.quote_currency_id","p.price_scale","p.quantity_scale","p.price_tick","p.quantity_step"],
    present: "true",
};

pub(super) const REVIEWED_LISTING_TERMS: History = History {
    payload: "SELECT * FROM jsonb_to_recordset($1) p(listing_id uuid,quote_currency_id uuid,settlement_convention_id uuid,price_scale smallint,quantity_scale smallint,
        price_tick numeric,quantity_step numeric,evidence_id uuid)",
    columns: &["listing_id","quote_currency_id","settlement_convention_id","price_scale","quantity_scale","price_tick","quantity_step"],
    values: &["p.listing_id","p.quote_currency_id","p.settlement_convention_id","p.price_scale","p.quantity_scale","p.price_tick","p.quantity_step"],
    ..LISTING_TERMS
};

pub(super) const LISTING_STATUS: History = History {
    table: "lifecycle",
    payload: "SELECT * FROM jsonb_to_recordset($1) p(instrument_id uuid,listing_id uuid,status text,evidence_id uuid)",
    matches: "h.instrument_id=p.instrument_id AND h.listing_key=p.listing_id",
    columns: &["instrument_id", "listing_id", "status"],
    values: &["p.instrument_id", "p.listing_id", "p.status"],
    present: "true",
};

pub(super) const REVIEWED_LISTING_STATUS: History = History {
    payload: "SELECT * FROM jsonb_to_recordset($1) p(instrument_id uuid,listing_id uuid,status text,reason text,evidence_id uuid)",
    columns: &["instrument_id", "listing_id", "status", "reason"],
    values: &["p.instrument_id", "p.listing_id", "p.status", "p.reason"],
    ..LISTING_STATUS
};

pub(super) const LISTING_SYMBOL: History = History {
    table: "identifier_assignment",
    payload: "SELECT * FROM jsonb_to_recordset($1) p(namespace_id uuid,scope_kind text,target_kind text,scope_venue_id uuid,scope_segment_id uuid,
        value text,instrument_id uuid,listing_id uuid,listing_segment_id uuid,is_primary boolean,
        series_code text,evidence_id uuid)",
    matches: "h.namespace_id=p.namespace_id AND h.listing_id=p.listing_id AND h.is_primary",
    columns: &["namespace_id","scope_kind","target_kind","scope_venue_id","scope_segment_id","value","instrument_id","listing_id","listing_segment_id","is_primary","series_code"],
    values: &["p.namespace_id","p.scope_kind","p.target_kind","p.scope_venue_id","p.scope_segment_id","p.value","p.instrument_id","p.listing_id","p.listing_segment_id","p.is_primary","p.series_code"],
    present: "true",
};
