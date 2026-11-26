CREATE SCHEMA reference;
CREATE SCHEMA source;
CREATE EXTENSION btree_gist WITH SCHEMA reference;

CREATE DOMAIN reference.code AS text COLLATE "C"
    CHECK (VALUE ~ '^[A-Za-z0-9][A-Za-z0-9._:-]{0,79}$');

-- Bound significant precision without silently rounding source values.
CREATE DOMAIN reference.exact_value AS numeric
    CHECK (abs(VALUE) < 100000000000000000000::numeric AND min_scale(VALUE) <= 18);

CREATE DOMAIN reference.time_range AS tstzrange
    CHECK (NOT isempty(VALUE) AND lower_inc(VALUE) AND NOT upper_inc(VALUE)
        AND isfinite(lower(VALUE)) AND (upper_inf(VALUE) OR isfinite(upper(VALUE))));

CREATE FUNCTION reference.guard_recorded_range()
RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.recorded_during IS DISTINCT FROM tstzrange(transaction_timestamp(), NULL, '[)') THEN
            RAISE EXCEPTION 'recorded history must open at this transaction time' USING ERRCODE = '23514';
        END IF;
    ELSIF NOT upper_inf(OLD.recorded_during)
        OR transaction_timestamp() <= lower(OLD.recorded_during)
        OR NEW.recorded_during IS DISTINCT FROM tstzrange(lower(OLD.recorded_during), transaction_timestamp(), '[)')
    THEN
        RAISE EXCEPTION 'only a current recorded range can be closed at this transaction time' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TABLE source.provider (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    code reference.code NOT NULL UNIQUE,
    name text NOT NULL CHECK (btrim(name) <> '')
);

CREATE TABLE source.dataset (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    provider_id uuid NOT NULL REFERENCES source.provider,
    code reference.code NOT NULL,
    description text NOT NULL CHECK (btrim(description) <> ''),
    UNIQUE (provider_id, code)
);

CREATE TABLE source.artifact (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    dataset_id uuid NOT NULL REFERENCES source.dataset,
    format_version reference.code NOT NULL,
    sha256 bytea NOT NULL CHECK (octet_length(sha256) = 32),
    source_revision text COLLATE "C" NOT NULL CHECK (btrim(source_revision) <> ''),
    storage_uri text NOT NULL CHECK (btrim(storage_uri) <> ''),
    byte_size bigint NOT NULL CHECK (byte_size >= 0),
    source_published_at timestamptz CHECK (isfinite(source_published_at)),
    captured_at timestamptz NOT NULL CHECK (isfinite(captured_at)),
    recorded_at timestamptz NOT NULL DEFAULT transaction_timestamp(),
    UNIQUE (dataset_id, source_revision, format_version, sha256),
    UNIQUE (id, dataset_id)
);

CREATE TABLE source.evidence (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    artifact_id uuid NOT NULL REFERENCES source.artifact,
    locator text COLLATE "C" NOT NULL CHECK (length(locator) BETWEEN 1 AND 500 AND btrim(locator) = locator),
    basis text NOT NULL CHECK (basis IN ('observed', 'inferred', 'derived')),
    method_ref reference.code,
    CHECK ((basis = 'observed') = (method_ref IS NULL)),
    UNIQUE NULLS NOT DISTINCT (artifact_id, locator, basis, method_ref)
);

CREATE TABLE source.dataset_permission (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    dataset_id uuid NOT NULL REFERENCES source.dataset,
    use_code reference.code NOT NULL,
    scope_code reference.code NOT NULL,
    decision text NOT NULL CHECK (decision IN ('allow', 'deny', 'unknown')),
    terms_ref text NOT NULL CHECK (btrim(terms_ref) <> ''),
    effective_during reference.time_range NOT NULL,
    recorded_during reference.time_range NOT NULL DEFAULT tstzrange(transaction_timestamp(), NULL, '[)'),
    EXCLUDE USING gist (dataset_id WITH =, use_code WITH =, scope_code WITH =,
        effective_during WITH &&, recorded_during WITH &&)
);

CREATE TABLE source.provider_capability (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    provider_id uuid NOT NULL REFERENCES source.provider,
    code reference.code NOT NULL,
    description text NOT NULL CHECK (btrim(description) <> ''),
    UNIQUE (provider_id, code)
);

CREATE TABLE reference.currency (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    code reference.code NOT NULL UNIQUE,
    name text NOT NULL CHECK (btrim(name) <> ''),
    minor_unit smallint CHECK (minor_unit BETWEEN 0 AND 18)
);

CREATE TABLE reference.venue (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    code reference.code NOT NULL UNIQUE,
    name text NOT NULL CHECK (btrim(name) <> '')
);

CREATE TABLE reference.trading_calendar (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    code reference.code NOT NULL UNIQUE,
    timezone_name text NOT NULL CHECK (
        timezone_name ~ '^(UTC|[A-Za-z_]+(/[A-Za-z0-9_+.-]+)+)$'
        AND timezone(timezone_name, TIMESTAMPTZ '2000-01-01 00:00+00') IS NOT NULL
    )
);

CREATE TABLE reference.segment (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    venue_id uuid NOT NULL REFERENCES reference.venue,
    calendar_id uuid NOT NULL REFERENCES reference.trading_calendar,
    code reference.code NOT NULL,
    name text NOT NULL CHECK (btrim(name) <> ''),
    UNIQUE (venue_id, code),
    UNIQUE (id, venue_id)
);

CREATE TABLE reference.trading_day (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    calendar_id uuid NOT NULL REFERENCES reference.trading_calendar,
    trading_date date NOT NULL CHECK (isfinite(trading_date)),
    disposition text NOT NULL CHECK (disposition IN ('open', 'special', 'closed')),
    allows_sessions boolean GENERATED ALWAYS AS (disposition <> 'closed') STORED,
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    recorded_during reference.time_range NOT NULL DEFAULT tstzrange(transaction_timestamp(), NULL, '[)'),
    UNIQUE (id, allows_sessions),
    EXCLUDE USING gist (calendar_id WITH =, trading_date WITH =, recorded_during WITH &&)
);

CREATE TABLE reference.trading_session (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    day_id uuid NOT NULL,
    open_day boolean GENERATED ALWAYS AS (true) STORED,
    session_code reference.code NOT NULL,
    session_during reference.time_range NOT NULL CHECK (NOT upper_inf(session_during)),
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    FOREIGN KEY (day_id, open_day) REFERENCES reference.trading_day (id, allows_sessions),
    EXCLUDE USING gist (day_id WITH =, session_code WITH =, session_during WITH &&)
);

CREATE TABLE reference.settlement_convention (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    code reference.code NOT NULL,
    revision integer NOT NULL CHECK (revision > 0),
    day_basis text NOT NULL CHECK (day_basis IN ('business', 'calendar')),
    lag_days smallint NOT NULL CHECK (lag_days >= 0),
    calendar_id uuid REFERENCES reference.trading_calendar,
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    CHECK ((day_basis = 'business') = (calendar_id IS NOT NULL)),
    UNIQUE (code, revision)
);

CREATE TABLE reference.classification_scheme (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    owner_id uuid NOT NULL REFERENCES source.provider,
    code reference.code NOT NULL,
    version reference.code NOT NULL,
    evidence_id uuid NOT NULL REFERENCES source.evidence,
    UNIQUE (owner_id, code, version)
);

CREATE TABLE reference.classification_node (
    scheme_id uuid NOT NULL REFERENCES reference.classification_scheme,
    code reference.code NOT NULL,
    label text NOT NULL CHECK (btrim(label) <> ''),
    parent_code reference.code,
    PRIMARY KEY (scheme_id, code),
    FOREIGN KEY (scheme_id, parent_code) REFERENCES reference.classification_node,
    CHECK (code <> parent_code)
);
