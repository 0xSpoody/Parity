ALTER TABLE history_slice.eod_research ADD COLUMN predecessor bigint;
ALTER TABLE history_slice.eod_research ADD CONSTRAINT eod_research_evidence_once
    UNIQUE (route_id,kind,trading_date,ordinal,evidence_id);
