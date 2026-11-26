CREATE FUNCTION reference.classification_cycle(
    release_id uuid, node_code reference.code, parent reference.code
)
RETURNS boolean LANGUAGE sql STABLE SET search_path = pg_catalog AS $$
    WITH RECURSIVE ancestors(code) AS (
        SELECT parent WHERE parent IS NOT NULL
        UNION
        SELECT n.parent_code FROM ancestors a
        JOIN reference.classification_node n ON n.scheme_id = release_id AND n.code = a.code
        WHERE n.parent_code IS NOT NULL AND a.code <> node_code
    )
    SELECT EXISTS (SELECT FROM ancestors WHERE code = node_code);
$$;

CREATE FUNCTION reference.guard_classification_node()
RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    IF TG_OP <> 'INSERT' THEN
        RAISE EXCEPTION 'classification nodes are immutable; publish a new release' USING ERRCODE = '23514';
    END IF;
    IF reference.classification_cycle(NEW.scheme_id, NEW.code, NEW.parent_code) THEN
        RAISE EXCEPTION 'classification hierarchy cycle' USING ERRCODE = '23514';
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER guard_classification_node AFTER INSERT OR UPDATE OR DELETE ON reference.classification_node
    FOR EACH ROW EXECUTE FUNCTION reference.guard_classification_node();

CREATE FUNCTION instrument.benchmark_cycle(
    parent uuid, member uuid, effective_span tstzrange, recorded_span tstzrange
)
RETURNS boolean LANGUAGE sql STABLE SET search_path = pg_catalog AS $$
    WITH RECURSIVE path(node, effective_overlap, recorded_overlap) AS (
        SELECT member, effective_span, recorded_span
        WHERE EXISTS (SELECT FROM instrument.benchmark WHERE instrument_id = member)
        UNION
        SELECT c.member_id, p.effective_overlap * c.effective_during, p.recorded_overlap * c.recorded_during
        FROM path p
        JOIN instrument.index_constituent c ON c.benchmark_id = p.node
        JOIN instrument.benchmark b ON b.instrument_id = c.member_id
        WHERE p.node <> parent AND p.effective_overlap && c.effective_during AND p.recorded_overlap && c.recorded_during
    )
    SELECT EXISTS (SELECT FROM path WHERE node = parent);
$$;

CREATE FUNCTION instrument.guard_benchmark_cycle()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF instrument.benchmark_cycle(NEW.benchmark_id, NEW.member_id, NEW.effective_during, NEW.recorded_during) THEN
        RAISE EXCEPTION 'benchmark composition contains overlapping cyclic membership' USING ERRCODE = '23514';
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER guard_benchmark_cycle AFTER INSERT ON instrument.index_constituent
    FOR EACH ROW EXECUTE FUNCTION instrument.guard_benchmark_cycle();

DO $$
BEGIN
    IF EXISTS (SELECT FROM reference.classification_node n
        WHERE reference.classification_cycle(n.scheme_id, n.code, n.parent_code)) THEN
        RAISE EXCEPTION 'legacy classification contains a cycle; reconcile before migration' USING ERRCODE = '23514';
    END IF;
    IF EXISTS (SELECT FROM instrument.index_constituent c
        WHERE instrument.benchmark_cycle(c.benchmark_id, c.member_id, c.effective_during, c.recorded_during)) THEN
        RAISE EXCEPTION 'legacy benchmark membership contains a cycle; reconcile before migration' USING ERRCODE = '23514';
    END IF;
END
$$;

REVOKE EXECUTE ON FUNCTION reference.classification_cycle(uuid, reference.code, reference.code),
    reference.guard_classification_node(), instrument.benchmark_cycle(uuid, uuid, tstzrange, tstzrange),
    instrument.guard_benchmark_cycle() FROM PUBLIC;
