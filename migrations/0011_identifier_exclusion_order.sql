-- Keep the same exclusion predicates while leading with the most selective lookup keys.
-- PostgreSQL rebuilds both indexes under the migration transaction's table lock.
ALTER TABLE instrument.identifier_assignment
    DROP CONSTRAINT identifier_assignment_scoped_value_excl,
    ADD CONSTRAINT identifier_assignment_scoped_value_excl
        EXCLUDE USING gist (value WITH =, namespace_id WITH =, scope_key WITH =,
            (coalesce(series_code::text, '') COLLATE "C") WITH =,
            effective_during WITH &&, recorded_during WITH &&);

DO $$
DECLARE
    constraint_name name;
BEGIN
    SELECT conname INTO STRICT constraint_name FROM pg_constraint
    WHERE conrelid = 'instrument.identifier_assignment'::regclass AND contype = 'x'
      AND pg_get_constraintdef(oid) LIKE 'EXCLUDE USING gist (namespace_id WITH =, listing_id WITH =,%';
    EXECUTE format(
        'ALTER TABLE instrument.identifier_assignment DROP CONSTRAINT %1$I,
         ADD CONSTRAINT %1$I EXCLUDE USING gist (listing_id WITH =, namespace_id WITH =,
             effective_during WITH &&, recorded_during WITH &&) WHERE (is_primary)',
        constraint_name
    );
END
$$;
