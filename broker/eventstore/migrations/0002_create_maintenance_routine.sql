-- Runs as event_store_migrate, which owns the routine and the partitions it creates.
-- There is no DEFAULT partition because rows it accepts would block creation of
-- the corresponding daily partition.
-- Callers pass the retention window. The shortest window governs partition drops
-- across the database.

CREATE OR REPLACE FUNCTION event_store.broker_maintenance(p_retention_secs double precision)
RETURNS void
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = event_store, pg_temp
AS $$
DECLARE
    today_date date;
    d date;
    part text;
    cutoff timestamptz;
    part_row record;
    dropped boolean := false;
BEGIN
    PERFORM set_config('TimeZone', 'utc', true);
    today_date := (now() AT TIME ZONE 'utc')::date;
    cutoff := now() - make_interval(secs => p_retention_secs);

    -- Pre-create today's and tomorrow's UTC partitions.
    FOREACH d IN ARRAY ARRAY[today_date, today_date + 1] LOOP
        part := 'broker_events_' || to_char(d, 'YYYYMMDD');
        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS event_store.%I PARTITION OF event_store.broker_events FOR VALUES FROM (%L) TO (%L)',
            part, d, d + 1);
    END LOOP;

    -- Expired-partition drop: retention by rotation, no per-row deletes.
    FOR part_row IN
        SELECT c.relname
        FROM pg_class c
        JOIN pg_inherits i ON i.inhrelid = c.oid
        WHERE i.inhparent = 'event_store.broker_events'::regclass
    LOOP
        IF part_row.relname ~ '^broker_events_[0-9]{8}$' THEN
            d := to_date(substring(part_row.relname from '[0-9]{8}$'), 'YYYYMMDD');
            IF ((d + 1)::timestamp AT TIME ZONE 'utc') < cutoff THEN
                EXECUTE format('DROP TABLE IF EXISTS event_store.%I', part_row.relname);
                dropped := true;
            END IF;
        END IF;
    END LOOP;

    -- Delete done and pending ranges entirely below their topic's oldest
    -- retained sequence. If a topic has no retained events, every range qualifies.
    -- The oldest sequence moves only when a partition is dropped, so other passes skip this.
    IF dropped THEN
        DELETE FROM event_store.broker_ranges br
        USING (
            SELECT t.topic,
                   (SELECT e.seq FROM event_store.broker_events e
                    WHERE e.topic = t.topic ORDER BY e.seq LIMIT 1) AS oldest
            FROM (SELECT DISTINCT topic FROM event_store.broker_ranges) t
        ) b
        WHERE br.topic = b.topic
          AND (b.oldest IS NULL OR br.range_end < b.oldest);
    END IF;
END;
$$;

REVOKE EXECUTE ON FUNCTION event_store.broker_maintenance(double precision) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION event_store.broker_maintenance(double precision) TO event_store_app;
