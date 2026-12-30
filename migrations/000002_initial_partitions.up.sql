-- Dynamically create monthly partitions for the current month and the next 2 months.
-- Ongoing partition maintenance is automated by cmd/scheduler (Phase 4).
DO $$
DECLARE
    month_offset INT;
    start_ts     TIMESTAMPTZ;
    end_ts       TIMESTAMPTZ;
    part_name    TEXT;
BEGIN
    FOR month_offset IN 0..2 LOOP
        start_ts := date_trunc('month', NOW() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC'
                    + make_interval(months => month_offset);
        end_ts   := start_ts + INTERVAL '1 month';
        part_name := 'delivery_attempts_' || to_char(start_ts AT TIME ZONE 'UTC', 'YYYY_MM');

        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS %I PARTITION OF delivery_attempts FOR VALUES FROM (%L) TO (%L)',
            part_name,
            start_ts,
            end_ts
        );
    END LOOP;
END
$$;
