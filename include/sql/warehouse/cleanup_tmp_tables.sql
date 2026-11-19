-- TEARDOWN: drop any half-built "__new" tables left behind by a failed build.
-- Runs even when the build tasks fail (it is a teardown task).
DO $$
DECLARE r record;
BEGIN
    FOR r IN
        SELECT schemaname, tablename
        FROM pg_tables
        WHERE schemaname = '{{ params.target_schema }}' AND tablename LIKE '%\_\_new'
    LOOP
        EXECUTE format('DROP TABLE IF EXISTS %I.%I', r.schemaname, r.tablename);
        RAISE NOTICE 'dropped leftover %.%', r.schemaname, r.tablename;
    END LOOP;
END $$;
