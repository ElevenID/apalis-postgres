-- Upgrade existing installations without dropping shared extensions.
DO $$
BEGIN
    IF (SELECT atttypid FROM pg_attribute
        WHERE attrelid = 'apalis.jobs'::regclass AND attname = 'metadata') <> 'jsonb'::regtype THEN
        ALTER TABLE apalis.jobs ALTER COLUMN metadata TYPE jsonb USING to_jsonb(metadata);
    END IF;
END $$;
