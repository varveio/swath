-- The last key of the parts the stopped run left in RUN/data/ (a part is
-- published there only once the journal has recorded it), kept in
-- RUN-saved.parquet for witness.sql, and printed.
COPY (SELECT max(key) AS key FROM read_parquet(getvariable('run') || '/data/*.parquet'))
  TO (getvariable('run') || '-saved.parquet') (FORMAT parquet);
FROM read_parquet(getvariable('run') || '-saved.parquet');
