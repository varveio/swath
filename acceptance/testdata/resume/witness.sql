-- The requests in RUN-resumed.log without a continuation token, whatever
-- their shape, must not start below the last key saved before the resume
-- (RUN-saved.parquet): the lowest key such a request can return is the
-- greater of its prefix and its start-after ("-": none). A request with a
-- token is left out: the log does not say where its token points. Prints the
-- saved key and how many requests were checked.
CREATE TEMP TABLE requests AS
  SELECT line, greatest(
      coalesce(nullif(regexp_extract(line, ' prefix=(\S*) ', 1), '-'), ''),
      coalesce(nullif(regexp_extract(line, ' start_after=(\S*) ', 1), '-'), '')) AS lowest
  FROM (SELECT unnest(string_split(content, chr(10))) AS line FROM read_text(getvariable('run') || '-resumed.log'))
  WHERE line LIKE 'replay slow request % continuation=none %';
CREATE TEMP TABLE saved AS FROM read_parquet(getvariable('run') || '-saved.parquet');
SELECT error(printf('the resume asked for keys from %s, below %s, the last key saved before it: %s', lowest, saved.key, line))
  FROM requests, saved WHERE lowest < saved.key;
SELECT saved.key, count(*) FROM requests, saved GROUP BY saved.key;
