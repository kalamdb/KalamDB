# Shared table tier speed

Grows one shared table over PostgreSQL wire, flushes hot storage to Parquet,
and times insert, select, update, and delete against the rows just inserted.

`bench.speed` is `SHARED` with `FLUSH_POLICY = rows:N`. The loader writes the
next `N` rows into hot storage. The timed select, update, and delete statements
use `WHERE a = <key>` on the rows inserted in that checkpoint, so they read the
hot primary keys and do not scan the Parquet archive. `STORAGE FLUSH` then
moves the loaded batch to Parquet. The probe rows are deleted before that
flush, so the archive grows by the loaded batches.
The flush scheduler is off (`check_interval_seconds = 0`), so a flush lands
between checkpoints and stays out of the timed scripts.

Test 3 inserts into `bench.speed_idx`, a second shared table with an index on
`c`. Those rows are deleted in the same checkpoint. The scale load stays on
`bench.speed`.

`a` is the primary key. Selects, updates, and deletes use `WHERE a = <key>` on
the latest inserted keys. Updates run `SET b = b + 1`.

## Run

```sh
./run.sh
```

The default run is a smoke test: 3,000 loaded rows, flushed every 1,000, with
smaller probe counts. It checks the path before a long run.

```sh
TARGET_ROWS=50m ./run.sh
TARGET_ROWS=100m ./run.sh
TARGET_ROWS=200m ./run.sh
TARGET_ROWS=250m ./run.sh
TARGET_ROWS=1b ./run.sh
```

Those presets, including `10m`, flush every 100,000 rows. Each checkpoint
inserts 100 single rows and 100 rows in a transaction, selects and updates the
latest 100 primary keys, then deletes the rows inserted in that checkpoint.
Any other `TARGET_ROWS` value is a row count, and `FLUSH_ROWS` overrides the
flush size.

```sh
TARGET_ROWS=1000000 FLUSH_ROWS=100000 INSERTS=100 TXN_INSERTS=1000 \
  INDEXED_INSERTS=1000 SELECTS=20 UPDATES=100 ./run.sh
```

`TARGET_ROWS=100m` repeats that checkpoint once per 100,000-row flush.

Each invocation writes `results/runs/<stamp>/timings.json` and leaves older
runs in place. The server data directory starts empty. Ports: HTTP `2941`,
pgwire `25446`.

Seconds are client wall time for one simple query per script, on one connection.
`load_s` is the bulk insert of the hot batch. `flush_s` is the Parquet flush
after the scripts, including waiting until the new file is visible. `hot` is
how many `bench.speed` rows were still unflushed when the scripts started.
