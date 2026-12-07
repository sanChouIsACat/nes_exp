# Idle filling and oversampling

The prepared ACN snapshot is sparse. The processing stage runs after preparation and before
the environment:

1. **Fill idle time (default)** — for every charger, every gap between sessions (starting at the
   window start) is filled with synthetic sessions. A donor session is chosen at random from the
   charger's existing sessions, its curve is shifted to the gap, and the new session gets a fresh
   `synth_<charger>_<n>` id. If the donor extends past the gap, it is truncated at the gap end.
2. **Oversample (optional)** — with `--oversample-ms N`, each session's series is resampled every
   N ms using linear interpolation; `0` keeps the original cadence.

CLI:

```bash
python3 scripts/start.py ... --oversample-ms 1000
python3 scripts/start.py ... --skip-processing      # replay the raw prepared data
```

Processed data is cached as `<prepared>-fill[-osN]/` with a manifest, so repeated runs do not
reprocess it. A16 at 1000 ms produced 20,737,566 series rows.

The replay publisher now streams and merges per-file generators instead of loading all events,
because the 20M-row stream exhausted memory when materialized as one list.

## A16 result (count=8, acceleration=1000)

- chargers: 16, cars/station: 4, edge: 4, cloud: 5, sink: 1
- queries: all 13 templates x 8 = 104
- processing: fill idle + `--oversample-ms 1000`
- processed rows: **20,737,566**
- replayed with the binary series stream; 160k events were published in the first seconds
- steady CPU: **80.7% average / 95.8% peak**
- memory: **22.15 GiB average / 22.35 GiB peak**

This is close to the 16-core host baseline. The processed directory is 2.3 GiB after dropping
the CSV series and keeping only the binary streams; the earlier CSV+bin form was 4.3 GiB.
