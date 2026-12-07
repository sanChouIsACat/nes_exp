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
