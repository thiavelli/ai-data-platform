# Feature Store (Feast)

Demonstrates the Data Engineer ↔ AI Engineer contract: DE produces clean,
point-in-time-correct features; AI Engineer consumes them via Feast for
training and serving.

## Flow

```
Gold chunks ──► build_features.py ──► doc_features.parquet (offline source)
                                            │
                                      feast apply (register)
                                            │
                                   materialize-incremental
                                            │
                              ┌─────────────┴─────────────┐
                         offline store                online store
                      (historical / training)       (sqlite / serving)
                              │                             │
                     get_historical_features      get_online_features
                     (point-in-time join)         (low-latency lookup)
```

## Run

```bash
cd feature_store
python build_features.py                                   # Gold -> feature parquet
feast apply                                                # register entity/view
feast materialize-incremental $(date -u +%Y-%m-%dT%H:%M:%S)  # offline -> online
python fetch_features.py                                   # fetch both ways
```

## Concepts shown (interview talking points)

- **Entity** — join key the features attach to (`document_id`).
- **Feature View** — named group of features + source + TTL.
- **Offline vs Online store** — same feature, two stores: history for training, low-latency for serving.
- **Point-in-time join** — `get_historical_features` returns values *as of* each event time → no data leakage.
- **Training-serving skew** — one definition feeds both paths → train and serve use identical feature logic.
- **TTL** — how long a feature stays valid in the online store.
- **Prod swap** — provider→gcp/aws, offline→BigQuery/Redshift, online→Redis/DynamoDB.
