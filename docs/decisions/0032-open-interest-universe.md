# 0032 Open-interest recording universe

Purpose: define the recorded instrument scope. Partially supersedes [0014](0014-daily-pack-storage.md) (all Binance USDT perpetual coins).

Date: 2026-12-05.

## Decision

Verified: record the Binance symbols listed in [venue-map.toml](../../config/venue-map.toml) and their usable mapped counterparts on the other six venues.

## Why

Inferred: the liquidation model should exclude the largest and thinnest markets. The owner selected Binance symbols with 30-day mean USD open interest between $3M and $60M on 2026-12-05.

## Consequences

Verified: `1000BONKUSDT` was included using the 2026-12-05 open-interest-times-mark-price snapshot because its history was not fetched. The existing channels and seven venues remain unchanged; DEXes and TradFi remain excluded.

Verified: the map is the single source for the allowlist and mapping decisions; regeneration must preserve its scope. Usable mappings need not exist on every venue.
