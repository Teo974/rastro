# ADR 0001 — Integer centavos and microseconds, everywhere

**Status:** accepted

## Context

The same allocation must be computed by a Python engine (online), by Spark (batch and
streaming) and checked by SQL (quality gates). Pro-rata allocation divides money; floats would
make results depend on evaluation order and engine, and a parity test would be impossible.

## Decision

- Money is an integer number of **centavos** (`int` / `BIGINT`). Pix decimal strings are
  converted once, in silver, with a regex guard and a `decimal(15,2)` cast.
- Time is an integer number of **microseconds since the epoch, UTC** (`unix_micros`).
- Ledger order is the tuple `(ts_us, e2e_id)`.
- Pro-rata floors the tainted part of each outflow; the remainder stays at the sender.

## Consequences

- Conservation holds to the centavo with no final rounding pass.
- The Spark tracer and the online tracer can be compared with `==`.
- Display formatting (`R$ 1.234,56`, Brasília business dates) happens at the edges only.
