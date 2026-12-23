# 2. Keep route state in eight buckets of versioned JSON

- **Status:** accepted; point 4 replaced by [ADR 3](0003-ipv6.md)
- **Date:** 2026-12-23

## Context

To compute visibility (see [ADR 1](0001-message-ordering.md)), the
processing job must remember, between batches of messages, which peers
currently have a route to each watched prefix. This memory is the job's
*state*. Spark keeps it in a *checkpoint*: files that let a restarted job
continue exactly where it stopped.

Fadewatch does not watch every prefix on the internet. It watches the
prefixes that a few chosen networks (Facebook, Google, Cloudflare, Microsoft
and Netflix in the first incident) announce in the starting snapshot of the
routing table: 2,493 prefixes in the Facebook replay. Only peers with a
near-complete routing table (at least 75% of the largest) count as
*observers*, because a peer that never knew a route cannot lose it: 58 of 71
peers in that replay.

Three facts shaped the design:

- **Spark's per-key state is slow from Python.** Keeping one state entry per
  prefix and handling each in Python managed about 2,000 changes per second
  in an early test, against about 78,000 when prefixes were grouped into 8
  buckets with one state object each.
- **Saved state must survive code changes.** A checkpoint written by one
  version of the code is read by the next.
- **The rules must exist once.** A plain Python reference implementation
  checks the Spark results, so both must use the same routing rules.

## Decision

1. **Eight buckets.** Each prefix goes to bucket `CRC-32(prefix) mod 8`,
   with one state object per run, collector and bucket. CRC-32 gives the
   same bucket in every process; Python's built-in `hash()` does not.
2. **The state is the reference implementation's.** Each bucket holds, for
   each of its watched prefixes, the set of peers that have a route, and
   applies changes with the same functions the reference uses. The Spark
   job imports them; it does not reimplement them.
3. **Versioned JSON, never pickle.** Each bucket is saved as JSON with a
   version number and the bucket count. Saved state with another version or
   bucket count stops the job with an error, instead of being misread. Pickle
   would tie the checkpoint to Python class layouts and can run code when
   loaded.
4. **Only watched prefixes enter the state.** IPv6 changes are dropped before
   messages are spread over the buckets, since no watched prefix is IPv6.
   Changes to unwatched IPv4 prefixes are ignored inside the buckets.
5. **Observers and prefix owners come from the run's metadata.** Only the
   replay producer reads the whole snapshot, so it records the usable
   observers and the network that owns each watched prefix next to the run.
6. **Results are written with a MERGE.** Each minute's visibility is written
   to a Delta table with a MERGE on run, collector, prefix and minute, so a
   repeated batch, or a replay from a new checkpoint, replaces rows instead
   of adding copies.
7. **Every key includes the run.** A replay can never change the state or the
   results of another run, or of live data.

## Alternatives considered

- **One state entry per prefix.** The most direct design, and about 40 times
  slower in the test above.
- **Pickle or Spark's own row encoding for the state.** Less code, but a code
  change could make an existing checkpoint unreadable or silently wrong.
- **Observers in the messages.** Whether a peer is an observer depends on the
  size of its whole routing table, which only the snapshot reader knows, and
  repeating the list in every message would bloat the stream.
- **Appending results.** Cheaper than a MERGE, and used for the raw message
  table, where Delta's transaction options make a repeated batch add nothing.
  For results, a new checkpoint replays minutes that are already written, and
  only a MERGE keeps one row per minute then.

## Consequences

- The bucket count is fixed by the checkpoint. Changing it means a new
  checkpoint; the tables can stay.
- The state is small: for the Facebook replay, 137,063 routes in 2.3 MB of
  JSON per run. The cost is in the stream around it: processing both
  replays (51,158,334 messages) took 370 seconds and up to 8.3 GB of memory,
  against 171 seconds and 5.5 GB for storing the raw messages.
- Every IPv4 change still travels to a bucket before unwatched prefixes are
  ignored. Filtering on the watchlist earlier would cut that traffic.
- The MERGE costs time on every batch, and more as tables grow.
- Live data, which is not built yet, needs another source of observers and
  owners than a replay's metadata.
