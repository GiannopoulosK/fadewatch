# 1. Keep message order with sequence numbers and minute markers

- **Status:** accepted
- **Date:** 2026-12-23

## Context

Fadewatch watches whether parts of the internet stay reachable. Networks
announce the address blocks they can deliver traffic to, called *prefixes*,
using BGP, the routing protocol between networks. RIPE's Routing Information
Service (RIS) runs *collectors* that receive these announcements, and their
withdrawals, from many routers, called *peers*. For each watched prefix and
each minute, Fadewatch computes its *visibility*: the share of peers that
still have a route to it.

The answer depends on the order of the changes. If a peer withdraws a route
and then announces it again, the peer still has the route; in the opposite
order, it does not. Three things make that order easy to lose:

- **Timestamps are not enough.** In a replay of the October 2021 Facebook
  outage, 24 pairs of opposite changes for just two prefixes carried the same
  timestamp. Sorting by time alone would put some of them in the wrong order.
- **Kafka keeps order only within a partition.** A Kafka topic can be split
  into partitions so that several consumers read in parallel, but there is no
  order across partitions.
- **A minute must be complete before it is reported.** A consumer cannot tell
  from the changes alone whether more changes for the current minute are on
  their way.

## Decision

1. **Every message gets a sequence number.** The producer numbers messages
   0, 1, 2… in the order of the source files. Consumers order by this
   number, never by timestamp alone.
2. **Messages are keyed by run, collector and peer.** Kafka sends all
   messages with the same key to the same partition, so each peer's changes
   stay in order. Changes from different peers do not depend on each other's
   order, because each peer's route is tracked separately.
3. **Each minute ends with a marker.** After the last change of a minute,
   the producer sends a `MINUTE_END` message. The processing job reports a
   minute only after its marker has arrived.
4. **One partition.** The raw topic has one partition, which keeps every
   message in its original order.
5. **Several partitions work too.** With more than one, the producer sends
   each marker to every partition, all copies with the same sequence number.
   The job closes a minute only once every partition has delivered its copy,
   and holds back later changes from faster partitions until then. The
   producer records the partition count with the run's metadata, not in the
   messages: adding a field would change the message schema, and every
   message already stored would stop decoding.
6. **Out-of-order input stops the job.** Within a partition, a message with a
   smaller sequence number than one already read stops processing with an
   error, instead of being applied in the wrong place.

## Alternatives considered

- **Order by event time with a tolerance window.** This is the usual
  streaming approach, but equal timestamps leave the order of opposite
  changes undefined, which is exactly the case that matters.
- **Several partitions from the start.** Measured on a replay of the Facebook
  outage: one partition and six gave identical results and the same speed
  (a median of 9.6 and 9.7 seconds per batch of up to 1,000,000 messages).
  Six partitions also spread the traffic unevenly, because a few peers send
  far more than others: the busiest partition held 32% of the messages, the
  quietest 9%. On a single Kafka broker they add complexity without a gain.
- **Put the partition count in the marker.** Clearer for consumers, but it
  needs a new version of the message schema and a new topic.

## Consequences

- A replay gives exactly the result of the plain Python reference
  implementation: for both replays of the Facebook outage, the largest
  difference over 1,346,220 values (2,493 prefixes over 540 minutes) was 0.0.
- A minute is reported only when it is complete. With several partitions,
  the slowest partition decides when that is.
- With one partition, Kafka gives no read parallelism. Spark still reads the
  partition in several tasks by splitting its offset range, and the volume is
  small: the busiest five minutes of the Facebook outage averaged 5,320
  changes per second on the one collector used.
- Live data, which is not built yet, must send the same markers.
