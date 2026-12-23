# Fadewatch

Detects when networks disappear from the internet, using public routing data.

**Status: early development.** The replay pipeline runs: it replays a past outage from the routing archive through Kafka and Spark into Delta Lake tables, and its results match a plain Python reference exactly. Outage detection is next; live monitoring, the web interface and the cloud deployment come later.

## The question

When a network goes offline, other networks stop knowing how to reach it. That change is visible in BGP, the system networks use to tell each other which addresses they can reach.

This project follows those messages and asks:

- Has a network lost some or all of its routes?
- When did it start, and which addresses were affected?
- How many independent observers saw it?
- How quickly could it have been detected?

## First result

The feasibility study replayed nine hours of routing data around Facebook's outage of 4 October 2021, from the public archive of RIPE NCC's Routing Information Service (RIS).

| Measure | Result |
|---|---|
| Route changes replayed | 63.6 million |
| Observers used | 58 |
| Facebook prefixes lost | 26 of 119 |
| Prefixes lost by Google, Cloudflare, Microsoft and Netflix | 0 of 2,156 |
| First visible loss of Facebook's DNS routes | 15:43 UTC |

These numbers come from a one-off prototype that is not published. The pipeline in this repository must reproduce every one of them before it reports anything new.

The prototype looked at IPv4 routes only, so all of these numbers are IPv4. The pipeline also measures IPv6, the newer address family, with its own observers ([ADR 3](docs/adr/0003-ipv6.md)); nothing independent checks those results yet.

This is one well-known outage, so it shows that the approach is workable, not that the detector is accurate. False alarms on normal days and further outages will be tested in phase 2, and all results will be published, including misses.

## Planned architecture

```mermaid
flowchart LR
    A["RIPE RIS<br/>live and archive"] --> B["Kafka"]
    B --> C["Spark<br/>route state"]
    C --> D["Delta Lake"]
    C --> E["Outage detector"]
    E --> F["PostgreSQL"]
    D --> F
    F --> G["API and web interface"]
```

Live data and historical replays use the same processing code, so past outages can test the system that will watch the present.

The main design decisions, and the alternatives that were rejected, are recorded in [docs/adr](docs/adr/).

## Progress

- [x] Phase 0: prove the idea
- [x] Phase 1: replay pipeline with Kafka, Spark and Delta Lake
- [ ] Phase 2: outage detection and published evaluation (**release 0.1**)
- [ ] Phase 3: live monitoring
- [ ] Phase 4: API, web interface, Airflow and dbt (**release 0.2**)
- [ ] Phase 5: Azure deployment with Terraform and Kubernetes
- [ ] Phase 6: documentation and demo (**release 1.0**)

## Limitations

- It cannot tell why an outage happened, or whether it was deliberate.
- It cannot see outages where routes stay up but the service is broken.
- A lost prefix is not always unreachable, because a larger block may still cover it.
- It uses one route collector, so it sees the internet from a limited set of viewpoints.
- It watches a fixed list of 54 networks ([evaluation/watchlist.yaml](evaluation/watchlist.yaml)), chosen before any detection rule was tuned, not the whole internet.

Established services such as [Cloudflare Radar](https://radar.cloudflare.com/) and [IODA](https://www.caida.org/projects/ioda/) already monitor internet outages. This project is not a replacement for them. It aims to be open, reproducible and honest about its results.

## Data credit

Routing data comes from the [RIPE NCC Routing Information Service (RIS)](https://ris.ripe.net/). This project is independent and is not affiliated with or endorsed by RIPE NCC. Raw routing data is not redistributed here; the code downloads it from the source.
