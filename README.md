# liqwatch

Research and recording repository; main direction is the [liquidation model](docs/liquidation-model.md), see also [roadmap](docs/roadmap.md).

## Document map

Read only what the task needs.

| File | Type | Contents | Read when |
|---|---|---|---|
| [AGENTS.md](AGENTS.md) | Rules | Rules for AI agents working in this repo | Always first |
| [docs/liquidation-model.md](docs/liquidation-model.md) | Design | Main model direction | Working on liquidation research |
| [docs/liquidation-results.md](docs/liquidation-results.md) | Results | Measured results of the liquidation map | Judging whether the map is usable |
| [docs/poller.md](docs/poller.md) | Design | REST poller design and status | Working on polling |
| [docs/venue-adapters.md](docs/venue-adapters.md) | Design | Collector adapter contract and venue implementations | Working on venue collection |
| [docs/venue-map.md](docs/venue-map.md) | Design | Symbol matching, review and map regeneration | Working on symbol selection |
| [docs/p0-rollout.md](docs/p0-rollout.md) | Operations | Recorder rollout and status | Checking recording operations |
| [docs/p1-data-pipeline.md](docs/p1-data-pipeline.md) | Design | Research data pipeline | Replaying or converting data |
| [docs/fill-simulator.md](docs/fill-simulator.md) | Design | Fill simulator design and results | Evaluating simulated fills |
| [docs/recording-results.md](docs/recording-results.md) | Results | Adapter profiling and production channel coverage | Sizing the recorder or reviewing missing inputs |
| [docs/trial-plan.md](docs/trial-plan.md) | Results | Historical recording trial and measurements | Reviewing trial evidence |
| [docs/overview.md](docs/overview.md) | Design | Goals, products, non-goals, success criteria | Need scope or intent |
| [docs/architecture.md](docs/architecture.md) | Design | Layers and data flow | Designing any component |
| [docs/components.md](docs/components.md) | Design | Component list per phase and design order | Deciding what to design or build |
| [docs/p0-core-design.md](docs/p0-core-design.md) | Design | Design of collector, snapshot scheduler, log writer, validator, replay | Building or reviewing P0 components |
| [docs/p0-support-design.md](docs/p0-support-design.md) | Design | Design of symbol manager, archiver, manifest, monitoring, quality report, deployment | Building or reviewing P0 support components |
| [docs/infrastructure.md](docs/infrastructure.md) | Operations | Hosts, storage, constraints | Deploying or sizing |
| [docs/storage-design.md](docs/storage-design.md) | Design | Multi-venue storage: layout, packing, upload, retention, disk size | Building or changing recording, archiving or storage |
| [docs/packing-results.md](docs/packing-results.md) | Results | Recorder baseline, page-cache and second-pass compression measurements | Reviewing packer memory or compression policy |
| [docs/data-recording.md](docs/data-recording.md) | Design | P0 recording design | Working on data capture or storage |
| [docs/universe.md](docs/universe.md) | Design | Instrument tiers and selection rules | Choosing symbols or tiers |
| [docs/decisions/0032-open-interest-universe.md](docs/decisions/0032-open-interest-universe.md) | Decisions | Recorded open-interest universe | Changing recording scope |
| [docs/labels-and-evaluation.md](docs/labels-and-evaluation.md) | Design | Labels, leakage rules, metrics, trading-cost evaluation | Building labels, backtests, or metrics |
| [docs/models.md](docs/models.md) | Design | Model tasks, baselines, feature layers, ablation rule | Working on modeling |
| [docs/trading-and-risk.md](docs/trading-and-risk.md) | Design | Fill simulation, execution, risk controls | Working on strategy or execution |
| [docs/roadmap.md](docs/roadmap.md) | Design | Phases P0–P5, gates, stop rules | Planning or checking progress |
| [docs/open-questions.md](docs/open-questions.md) | Facts | Unresolved inputs and unverified facts | Before relying on any external fact |
| [docs/venue-apis.md](docs/venue-apis.md) | Facts | Keyless public API facts for non-Binance venues and Binance index constituents, 2026-11-12 | Considering recording another venue |
| [docs/decisions/](docs/decisions/) | Decisions | One record per decision, 0001 to 0031 | Need the reason behind a choice or before changing direction or scope |
| [docs/decisions/0016-drop-unneeded-payload-fields.md](docs/decisions/0016-drop-unneeded-payload-fields.md) | Decision | Payload field filter and per-venue removals | Working on recorded payload fields |
| [docs/decisions/0017-poller-field-policies.md](docs/decisions/0017-poller-field-policies.md) | Decision | REST field policies and MEXC alignment | Working on polled payload fields |
| [docs/decisions/0018-path-based-raw-envelope.md](docs/decisions/0018-path-based-raw-envelope.md) | Decision | Path-based identity and compact raw envelopes | Changing raw writers or readers |
| [docs/decisions/0019-live-rest-recording-scope.md](docs/decisions/0019-live-rest-recording-scope.md) | Decision | Live REST recording boundary | Changing startup scope or history recovery |
| [docs/decisions/0020-smooth-rest-scheduling.md](docs/decisions/0020-smooth-rest-scheduling.md) | Decision | Phased REST eligibility and weighted request pacing | Changing polling order, pacing or capacity reporting |
| [docs/decisions/0021-gate-archiver-deletion.md](docs/decisions/0021-gate-archiver-deletion.md) | Decision | Archive enablement gate and venue-unit naming | Preparing recorder deployment or enabling deletion |
| [docs/decisions/0022-ws-gap-records.md](docs/decisions/0022-ws-gap-records.md) | Decision | Self-sufficient WebSocket gap boundaries | Diagnosing reconnect silence without scanning market files |
| [docs/decisions/0023-packer-streaming.md](docs/decisions/0023-packer-streaming.md) | Decision | Bounded packer memory and streaming members | Changing packer compression or memory use |
| [docs/decisions/0024-pack-output-dir.md](docs/decisions/0024-pack-output-dir.md) | Decision | Independent pack/manifest root; raw layout unchanged | Configuring output storage or checking filesystem capacity |
| [docs/decisions/0025-packer-drop-page-cache.md](docs/decisions/0025-packer-drop-page-cache.md) | Decision | Best-effort source and synced-output cache release | Changing packer cache lifetime |
| [docs/decisions/0026-live-zstd-recording.md](docs/decisions/0026-live-zstd-recording.md) | Decision | Root-disk live zstd, bounded encoder state and finished frames | Changing live compression or raw-file suffixes |
| [docs/decisions/0027-pack-of-compressed-members.md](docs/decisions/0027-pack-of-compressed-members.md) | Decision | Stored tar for live-compressed and mixed-day members | Changing pack container or stored-byte hashes |
| [docs/decisions/0028-record-flush-interval.md](docs/decisions/0028-record-flush-interval.md) | Decision | Shared configurable flush with compressed default | Changing recorder buffering or flush timing |
| [docs/decisions/0029-local-archive-no-webdav.md](docs/decisions/0029-local-archive-no-webdav.md) | Decision | Local HDD archive verification and raw cleanup; no upload | Changing local archive mode, retention or deletion safeguards |
| [docs/decisions/0030-archive-retention-and-delete-safety.md](docs/decisions/0030-archive-retention-and-delete-safety.md) | Decision | Recoverable rename/recheck deletion, capacity retention and mount guards | Changing local deletion, pruning or unit scheduling |
| [docs/decisions/0031-pre-package-capacity.md](docs/decisions/0031-pre-package-capacity.md) | Decision | Pre-package capacity admission and serialized local pack/archive | Changing local pack capacity checks or serialization |
| [docs/archive/v1-architecture-zh.md](docs/archive/v1-architecture-zh.md) | Archive | v1 design (Chinese), superseded | Historical reference only |
