# Architecture acceptance contract

Effective 2026-12-04; incremental acceptance of the existing port, not a rewrite.
See [initial review](../reviews/2026-12-04-architecture-initial-deepseek.md),
[rollout](../superpowers/plans/2026-12-04-architecture-assurance.md) and
[tool evaluation](tool-evaluation.md). Rules cover named boundaries only.

## Control plane source layout

See [the common inventory and dependency matrix](component-model.md) and [selected module packages](selected-modules.md) for the current layout and
[the ownership map](source-rules.md#source-ownership) for the source checks.
Each selectable module has one Cargo package under `platform/modules`. Shared
contracts and services live in `platform/control-plane/core`. The control plane and CLI are
composition hosts. Host-specific adapters use Rust path attributes to retain
their access to private host types while living with the module that owns them.

## Responsibilities and dependency direction

| Component | Responsibility / allowed direction | State owner and extension point |
|---|---|---|
| `protocol` | Wire DTOs and shared validation; no server, CLI or provider dependency | Value objects; extend the existing contract without changing SDKs |
| `cli` | Client commands → protocol | Client configuration; no dependency on server implementation |
| `xtask` | Build composition and artifact validation | The build target lock protects artifacts for a checkout and module set. Publication reserves its destination independently. The server has no runtime dependency on the builder |
| `api`, `state` | HTTP mapping and application composition → orchestration | `AppState` wires shared handles; it must not become a second authority |
| `server` | Own HTTP listeners and connection tasks → application and module lifecycles | One shutdown sequence closes admission, drains listeners, then joins the module and application owners. The signal deadline applies to listener drain. Offload can defer catalog closure until invocation ownership is drained and the epoch has been released |
| `catalog_coordinator` | Serialize durable lifecycle mutations → catalog, registry and derived effects | One mutation serialization boundary. A registration owns its name and downloads its image before it crosses the boundary. A managed one also takes its place in the catalog limits first, and a managed removal keeps its own until it ends: what cannot be cleaned up always fits. After a commit of unknown outcome nothing writes the catalog again. Docker and Kubernetes containers start before it too, containerd ones after it because they are journaled. Up to 32 mutations are accepted, then callers get 503 with `Retry-After`. Eight managed registrations download and start together, the other accepted ones wait for their turn and give up at shutdown. Cancellation of a caller does not cancel an accepted mutation. Expired published one-shot ownership stays fenced during recovery. The successor drains to zero and publishes before dispatch reopens |
| `catalog` | Bounded durable storage and recovery → catalog codec and atomic file | Owns snapshot I/O and atomic replacement. The coordinator owns provider and registry orchestration |
| `catalog_codec` | Encode and decode catalog snapshots → catalog data types and bounded JSON | Owns schema, validation, defaults and ordering. The caller owns persistence and lifecycle |
| `invocation_input` | Bind ingress input and validate JSON shape → configured limits | Owns parsing of one input. The API owns admission order and execution owns payload and permits |
| `delivery_body_cache` | Reuse encoded response bodies across concurrent deliveries | `AppState` owns one cache and the API chooses the view. A single lock serializes lookup and encoding for a key. The cache holds weak references and the response bytes retain the allocation through delivery |
| `registry`, `capacity`, `generation` | Function lifecycle, physical admission and generation identity | Registry owns specs. Catalog candidates share immutable records and allocate a replacement only for a changed record. The coordinator publishes the candidate after its durable save. Capacity owns the admission kind, generation counters and leases. The generation allocator owns identity |
| `invocation`, `queue`, scheduler | Attempt execution, logical completion, waiting and selection → admission, transport and policy | Logical result and physical attempt are distinct lifetimes; queued work retains its generation contract |
| `runtime_config` | Administrative transactions → invocation and scheduler owners | Owns revision, admin metrics and the bounded PATCH worker. Each target owner publishes only its own live settings |
| `http_pool` | HTTP/TLS connection ownership and dispatch | Pool owns connection lifetime; no application or provider knowledge |
| `concurrency_control` | Controller calculations and value types | Capacity owns the live controller state for each function generation |
| `concurrency_governor` | Schedule observations and apply controller decisions → registry, queue, capacity and policy | One cancellable task reads the registry snapshot, then uses the existing provider replica observations supplied by the composition root. Each cycle owns up to eight parallel reads with a one-second deadline per read. An unavailable observation leaves that function's controller decision untouched. The capacity owner fences writes by generation. No registry lock is held during provider I/O. |
| `forecasting::holt`, `forecast_model` | Shared Holt update and native trend forecasts over complete windows | Value calculations without clocks, locks or generation ownership. SOJOURN uses the same Holt update with its own state and weights |
| `forecast_oracle` | Validate and query versioned Oracle traces | Owns one immutable trace. Clone the snapshot under the read lock, validate outside the write lock and fence publication by revision |
| `flow_units` | Convert a forecast and demand to the one-shot solver grid. Oracle conversion accumulates exact weighted segments | The converter holds an immutable quantum. A bounded accumulator is local to one query. The epoch builder owns the forecast, profile and Oracle provenance |
| `service_profiles` | Validate and publish immutable calibration evidence | Store owns the current revisions and enforces retention under one lock. Decoding and hashing precede publication. A caller keeps the acquired snapshot through an epoch |
| `offload_solver` | Solve the bounded LSP and restricted LSP over discrete demand and integer MiB | One solve owns its curves, work counter and dynamic programming tables. The caller supplies immutable inputs, limits and a monotonic clock |
| `offload_bids`, `offload_auction_memory` | Rank buyer offers and distribute a seller’s spare memory for a memory-only round | Pure calculations over immutable inputs. The eventual auction owner retains messages, grants, desired replicas and round state |
| `offload_auction_state` | Own one node’s auction with seller and buyer commitments | One mutable owner per node and epoch. The restricted solver runs on staged values before grants are published. A received grant becomes routable only after matching readiness. The caller supplies transport, clock and budgets |
| `offload_auction_codec` | Validate and encode V1 and logical V2 wire batches, then map messages to the auction state | Decoding owns only the current bounded batch. The caller owns peer authentication, original wire bytes, receipts, phase progression and deadlines. The auction state has no codec dependency |
| `offload_round_inbox` | Verify decoded V1 and V2 round traffic against the frozen epoch and accept or replay a byte-level receipt | One epoch owner serializes admission, consumption and closure. The inbox retains pending batches and fingerprints, shares only the immutable peer snapshot with auction state, and depends on the codec. The caller owns transport, live peer and clock evidence, the phase barrier and delivery to the auction state |
| `offload_coordinator` | Advance one epoch through HELLO and the offer, bid, grant and check barriers | One driver owns the inbox, auction state, current outbound payload and receipts. Both the peer's batch and acknowledgement are required for each round phase. The driver derives V2 deadlines from the monotonic origin and acceptance instant provided by the caller. The caller owns peer eligibility, active/closed epoch selection and request retries |
| `offload_readiness` | Track provisional grants through READY and READY_ACK | The finalized auction transfers its assignments once and keeps its closed-round receipts. One readiness owner validates each batch before publication. The caller observes physically installed capacity, fences the live generation/window and correlates the exact request with its reply |
| `offload_routing_plan` | Derive the epoch routing plan from ready replica observations and committed outbound grants | The plan owns immutable rates and generation identity. The caller installs seller admission before advertising readiness and verifies live generations before publication. Provider and invocation state stay outside the plan |
| `offload_router` | Choose local, peer or cloud for an installed one-shot plan and check single-hop routing eligibility | One immutable picker per function over the installed plan. V1 checks the UTC window. V2 checks the monotonic expiry supplied at installation. The caller validates workload calibration and ingress metadata, supplies the current peer view and executes the selected route. The router owns no connections, counters or provider state |
| `offload_actuation` | Apply and retire a finalized auction → application catalog mutations, routing plan and readiness | One epoch owner receives the finalized grants and V2 deadline and tracks submitted resizes. It exposes READY after admissions publish. The provider and capacity owner check the preparation deadline under their respective locks before opening admission. They store the later routing deadline for admission already opened. The catalog pauses provider admission again if capacity publication fails. The successor withdraws old routing before changing allocation. The catalog owns replica lifecycle and fences delayed prepares and releases |
| `offload_epoch_lifecycle` | Accept negotiated V1 and V2 epochs, publish the active router and sequence retirement → coordinator and actuation | One session owns at most one candidate, one active epoch and one previous epoch awaiting cleanup. An activation keeps its candidate in place across awaits. Staging a successor awaits successful catalog retirement of an expired partial activation and its withdrawn predecessor, then checks the successor deadline again. V1 exchanges readiness while pending and publishes only in its healthy UTC window. V2 exchanges readiness from the active epoch. The session holds one closed auction's byte fingerprints until replacement and answers retries only while its activation window and peer view remain current. Replica generation and publication capabilities remain owned by catalog mutations |
| `offload_readiness_exchange` | Drive READY and READY_ACK within the shared preparation deadline → epoch lifecycle, readiness, round receipt and catalog generation lookup | The session lends its active readiness state to one driver while confirmation runs. The adapter owns the bounded ingress channel, peer identity and transport. One outbound packet can be in flight. Its retries reuse the same bytes. Only the exact acknowledged request can open a buyer route. Finalization closes buyer updates and keeps matching ingress receipts until epoch expiry. Completed activation reports reuse the router’s immutable plan and derive counts from the existing allocation and observations. Failed ACK diagnostics mark only assignments carried by the attempted batch. Actuation freezes the report once at finalization so later receipts cannot change a replay |
| `offload_epoch_service` | Own one V1 epoch sequence or one V2 logical session across application requests → epoch lifecycle and inbound readiness adapter | One task serializes configuration, staging, activation and drain. The lifecycle owns the claimed session and grid. The configuration store can publish a candidate session until the first valid prepare or successful scheduled arm claims it. Activation tickets carry that identity and epoch in the same immutable publication. The configuration command checks the claim, grid and possibly owned replica scope before publishing. A bounded mailbox holds lifecycle commands and a single current epoch signal coalesces activation waiters. The owner records one completed phase before replying or publishing its shared outcome, independently of waiter lifetime. Administrative release holds the preparation permit through routing withdrawal and catalog retirement. It invalidates replay state while retaining the epoch fence and restores idle routing only after retirement succeeds. Shutdown keeps the task join handle across failed drains and cancellation. The transport supplies authenticated packets and a current peer check |
| `offload_runtime` | Compose public one-shot offload with the server, Docker and P2P application transport | Membership owns the listener, bounded requests, selected peers and advertised incarnation. Status reads the active application endpoint from the membership owner. Manual preparation captures that endpoint at admission. The one-shot owner receives the detached roster and the borrowed transport client. The server stops invocation admission and joins physical attempts before releasing the epoch while catalog mutations remain open. It then seals the catalog and joins the membership owner |
| `offload_route_view` | Select a route from the owner’s current immutable publication → picker and validated ingress context | The lifecycle publishes the transition before catalog mutations, the local plan after admissions reopen, and the final plan after confirmation. A short read guard protects selection with a detached peer view. For an inbound hop the view distinguishes an absent ready plan from a closed owner, drain or revision change. Ingress maps grant denials to HTTP 429 and lifecycle unavailability to 503. Successful callers fence dispatch against generation, membership and epoch. An idle or expired plan permits cloud with a local identity, subject to a second publication check at dispatch. The reader owns no replica or lifecycle state |
| `offload_workload_hash` | Compare an invocation payload against its pinned recipe workload digest → serde JSON and SHA-256 | Ingress owns the untouched payload and validates its size before hashing. The hash uses sorted keys and rejects numeric overflow. The Java comparison covers the six recipe inputs |
| `core-api::forwarding::InboundHop` | Validate inbound offload headers for every synchronous invocation | Borrows normalized header names and raw values. Incomplete one-shot metadata fails before dispatch, including on core-only servers. Routing remains with the selected offload module. |
| `offload_http` | Build ordinary HTTP forwards and decode remote envelopes for both offload paths | Owns only the wire values of one attempt. The one-shot ingress uses validated headers to select and fence a route. Without an attached planner, sync ingress admits a valid cloud assignment locally and rejects other native grants. Invocation owns admission, execution and terminal metadata. It retains the native 429 reason in the same terminal answer used for both live and archived views. The API exposes the route target in the live gateway refusal and uses a separate delivery-cache key for that body. Immutable startup configuration supplies ordinary defaults and the generation's dispatch snapshot supplies the function override. Both forwarding paths use the existing pool and its normal response byte limit. An ordinary pressure candidate is resolved before queue ownership transfers to the coordinator |
| `offload_invocation` | Attach a calibrated local or terminal remote route to a fresh synchronous execution → route view, invocation admission, Docker dispatcher and HTTP pool | Configured negotiation pins one immutable configuration and transfers it to the lifecycle. The route publication carries it through transition and active routing. The application store owns the current configuration. Idle dispatch fences that revision together with the route publication, taking the route read guard before the store and generation checks. The request keeps one generation and a revision fence. Docker marks a replica dispatched under a short synchronous check of the route publication, before the HTTP request is sent. The transport fixture uses the existing loopback address rewrite. A terminal remote attempt retains logical execution and input ownership, bypasses local slots and disables retries. The peer target uses a roster endpoint and the selected assignment. The selected endpoint is checked again before sending. A local-first decision can become cloud only after a pre-admission pressure refusal. A rejected queue ticket has returned ownership before its existing record switches to cloud, and the original key is published before starting the remote attempt. The HTTP pool reads the public remote envelope. A request carrying peer assignment metadata can select only local execution. Ingress matches the origin against the selected roster and the assignment against the current routing plan. Admission rechecks the origin alongside the local session. Cluster network access controls establish the trust boundary for peer HTTP |
| `offload_prepare_service` | Accept manual or scheduled V1/V2 preparation and drive the configured auction → session owner, application input snapshot and transport membership | One request permit stays with the command through negotiation. The owner pins the revision, time origin and membership; the worker copies catalog facts under the existing lock and solves after releasing it. A successful auction stages the same revision and retains the membership fence for activation |
| `offload_clock_health` | Validate the externally measured UTC offset and report freshness | One monitor owns the latest sample. Ordering and replacement share a short lock. Reads evaluate one coherent sample against UTC and explicit bounds. V1 readiness and publication use this monitor. Transport RTT and V2 monotonic scheduling have separate clocks |
| `offload_configuration_http` | Bind one-shot configuration, prepare, activation, clock-health, status, events and release routes → logical session commands, activation receiver and event snapshots | HTTP acquires no replica state. Activation responses borrow the installed plan and frozen assignment diagnostics from the shared outcome. Completion records keep the timestamp and outcome together so replay does not refresh it. Status reads the live route publication before reading the current configuration; a newer configuration can coexist with an older installed plan. Transport contacts carry the observed URI alongside the incarnation, and the session retains no parallel address map. Event serialization and hashing run after release of the history lock |
| `offload_legacy_schedule` | Select V1 windows on the configured UTC grid and check timing qualification → epoch owner, settings and intervals | The epoch owner owns the timer, last automatic claim and up to 128 complete samples. Each qualification compares the frozen profile hash, inputs and peer incarnations. Manual and automatic preparation share the same auction and lifecycle. The timer is absent unless V1 scheduling is configured. The scheduler cannot publish routes or change replica ownership |
| `offload_initiation_codec` | Decode bounded scheduled V2 PROPOSE and STATUS records → shared Java wire decoders | The codec validates shape and local bounds. The caller owns peer authentication and the session's time grid |
| `offload_initiation` | Compute scheduled V2 work and correlate a missed-epoch STATUS reply → initiation codec and immutable settings | One initiation state machine owns the arm, local monotonic timer and at most one cancellable STATUS future. The caller owns peer membership, forwarding, preparation, activation and replica drain. Clear the status slot before replacing an attempt or disarming. A dropped poll leaves the future in its slot, and dropping the slot cancels the future |
| `offload_scheduled_service` | Bind scheduled V2 work to the session owner → initiation, peer membership and common preparation | The owner persists one attempt and one catch-up probe. A distinct bounded inbox carries initiation packets. While awaiting auction or catalog I/O the same task answers STATUS and duplicate proposals without admitting new work. One bounded forwarding task holds the detached peer snapshot and is cancelled on replacement or disarm |
| `offload_epoch_events` | Retain and page completed one-shot phases across all epochs → ordered bounded FIFO | The session owner alone appends. A single short lock covers cursor allocation, eviction and cloning immutable entry handles for a page. Readers own their snapshots and do no serialization under the lock |
| `offload_profile_http` | Parse calibration upload headers, bound the HTTP body and serialize the stored record → service profiles | The application owns the profile store. The HTTP handler lends it the exact bytes on a blocking worker, and the store owns validation, revision and retention |
| `p2p_frame`, `p2p_application_envelope` | Bound the ScalaCube TCP frame and write NanoFaaS application messages | The socket owner supplies deadlines and drops a connection after incomplete framing. The writer owns only its output buffer and uses the framing limit. Peer identity, message routing and membership stay with the caller |
| `p2p_java_wire`, `p2p_membership_sync`, `p2p_metadata_wire`, `p2p_membership_gossip` | Encode and decode the observed ScalaCube membership, metadata and membership gossip envelopes → bounded wire primitives and frame limit | A codec owns its buffer and typed Java handles for one frame. Response metadata is opaque. The service owns pending joins, correlation, peer admission and gossip dissemination. The current modules are compiled for the test composition |
| `p2p_transport` | Accept TCP connections and deliver bounded frames → Tokio sockets and `p2p_frame` | One listener owns its connection tasks and a bounded inbox. The receive deadline begins with the first byte of a frame. Explicit close joins the listener and drains its tasks by cancellation. Isolation cancels existing connection readers before the transport drains their inbox. The listener remains bound and drops connections while isolated. The caller owns outbound sends, addressing and protocol state. The P2P transport source rule permits only the frame codec among flat control-plane imports |
| `p2p_failure_detector_wire` | Read and write the observed ScalaCube ping, pingReq and pingAck messages → fixed descriptors, typed member references and frame limits | The codec owns only the handles and buffer for one frame. The membership service selects the acknowledgement and owns probe scheduling and peer state |
| `p2p_failure_probe` | Schedule direct and indirect detector attempts → immutable membership records and typed detector messages | One active round owns its membership generation, correlation, deadline and selected relays. The service owns the timer wakeups, transport sends and record changes |
| `p2p_failure_relay` | Forward an indirect failure detector request and correlate the transit acknowledgement → typed detector messages | One bounded slot owns the issuer, target and deadline. It is consumed by a matching acknowledgement or reclaimed after expiry. The membership service owns event ordering and outbound sends |
| `p2p_application_requests` | Admit outbound application work and correlate requests → application envelope and member snapshot | The membership task owns the pending map and chooses confirmed recipients on dequeue. The runtime supplies operational selection. Control-plane probes use confirmed membership directly. Four shared permits bound queued commands, pending replies and physical sends. One-way sends use the same send scheduler without creating pending reply entries. A broadcast encodes one frame for its selected recipients. A reply must match the request correlation and the current confirmed member. Caller cancellation, timeout and shutdown release owned work |
| `p2p_messaging` | Expose application messaging and scoped subscriptions → existing membership client and Java topic validation | The membership runtime owns the registry. AppState exposes a client with a weak registry reference under the public discovery feature. The registry admits at most 16 dynamic topics and protects the built-in routes. A token removes its own registration. The membership owner admits confirmed senders, then the registry rechecks operational selection and registration before calling the receiver. The registry lock is released before callbacks and network I/O |
| `p2p_membership_service` | Run membership and apply failure detector outcomes → TCP transport, bootstrap and bounded send tasks | One task owns confirmed records, the listener and outbound work. The watch channel publishes immutable peer projections and excludes departing identities immediately. The owner applies gossip updates to the same membership records and uses one deadline per suspected or departing peer. It relays accepted status changes through the existing bounded outbox. The gossip scheduler owns the local sequence and a capacity-bounded window of pending events. The membership task owns their admission, destinations, and dispatch through the existing outbox. It expires them independently of send capacity. A metadata-confirmed replacement clears the old deadline. The owner uses one periodic sync deadline and the existing correlation capacity. A saturated round leaves no queued work. Sync and metadata deadlines wake the owner when no frame arrives. Explicit shutdown cancels ordinary sends and sends one shared departure frame to confirmed destinations and attempted seeds within the same connection budget and deadline. The private preview starts the task from the control-plane server lifecycle and awaits the same owner through listener closure. It resolves a request against confirmed membership. At most four admitted application replies share the existing send tasks. Each reply holds its permit through serialization and network completion. An internal participation command is serialized by the same owner. Isolation cancels physical sends and outstanding application requests and publishes an empty active membership. Reentry renews the incarnation and admits members again from the configured seeds. The same owner publishes an optional immutable application endpoint after a successful join and clears it on isolation, leaving and shutdown. Announcements and status read that snapshot without holding a lock across encoding or I/O. An isolated shutdown stays silent. The same owner drives a bounded join before moving from isolation to LEFT. LEFT waits for departure sends and listener closure, and rebind errors leave the transport closed |
| `p2p_membership_bootstrap` | Build and correlate membership snapshots and drive metadata exchange → record codecs and admission | The component owns bounded sync correlations and deferred acknowledgements. Concurrent syncs reuse each peer's pending metadata request. The caller owns sockets, deadlines for polling ready acknowledgements, current records and publication to the existing peer table |
| `p2p_membership_admission` | Correlate an admitted record with a bounded metadata exchange → record ordering, metadata codec and existing UUID generation | One pending entry per peer owns the expected record, correlation ID and monotonic deadline. A newer incarnation supersedes its pending predecessor. The caller owns current records and serialized publication to the existing peer table. Metadata bytes remain opaque |
| `p2p_neighbors` | Own confirmed membership, peer modes and neighbor selection | The caller serializes events and supplies the membership budget. Pings carry a membership identity; active addresses carry a separate activation identity. Transport, persistence and local Vivaldi coordinates stay with the caller |
| `p2p_settings` | Layer operator policy and runtime overrides → neighbor selection settings | Validate typed overrides on a copy before replacement. The caller owns serialization of updates, applies the effective policy to the table and handles durable writes. The live admin task owns the validated settings when administration is enabled. Both the API view and the durable projection use the same typed overrides |
| `p2p_admin_settings` | Handle ordered config and participation requests → typed settings, membership owner, neighbor owner and local cache | An admin-only task serializes GET, PATCH and DELETE through a one-place mailbox. It validates a candidate, sends the effective limits and durable settings projection in one roster command, then commits settings and updates the local cache before replying. The membership owner holds participation state. The settings task refreshes the local cache and waits for the neighbor projection before acknowledging a transition. The runtime stops and joins this task before stopping the neighbor task and joining the writer. Router clones hold request senders and cannot keep the worker alive |
| `p2p_node_collector` | Project shared node observations → catalog, workload snapshots, existing Kubernetes inventory and codec | The collector borrows the current state and owns no second catalog or provider. Disabled categories skip their source. Catalog fields are projected under the registry lock. Provider and memory reads happen after the registry lock is released. The composition is exercised by local tests. |
| `p2p_membership_runtime` | Compose the binary preview → membership task, bootstrap policy and state file | The runtime owns the service handle, the optional live admin task and one persistence worker. Membership publishes the latest visible peers by watch. The writer merges that projection with expiring boot hints and consumes the latest settings and peer modes into the same file snapshot. File writes run off the event loop. Shutdown joins the writer after the publishers close. |
| `p2p_state_file`, `p2p_file_format` | Load bounded YAML and preserve operator config when publishing the node's state → atomic file replacement | The caller serializes saves and owns startup fallback and in-memory policy. Corrupt bytes are synced into a separate backup before replacement. Reads open only the configured file. The writer owns only the temporary path it creates |
| `p2p_latency` | Encode and validate the fixed-size coordinate payload for a ping | The codec is stateless. The P2P service owns peer identity, elapsed time and the decision to apply a sample |
| `p2p_vivaldi` | Update the node's coordinate and error together from an accepted measurement | The P2P service owns this value and supplies a direction only when coordinates coincide. The algorithm owns no task, lock or transport |
| `p2p_node` | Apply a completed ping → payload codec, membership table and Vivaldi coordinate | One state owner collects a reply against its original membership ticket. The table must accept the measurement before the local coordinate changes. Timeouts update the RTT window alone. The caller schedules I/O and serializes state access |
| `p2p_remote_information` | Poll selected peers and publish their latest bounded observations → confirmed membership, neighbor policy, application client and NodeInformation codec | One task applies membership events to the existing selector and owns the receive timestamps. At most four requests run in a round. A result must match both the member and activation observed at dispatch. Readers recheck confirmed membership before serialization. During isolation, the existing observations supply the known peer roster and remote information reports those peers as inactive. The same selection gates inbound NodeInformation replies. Known peers can exchange latency probes independently of selection. The measurement loop updates the same selector and publishes only a fixed-size encoded local coordinate for inbound ping replies. Polling and probes share four request slots. The administrative roster and peer mode operations use the same one-place mailbox. A reset applies limits and clears API modes in one recompute before publishing selection. The same mailbox orders settings and peer mutations and emits coalesced durable projections for both fields. The writer consumes a single snapshot from an ordered mailbox request or the final publication at shutdown. Shutdown cancels and joins both rounds |
| `p2p_endpoint` | Encode and validate invocation announcements → URL representation | Peer selection and activation remain in the polling task. A roster entry needs a current member, the same activation and a fresh announcement. Endpoint, RTT and NodeInformation rounds share the four request slots and take turns when queued. Invocation receives a validated HTTP URL |
| `p2p_node_cache` | Serve local NodeInformation from observations → collector and wire values | The preview owns and joins one refresh task with separate category futures. Each slot retains its latest bounded result. The cache owns one participation projection and advances sample epochs on a transition so an in-flight result cannot outlive its active period. Readers copy immutable handles before ageing and serialization. Catalog and provider remain the owners of the original observations |
| `p2p_bootstrap_policy` | Resolve node identity, effective settings and ordered seeds → typed file and settings models | Startup supplies the application defaults and ID generator. The resolver returns the only settings value, plus separate diagnostics for rejected file limits and saved overrides. Peer confirmation and logging remain with the service |
| `atomic_file` | Sync and atomically replace a local file | The caller supplies already encoded bytes. The writer distinguishes pre-rename errors from failures after rename so the caller can decide how to reconcile in-memory state |
| `offload_settings` | Validate settings and publish one immutable revision | Client publishes with compare-and-set. The caller supplies capability facts. The epoch builder borrows the decoded snapshot. `java_json` supplies strict record and decimal decoding |
| One-shot forecast fallback | Preserve a bounded local allocation while completing peer phase barriers → frozen forecast inputs, auction ledger and memory allocator | The ledger owns replica counts and discards incoming trading records after inbox validation. Receipt validation and phase advancement stay shared. Actuation receives the local-first routing flag and keeps catalog ownership unchanged |
| `offload_epoch_input` | Match calibration and detached catalog facts, then build a local solver problem | The application copies the selected registration data under the registry lock and resolves Docker capabilities after releasing it. Configuration validation and input freezing share the same calibration checks. Forecasting captures immutable model selection. An epoch carries profile and generation identity, and rejects mixed Oracle revisions |
| `offload_configured_epoch` | Initialize the V1 or V2 auction from frozen inputs → coordinator, solver and settings | V2 checks canonical labels. V1 projects its explicit UTC window and both check the peer bounds. It uses one monotonic origin for the auction deadline, the per-solve budget and incoming receipts. It transfers the finalized auction and frozen forecast rates to actuation |
| `offload_p2p_ingress` | Admit V1 and V2 auction and readiness frames on distinct topics from selected members → the published epoch inbox | The owner publishes the inbox for each bound topic. Admission reserves a queue slot before copying and rechecks the publication before enqueueing. The coordinator owns the receipt after enqueueing. The membership task bounds and joins the wait and its network reply. This route is assembled in integration tests |
| `offload_auction_exchange` | Drive the configured auction's incoming channel and outgoing requests | One task advances phases, with a bounded channel and at most the configured number of in-flight requests. It keeps bytes only for in-flight peers and reuses them for the retry. The adapter supplies the transport, authenticated sender and the live peer check |
| `managed_replica_pool` | Ordinary admission and drain accounting for Kubernetes, Docker and containerd | One mutex owns membership, readiness, drain and lease counts. The ordered list drives selection. A slot retains an absent identity only while it has a lease. An update publishes order and slot readiness together. Drain waiters receive the final release timestamp from under the same lock |
| `scaling_decision` | Pure autoscaler metric ratio and replica bounds. Reuses `spring_number` for Java Double parsing | Caller owns observations and replica snapshots. The calculation owns no state or task |
| `scaling_observation` | Convert one capacity snapshot and one queue count to scaler inputs | The scaler retains one dispatch sample per observed function. Capacity and queue keep ownership of counters |
| `state::autoscaler` | Read managed replica status through `AppState`, apply the scaling calculation and submit a guarded catalog mutation | The background worker owns sample and rollout history. It issues up to eight concurrent reads. Catalog still owns durable desired state. The pool shutdown cancels outstanding reads, while accepted writes remain owned by the catalog |
| `forecast_observations` | Finalize aligned arrival windows and preserve generation identity | One mutable series per observed generation with detached inputs for the model. The caller supplies clock and lifecycle snapshots |
| `forecasting`, `forecast_selection` | Select a forecast source and query detached samples | Forecasting owns live model settings. Runtime config serializes publication. Queries copy the selection before taking observations and compute without either lock |
| `forecasting_wasm` | Run the bundled Holt guest | One bounded Wasmi store. Its lock covers memory transfer and execution, separate from observations and provider selection |
| `kubernetes_*` | Provider resources, client/bootstrap, discovery and replica pool | Provider owns watcher/pool; client owns transport/auth generations; bootstrap owns source interpretation |
| `docker_lifecycle` | Docker provider facade for managed lifecycle, admission and observations | One shared runtime and per-function provider handles. Host publication resolves the address at startup and shares one bounded port allocator across functions. The catalog owns durable desired state. One-shot observations do I/O outside locks and fence the provider, slots and registration generation before returning to the caller |
| `containerd_lifecycle` | Construct the private Linux provider from resolved startup settings and own containerd RPC, CNI and readiness | Startup selects the provider. The lifecycle owns the runtime settings and recovery location. It probes daemon availability for registration. The catalog owns durable desired state and the invocation owner consumes the published endpoint |
| `docker_engine` | Encode and verify Docker addressing and runtime requests | Host publication supplies the resolved address to the daemon. A replica's reported binding is needed for adoption but its Engine ID remains available for cleanup. The lifecycle owns adoption and removal decisions |
| `docker_runtime`, `cli_container` | Select the Docker Engine or CLI operations for one lifecycle | Both paths acknowledge the container ID before start. The CLI bounds both command streams and returns only the timeout from an inspection. The catalog guard compares the recorded executable before restore or removal. It rejects unidentified CLI deployments before calling inventory |
| `resolve`, timing/policy helpers | Narrow value calculations | No new application orchestration or provider knowledge |
| `cpu_quantity` | Exact conversion of a wire CPU quantity to millicores, and the rule that moves a CPU limit | Shared value calculation; each provider owns its output format and runtime-specific limits |
| `container_env` | Environment variables shared by the managed function runtimes | Shared value calculation; the provider supplies the callback URL and chooses the transport representation |
| `container_one_shot` | Physical admission for an individual one-shot runtime | The slot owns sent occupancy. The lease owns the unsent reservation and identifies the sent attempt for the provider's correlated receipt. The provider owns observation scheduling and verified removal. Invocation uses that receipt after a completed HTTP error to attribute the node on its existing terminal answer |
| `deployment_result` | Provisioning outcome and observed replica counts | Plain values from the provider. The catalog coordinator owns durable desired state and the provider owns observations |
| `child_process` | Start, wait for and reap an owned subprocess | One concrete owner per child. Callers own pipe capture, parsing and deadlines |

The Docker provider owns the one-shot admission pause under the provider
lock. A pause capability identifies one slot membership. A sent lease
remains owned by its physical slot across pause and retained resume.
An observation that spans a pause is dropped even if admission is
open when the probe completes. Catalog serialization owns preparation and
publication of the epoch replica count. The durability path stays the
same as operator scaling, while capacity admission stays paused until
the generation and publication request are rechecked.

Provider implementation may use `resolve` and protocol types, but must not call
API, `AppState`, catalog coordinator, invocation, queue or registry. The composition
root may declare private provider modules; re-exporting provider details is
forbidden because it hides the origin of downstream references from the parser.
For managed lifecycle and dispatch, `state`, `catalog_coordinator` and
`invocation` may privately import or directly reference `kubernetes_provider`
and `docker_lifecycle`. This source rule checks the named files and reference
kinds. Cargo's dependency graph separately checks isolation of the core build.
Any further edge requires a rule update and fixture.

Workspace direction and all legal current feature profiles are specified in
`tools/architecture-dependencies.json`. Core means normal **and build** dependencies,
not dev dependencies: kube/k8s-openapi must remain absent. New features require an
explicit inventory update and review of their legal combinations. Checking a host
triple is not evidence about every cross-compilation target.

The dependency matrix reads conflicts from the same versioned module
descriptors used by composition. Its fixture checks that the Docker and
Kubernetes profiles each appear in the matrix and their combination is
excluded. The normal and build graph permits Reqwest in the Docker and
containerd profiles, including the private containerd backend and one-shot
offload previews. Kubernetes client packages are confined to the Kubernetes
profile.
The Cargo manifests and build guards determine which artifacts can be built.

## Ownership, locks and lifecycle (manual acceptance plus targeted tests)

- Capacity entries have one mutex. Listener callbacks run after releasing it.
  Non-clone leases release once, including cancellation/Drop; old generations
  cannot release capacity belonging to their replacements.
- Physical replica ownership lasts until the actual HTTP attempt ends, even when
  a callback has already supplied the logical result. Drop replica ownership
  before releasing dispatch capacity and waking waiters.
- Catalog save/commit/effects preserve transaction ordering. Do not hold the
  registry mutex over disk I/O or add generic panic recovery without a demonstrated
  failure path and defined recovery semantics.
- A scale decision carries its observed registration, scaling inputs and catalog
  target. The coordinator compares them inside the existing serial mutation
  boundary before saving or calling a provider. Registration identity survives
  PATCH, so it only fences replacement. The test pauses a durable operator
  resize and admits a competing decision before the operator resize commits.
  The pending marker belongs to the catalog. An automatic retry supplies the
  committed target and the observed pending marker. It does not own a second
  record of desired replicas or rewrite the already committed target.
- A changed CPU limit is catalog metadata beside the declared spec, like the
  replica target. The coordinator validates it, saves it and then calls the
  provider, all inside the serial mutation boundary. Every provider call and
  recovery receives the effective spec, which merges the two. No provider keeps
  a second desired limit: Docker remembers what each container accepted,
  containerd reads it from the stored spec and Kubernetes from the pod status.
  Repeating a request always applies it again, so there is no pending marker.
- The Kubernetes provider owns the resize tasks of new pods. One lock per
  function serializes resizes, and at most one more waits behind it. The provider
  cancels and joins them at shutdown. A failed resize is retried at the periodic resync.
- The containerd task is updated before the stored spec, so a limit the runtime
  refused never waits there for the next start.
- The autoscaler records its last decision in the active capacity generation
  while the catalog still matches the sampled input. Publication takes the
  registry mutex before the capacity mutex, with no I/O. Retirement removes
  the observation along with the other generation metrics. Prometheus only
  renders the snapshot. Its gauge values do not participate in scaling.
- Dispatch selects the offload trigger at admission and records attempts and
  gateway failures in the admitted capacity generation. The HTTP decoder
  distinguishes failures of the gateway from usable application outcomes.
  Prometheus renders the detached application snapshot. Retirement removes the
  cells with the other generation metrics, and the core build omits these cells.
- Managed invocation can upgrade a weak catalog handle to request wake-up.
  The catalog serializes the zero-to-one mutation with other replica changes.
  Waiting stays within the invocation's existing leased attempt and a wake-up
  deadline. The invocation rechecks the live generation and a positive target
  before reserving a replica. The weak edge keeps invocation retirement owned
  by the catalog without a strong ownership cycle.
  The catalog's single pending scale marker distinguishes scaling from waiting
  for readiness. Readiness from an invocation or a periodic observation clears
  only the matching transition of the current registration. A provider write
  acknowledgement alone leaves the readiness gate active for later arrivals.
  With Kubernetes, publishing a positive registration or restoring it from
  the catalog also stages this marker before admission. Only `autoscaler`
  compiles the invocation-driven scale mutation.
  The marker uses the registration ID and is rebuilt on restart. The provider
  requires both a current Deployment observation and a reachable endpoint.
  The provider's existing service record owns one in-flight Deployment GET,
  its last completion and the most recent successful observation. A wake-up
  may reuse a positive observation within the configured freshness window. A
  failed refresh can fall back to a ready observation for up to 20 seconds
  from the original sample, including the 5-second Java freshness window.
  Each positive result requires a current endpoint and fallback also requires
  endpoint readiness in the original sample. Other completions are shared
  only with callers already waiting for the same transition. A mutation
  on the service advances its observation revision and holds it invalid for
  the write's duration, without waiting for the GET. The catalog checks the
  observation again under its registry mutex when lifting the readiness gate.
  Cancellation drops the per-service read lock. Each caller retains its
  deadline and checks the current endpoint count before confirming readiness.
  The provider remembers whether the current registration's readiness probe
  has read successfully. A superseded read cannot advance this phase.
  A Kubernetes invocation at zero reads before submitting the scale mutation.
  It rechecks the catalog if the read failed while other callers raced to wake
  the function. The serial catalog worker still owns the zero-to-one write.
  An invocation awaiting readiness holds one metric guard on its existing
  capacity generation. The global wake-up gauge counts the active generations
  with any guards. A guard releases on readiness, timeout or cancellation and
  can only debit the original generation. Waiting for an available slot after
  readiness does not extend the gauge's lifetime.
  The same snapshot exports wake-up protection and tracked generations.
  Waiting invocations already own the dispatch leases that protect them from
  scale-to-zero. The serial catalog worker marks the lifetime of a wake-up
  resize or an automatic downscale, including its provider write. Tracked
  generations are the union of active waiters and these mutations. The marker
  never participates in admission or scale decisions.
- Automatic scale-to-zero pauses dispatch under the capacity mutex only when
  no lease belongs to the sampled generation. The catalog then checks logical
  execution reservations. An owned pause spans the save and provider operation
  with both mutexes released. Dropping it reopens the same generation and
  notifies the scheduler. A wake-up already owns a dispatch lease. Work queued
  after the final check waits for the pause to end and can then trigger wake-up.
- Runtime configuration serializes PATCH and coherent HTTP snapshots. An
  admitted change belongs to the admin worker even if the request disconnects.
  The invocation lock owns limits with their counters. Scheduler changes commit
  under the existing scheduler gate before the revision advances. The sync
  queue owns its five correlated settings under one mutex. The admin worker
  validates a candidate without holding that mutex and replaces the whole
  value before advancing the revision. The metrics lock is only held during
  an in-memory read or publication.
- Forecast observation captures published generations under the registry
  lock and updates the window store after releasing it. Ingress resolves
  the active capacity generation before taking the forecast lock. The
  periodic refresh uses the existing maintenance owner. Model evaluation
  receives detached inputs.
- Provider `settings` serializes per-pod changes with observation publication.
  Inner view/index locks are sequential. Copying settings and dropping this lock
  early permits stale publication; shortening lock duration is not itself a fix.
- `settings.per_pod` and replica pool `per_pod` are derived copies, not independent
  writable authorities. Review every setter and publication path together.
- Credential refresh must preserve the initial endpoint/TLS identity snapshot
  when only credentials change, and coalesce concurrent refresh publication.
  Source parsing must consume a single byte snapshot before refresh is enabled.
- Exec authentication has one temporary child owner through `child_process`;
  bootstrap owns command rebasing and auth selection, and the shared client
  owns credential publication. Cancellation must drop/kill the child without a
  detached blocking task. Select the auth branch before applying an exec result,
  so an empty token cannot activate a previously ignored provider. This is a
  manual/lifecycle test obligation, not an import-graph guarantee.
  A8 permits a task only for cancelled-child cleanup after the native reaping
  path failed: that task owns the killed child and awaits it, without retaining
  credential buffers. Normal execution stays inline. Runtime shutdown and
  descendant cleanup are separate limits; see the exec plan and debt ledger.
- Management retries have one policy owner in the client facade. Constructors
  using that facade must disable native transport retries; credential replay
  remains bounded separately. Verify actual requests on an exhausted retry
  budget: a short sequence ending in success cannot distinguish stacked retry
  policies from one policy.

These properties are not proved by an import graph. Review the call/Drop paths
and run relevant lifecycle, abort, generation, scheduler-switch and provider tests.

## Idiomatic SOLID and KISS

Cohesive functions/modules and explicit ownership implement single responsibility.
Use concrete types and enums for the current alternatives. Introduce a trait only
for a demonstrated substitution/extension contract, with behavioral tests; do not
introduce a crate, factory, generic repository or indirection to satisfy an acronym.
An extension must name the existing owner and why a new state copy, task, lock,
dependency or abstraction is necessary. Delete superseded mechanisms.

### P2P transport choice

`p2p-discovery` reuses Tokio TCP. The private
[`nanofaas-scalecube-wire`](../../platform/libs/scalecube-wire/README.md) crate owns the
bounded framing, byte envelopes and typed message codecs used with ScaleCube
2.7.12. Public P2P and its previews opt in to the crate. Core production builds
exclude it. The control plane owns connections, membership and the application
qualifiers. [Wire fixtures](../../tools/java-oracles/p2p-cluster-envelope/README.md)
and [mixed-node probes](../../tools/java-oracles/p2p-membership/README.md#mutual-admission-and-graceful-departure-at-a-java-seed)
define the verified scope.

`memberlist` offers membership and failure detection for Rust clusters.
`libp2p` offers networking protocols including GossipSub. Their wire
formats differ from the captured ScalaCube messages. Replacing the
membership transport with either library would require a decision about
mixed-cluster compatibility. [memberlist protocol](https://docs.rs/memberlist/latest/memberlist/#protocol)
and [GossipSub specification](https://github.com/libp2p/specs/tree/master/pubsub/gossipsub).

Consider moving membership into a reusable component when a second consumer
needs it and can supply its own configuration and lifecycle. The
[library extraction review](library-extraction.md) ranks the remaining candidates.
The [package acceptance report](../testing/control-plane-packages.md) records
verification for the existing boundaries.

## Increment acceptance

Every DeepSeek assignment and Codex review records:

1. Affected boundaries, state owner, lock/Drop and publication invariants.
2. Behavioral scope and compatibility decisions already approved.
3. New complexity/dependencies and their concrete justification.
4. Exact commands, feature/target/test scope, negative fixtures and limitations.
5. Remaining findings, priority and removal condition for any exception.

For provider work, name the NanoFaaS route, configuration, recipe or lifecycle
invariant that requires the operation. Record separately whether the evidence is
a checked-in scenario, a protocol fixture or a real-runtime run. Use the client
library's defaults wherever they satisfy the demonstrated contract. Reproduce
a client-specific behavior only when the review can identify its observable
effect on that contract.

Passing tests alone cannot accept fragile ownership or inappropriate dependencies.
Precise checked rules block acceptance. Complexity and coverage start as advisory
observations, not arbitrary score gates. Do not describe parser-based analysis as
whole-program architecture verification. When a change introduces or modifies
macros/build-generated code across a boundary, review the expansion or run the
semantic probe; a source-rule pass does not waive that review. SDKs remain unchanged; execution remains
local and edge footprint must be measured independently of developer-tool cost.

## Local / CI entry point

With dependencies fetched and the pinned Rust toolchain on PATH:

```sh
sh scripts/check_architecture.sh
```

This invokes the same versioned commands in either environment, requires no
`.local` files, and fails on a tool/extraction error. The first controls are independently accepted in the linked root review;
the bootstrap blocker is closed in the [independent review](../reviews/2026-12-04-bootstrap-single-snapshot-root-review.md).
Optional deeper probes and their installation commands are in the tool evaluation.
No remote application-test workflow is enabled by adding this entry point.

When changing the Docker provider's dependency features, also compile its
shipping binary directly. The package test build combines features from dev
dependencies and previously hid the missing `tokio/process` edge needed by
the CLI adapter.

```sh
cargo check --locked --offline -p nanofaas-control-plane \
  --bin nanofaas-control-plane --no-default-features \
  --features container-deployment-provider
```
