# M3 queue/scheduler source inventory

Date: 2026-12-02. Accepted Rust entry gate: `6407e4a`; source-inspection baseline:
`7358420dd4942ec3f3ff0dbdd7d26de1f5957055`. Java baseline:
`283e01a81fad40b05ff1f9a0b0586fcbf13e0205`.

Method: every hash below is SHA-256 of `git show <pinnedcommit>:<path>` from the Java
checkout (never the mutable `HEAD`), so it is the pinned-commit content even if the working
tree has unrelated edits. Root independently verified all 150 hashes against the pinned
commit. At inspection the Java working tree had only unrelated `docs/performance/` changes;
no source/test file used here differed from the pinned commit. This inventory is **not**
added to `tests/contracts/manifest.json` yet. M2 remains open; no M2 doc, production file,
test, SDK or Java file was modified.

Purpose: pin the sources and tests that ground the M3 queue/scheduler design. A path is
listed once even when it informs several contracts.

## Scheduler SPI (control-plane-spi)

| Path | SHA-256 | Role |
|---|---|---|
| `platform/libs/control-plane-spi/src/main/java/it/unimib/datai/nanofaas/controlplane/scheduler/SchedulingStrategy.java` | `31692c1a2a92ac0f4f9c148ac99baeee2cd1652d552f9f0ccded504635ef1207` | strategy id + fresh index factory |
| `platform/libs/control-plane-spi/src/main/java/it/unimib/datai/nanofaas/controlplane/scheduler/SchedulingIndex.java` | `88b6876348109c8aa9b0669f7c647a5fac1f2ffc31897a7806101b05d1c9cb40` | pure scan index contract |
| `platform/libs/control-plane-spi/src/main/java/it/unimib/datai/nanofaas/controlplane/scheduler/SchedulingTicket.java` | `b8d801d9846c41f506220fe648191d52d663bb9f60a6246f04ed3bdc1f7c8c72` | ticket identity/order/timing |
| `platform/libs/control-plane-spi/src/main/java/it/unimib/datai/nanofaas/controlplane/scheduler/TicketId.java` | `dd1eb58fbdc147ff9d34b4cfe928f61da7c8bc587617616670b7d63f11062321` | execution + attempt identity |
| `platform/libs/control-plane-spi/src/main/java/it/unimib/datai/nanofaas/controlplane/scheduler/SchedulerControl.java` | `392cc3bdc736993ed3b8fd107c642579cfdfdcc01984cfe9d0ea3549c90c0068` | admin switch/snapshot surface |
| `platform/libs/control-plane-spi/src/main/java/it/unimib/datai/nanofaas/controlplane/scheduler/SchedulerSelection.java` | `f2ffea98605323ef79f6b307d9961c3dcc4aa973f896a2f0f309ae26886b264f` | active + available strategies |
| `platform/libs/control-plane-spi/src/main/java/it/unimib/datai/nanofaas/controlplane/scheduler/QueueLifecycle.java` | `18ce048cdb5b4da7011ea950f1ac54e891db2f7d98d51ce36c17da4974013a44` | expired/removed/rejected/execution-gone events |
| `platform/libs/control-plane-spi/src/main/java/it/unimib/datai/nanofaas/controlplane/scheduler/InvocationTask.java` | `e7a39bb5b3fa7785cd3e81556813aa0d9651ba6111381c285c04600dfd983076` | task payload + dispatch/queued leases |
| `platform/libs/control-plane-spi/src/main/java/it/unimib/datai/nanofaas/controlplane/scheduler/InvocationDispatch.java` | `5c982e8996311c6e0a41ac0ca9e2acd2935888efdb02c8a92d36eacce3e9f10e` | scheduler -> attempt handoff |
| `platform/libs/control-plane-spi/src/main/java/it/unimib/datai/nanofaas/controlplane/scheduler/InvocationKind.java` | `bde63146d07f87bd42c65383f9a93a32ecd20ed3dd2e67b0cd74024bccbf17d5` | SYNC/ASYNC deadline distinction |
| `platform/libs/control-plane-spi/src/main/java/it/unimib/datai/nanofaas/controlplane/scheduler/SchedulerLifecycleSupport.java` | `41314a415e06774365adfeaa908cb05f3f1529f0693d6c3d1236a4db0ed5cb88` | bounded executor helper |
| `platform/libs/control-plane-spi/src/main/java/it/unimib/datai/nanofaas/controlplane/service/InvocationEnqueuer.java` | `b01120c659006306e45f92844375a56cf8a7230cfe62571b5c007d7f39e01ce1` | admission front/queue strategy |
| `platform/libs/control-plane-spi/src/main/java/it/unimib/datai/nanofaas/controlplane/service/RetryScheduler.java` | `ab22a707986cbd76a9837e79a808dac0a0ff4a8eb4fa574d54c6ae420cf1a597` | retry publication contract |
| `platform/libs/control-plane-spi/src/main/java/it/unimib/datai/nanofaas/controlplane/service/NoOpInvocationEnqueuer.java` | `5cae4ee2418add1ed9491613f54a63be746cf6b3ccb9c47c65799c8f26327fd5` | direct/no-module fallback |
| `platform/libs/control-plane-spi/src/main/java/it/unimib/datai/nanofaas/controlplane/sync/SyncQueueGateway.java` | `1fae0b73c6a09538125a2a8bf00048e7d060209d7609636ff7d9059afd912df8` | sync admission SPI |
| `platform/libs/control-plane-spi/src/main/java/it/unimib/datai/nanofaas/controlplane/sync/NoOpSyncQueueGateway.java` | `0bf575c789c63ab68333b6ac3b80d61a77ca3f30043518261ca74a496ac6dc85` | sync-disabled fallback |
| `platform/libs/control-plane-spi/src/main/java/it/unimib/datai/nanofaas/controlplane/sync/SyncQueueConfigSource.java` | `276987e540388d903c689ffb91e04070ca296d6a99b87cd0afc76d6823e74db8` | correlated runtime settings |
| `platform/libs/control-plane-spi/src/main/java/it/unimib/datai/nanofaas/controlplane/sync/SyncQueueRejectReason.java` | `c4dfab0b59289cace474486761f7fb31e9f365ff42182089ea9fa5b7d062ccd7` | DEPTH/EST_WAIT/TIMEOUT |
| `platform/libs/control-plane-spi/src/main/java/it/unimib/datai/nanofaas/controlplane/sync/SyncQueueRejectedException.java` | `58c4c2f5724a2ca71626258158d67ee2d2d00c203e98fdaba1f9182bcda5ccc0` | 429 control-flow signal |
| `platform/libs/control-plane-spi/src/main/java/it/unimib/datai/nanofaas/controlplane/config/SyncQueueRuntimeDefaults.java` | `4081c70570781ddc407b590ea180f45a7868ff5add59e535e819fc1b111be18d` | sync runtime defaults record |
| `platform/libs/control-plane-spi/src/main/java/it/unimib/datai/nanofaas/controlplane/capacity/QueuedInputLease.java` | `247a50d20c332c7f2c2b2a83518bb2ee91ef10f2c7ed7ee3e69a9f806261c64e` | queued canonical-input reference |
| `platform/libs/control-plane-spi/src/main/java/it/unimib/datai/nanofaas/controlplane/capacity/FunctionGeneration.java` | `874709797bb81951e9d0e213943a4cebe2c0ebf5af03656fb2780b3990855ed7` | function incarnation identity |
| `platform/libs/control-plane-spi/src/main/java/it/unimib/datai/nanofaas/controlplane/capacity/DispatchCapacity.java` | `fe64fe6254aceee8bea47b9a62c3f508d82401deacef70d36623f0924dda8bb2` | capacity authority SPI |
| `platform/libs/control-plane-spi/src/main/java/it/unimib/datai/nanofaas/controlplane/capacity/DispatchOwnership.java` | `739c93ba835d42a3ce5281a1eb7567a300f0a887a58bea40c8b9e0a7a6a010c3` | lease handle contract |
| `platform/libs/control-plane-spi/src/main/java/it/unimib/datai/nanofaas/controlplane/capacity/CapacityView.java` | `3ddb1e192d4181cc855762d6d4baf4ec63f5e8567b25997a3fd232fc678d4583` | read-only generation view |
| `platform/libs/control-plane-spi/src/main/java/it/unimib/datai/nanofaas/controlplane/capacity/AdmissionLimitsControl.java` | `81c02a7e1d85113adc9fe1533ac0b080e9d012705f7af7c63a8ddb5027209f4e` | hot admission-limit snapshot |

## Execution runtime: engine, store, admission

| Path | SHA-256 | Role |
|---|---|---|
| `platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/execution/SchedulerEngine.java` | `d61d85f3bf8d0f6284055da60ecf6256be720e02aad6d8a125a0b3894987daa9` | single scheduling loop/switch/gate |
| `platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/execution/PendingWorkStore.java` | `6e0ff8280dcb36b79acede4a9e613441ce313eda3d223d9e38ef28b2358ac1e1` | reservation/pending/claimed/submitting store |
| `platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/execution/PendingEntry.java` | `fb39ac622cdf49ff7ff2fbb18e753873e244f3e84d2dbf44f397817a76147c40` | ticket + task pair |
| `platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/execution/EngineDispatch.java` | `38a0b7c1cfec019c1d852d63f9ce90236ee1fcec82634563203d328f77671b35` | acquire/submit/expired/removed/rejected |
| `platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/execution/EngineReadiness.java` | `286a65b797e9e55da00ab21ecb7eee79cebe0e0b7432ec920f6aa7525d0ba011` | in-gate runnable observation |
| `platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/execution/StrategyRegistry.java` | `218d41f093b796e7d648a0fcc8cb98f781fe6a6b2b61a14f9b50131fe5e264f4` | compiled strategy ids |
| `platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/execution/SchedulerSwitchException.java` | `56f32e69667875d8e6664124c80c4922b941006c4d333cab952ae2050417c54a` | pre-commit switch refusal reasons |
| `platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/execution/EngineQueueSnapshot.java` | `cd6f0cda64523e0831b22e022ca29d3e9cfebd2e02d2d4c9ba488f5850d1085c` | pending/claimed/submitting/delayed view |
| `platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/execution/QueueObservation.java` | `bfabe3de0ff51e1766a60423e2e68c63bfab297d9c1e5ddc34e58cae92859c4d` | queue event logging (no metric labels) |
| `platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/execution/admission/SyncQueueAdmissionController.java` | `b790ceda6ba313b4e77faa5af1bb1886a2c12c9148833e483cd7937c62f97e28` | depth/estimated-wait decision |
| `platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/execution/admission/SyncQueueAdmissionResult.java` | `17413331306cb21518666d3b9961f183773700364adfeb45775430703f7fee14` | admission result/reason |
| `platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/execution/admission/WaitEstimator.java` | `c7f21edb136dcd4fc36a821fc66799e732e63f74111cd26ef70e5a61a18cd05c` | windowed wait estimate/retention |

## Capacity, generation, ownership and attempt lifecycle

| Path | SHA-256 | Role |
|---|---|---|
| `platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/controlplane/capacity/FunctionCapacityRegistry.java` | `866c1e0e4d95dc4cb7f0ee7ac2316ef8eec32075ea833f916882259e3090132e` | generation authority/leases/listeners |
| `platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/controlplane/capacity/FunctionCapacityState.java` | `1cf211e03e1503c42fb1af5b8cb6430d55704d968e13b87b39845da62a31e557` | per-generation in-flight/concurrency |
| `platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/controlplane/capacity/GenerationLifecycle.java` | `d9e9e01e77ae9ffba8ba9976af16f57fd925921e750429040200943d54633631` | ACTIVE/RETIRING/CLOSED protocol |
| `platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/controlplane/capacity/GenerationPhase.java` | `556e97d72775cd742dc9e669100f9f33dbf4605cf28457c0938aaa2e2a36ed94` | generation phase enum |
| `platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/controlplane/capacity/DispatchLease.java` | `5464ff417242ab6088d35dcbe6eb7375e31e7d6fd2bf68ff049d27adb52fd929` | idempotent generation-bound lease |
| `platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/controlplane/capacity/DispatchAttempt.java` | `b32cab2b5860f4d266a1bbddc3d23fdf23e3579e91849a7152eb4c5af55fa86f` | attempt + lease |
| `platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/controlplane/capacity/InvocationCapacity.java` | `b6e8495c5c04e1f730396ae73fde91fd5a5252119b57c93d9ab06e11ecb681a5` | execution/input admission batch |
| `platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/controlplane/capacity/ResourceQuota.java` | `718a4af93181f68a99dcf621f4683392665df42224f6ca921b3e5b446c8cad4b` | global/per-function/per-generation quota |
| `platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/controlplane/capacity/ReservationBatch.java` | `3753efef5747a786698f4959bb6594ff99e27eea3ec20d8f73e28d320ac9480d` | rollback scope for multi-reservation admission |
| `platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/controlplane/capacity/RetainedInputLease.java` | `baa904540fad9513e9e9ddfd48e8634fc60909ccef234baa0127005559feb74a` | base/reader reference state machine |
| `platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/controlplane/execution/ExecutionInputResources.java` | `1bee49477a52cf8716efa89ceffc2a2665da22814b7de594afc06c0d7bf2fac8` | logical/canonical/queued/physical ownership |
| `platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/controlplane/execution/PhysicalInput.java` | `87032edaa50ac066feff1bac3a59dbb54fa4e3e317d5783405931e36f18d2dc9` | one attempt's input reader |
| `platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/controlplane/execution/AttemptOwnership.java` | `c932bd38307f2d280761bd826275bf18eeedcecbfbfdff5ad050b283db73866c` | transport handle/cancellation/lease ownership |
| `platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/controlplane/execution/ExecutionRecord.java` | `c391a8cad30141c79efac462bbec97085c6e97f6d49cc6d8189cf977f6b90edc` | mutable execution record/terminal answer |
| `platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/controlplane/execution/ExecutionLifecycle.java` | `52b7218bfa2f5394378f2b8846404b79315a682561c8c1ec61de2959fa5067c6` | single terminal transition |
| `platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/controlplane/execution/ExecutionStore.java` | `bbebb644c898efc0c254141cc74acd9b3def008b4ac76261663b98268acd6dfe` | live/outcome store + queue lifecycle events |
| `platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/execution/AttemptCoordinator.java` | `3919cb817a32c35098c45d138be1fb09a26351c2f2b29f7e75bf1d3c13dd94da` | dispatch/physical-open/retry/cancel |
| `platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/execution/AttemptCompletion.java` | `c9e3e3c363557e3f4aee76306e2cf0ae2082c575da575589ae8f9845cb38d874` | retry preparation/publication/final answer |
| `platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/execution/AttemptHandle.java` | `c743ff90cc1fd92771a855b2ba13a537dd9ffd75b97573b156b201a40668a464` | outcome/drained/cancellation signals |
| `platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/execution/AttemptNotifications.java` | `be096d52b2aaec0a02936bf60a342fdd5a73a8a9a6802d84a88afecd6cd2bd9d` | generation-fenced best-effort notifications |
| `platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/execution/AttemptObserver.java` | `3d633bd7d103120e0679691799172411933059d96792e1f05c3ee2c5d33213f2` | submitted/retried/completed/terminal observations |
| `platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/execution/AttemptTransport.java` | `afcacf8e3551bce9417a18fc1e15ba93cb079f33a7561720f90862a4c7b2877f` | one attempt submission boundary |
| `platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/execution/OutOfBandConclusions.java` | `a9ac8225d271d5239f74212dde66b90e5711f52b4115c7980bd2d313108df3c5` | offload/administrative expiry/terminal conclusion |
| `platform/libs/execution-runtime/src/main/java/it/unimib/datai/nanofaas/execution/RetryBackoff.java` | `ef0563c17dde05928c6f7c82c131417b146fcb13fdcb65109b8cde8f77408511` | retry due time/jitter/hint |

## Control-plane composition and API

| Path | SHA-256 | Role |
|---|---|---|
| `platform/control-plane/src/main/java/it/unimib/datai/nanofaas/controlplane/service/SchedulerConfiguration.java` | `a644172ed5d9a643671b78904f0cc5dc42359cad4215176522c21bbf31912e86` | one engine/control/lifecycle/profile/strategy composition |
| `platform/control-plane/src/main/java/it/unimib/datai/nanofaas/controlplane/service/SchedulerLifecycleAdapter.java` | `f4e998080f408ef82308100c2bd775e2a890412590b10ee2ad650b3067591f4d` | start/stop the engine |
| `platform/control-plane/src/main/java/it/unimib/datai/nanofaas/controlplane/service/EngineInvocationEnqueuer.java` | `5936a22768b7476a07ceb1c358787a915cd1e4af1403770587cf636c1e324aea` | single admission/retry front door |
| `platform/control-plane/src/main/java/it/unimib/datai/nanofaas/controlplane/service/EngineSyncQueueGateway.java` | `283727c3c00f0eaffa4967611e47e604dca154c9dd580026165d02fd9a5f23e8` | sync admission/queue deadline/dispatch estimator |
| `platform/control-plane/src/main/java/it/unimib/datai/nanofaas/controlplane/service/ExecutorBackedInvocationEnqueuer.java` | `05cdd05214c7516cdc10a7450e1cd0cc5bb87a999c71a8b25951a11f10ccbb93` | direct-profile bounded retry ownership |
| `platform/control-plane/src/main/java/it/unimib/datai/nanofaas/controlplane/service/InvocationEnqueueSupport.java` | `1393a6d9667adf61731bb2541548e365ea355b6c32f2954c4fcd950f93fd9be8` | queued-input release/rollback/admission accounting |
| `platform/control-plane/src/main/java/it/unimib/datai/nanofaas/controlplane/service/InvocationEnqueuerAutoConfiguration.java` | `0a4fba6a7150616b41f958dbea6f63c241e45f58197d6612903ab7710c4581a3` | no-module direct fallback |
| `platform/control-plane/src/main/java/it/unimib/datai/nanofaas/controlplane/service/InvocationService.java` | `9f4ba3ef62eaa0467487eda3d0c4b737da49f4e1ee5caee5f3770209903d3050` | sync/async admission and early queue-full check |
| `platform/control-plane/src/main/java/it/unimib/datai/nanofaas/controlplane/service/EngineWorkloadMetricsSource.java` | `2b5509d79fd73f9b8557f8be03159a2489d42907969a7b17c2069be0906277cf` | O(1) queue/in-flight/concurrency readings |
| `platform/control-plane/src/main/java/it/unimib/datai/nanofaas/controlplane/config/SchedulerProperties.java` | `ae7899506e1536e4610a9b4a9ff5915cab9a944b98001428e3aeeb3fb488fcc4` | `nanofaas.scheduler.strategy` |
| `platform/control-plane/src/main/java/it/unimib/datai/nanofaas/controlplane/api/InvocationController.java` | `faeabf649d3fa9224bdb3facfcc3cd2268a0e44ce7d999719020d30fa84ee22c` | invoke/enqueue HTTP responses/429/501/202 |
| `platform/control-plane/src/main/java/it/unimib/datai/nanofaas/controlplane/sync/SyncQueueDefaultsConfiguration.java` | `d963fb6440755d8ec3d7253d6f2a915ee41e2cb915d39c6c9bf21af5bfb50b68` | sync defaults/fallback source |

## Modules and follow-on seams

| Path | SHA-256 | Role |
|---|---|---|
| `platform/modules/async-queue/module.properties` | `cfa11f5a1b744da2833fac20fbe10efdf3af6798c5c10414b54facfdbc1de07e` | async descriptor |
| `platform/modules/async-queue/openapi.yaml` | `f40b3e3baba825f660dd8d2477ebe17ef3278275b1689565715f8670b140ebe7` | async OpenAPI overlay (202, remove 501) |
| `platform/modules/async-queue/src/main/java/it/unimib/datai/nanofaas/modules/asyncqueue/AsyncQueueConfiguration.java` | `7f1b89824295f62b4a4c7e60c12735a1628183177f1408ea23ca076499d7894f` | registers only the per-function strategy |
| `platform/modules/async-queue/src/main/java/it/unimib/datai/nanofaas/modules/asyncqueue/PerFunctionSchedulingStrategy.java` | `fea180b487b6f5a64a7877e74c6b51dd99de6822b2b81229b28bad4c2206de88` | per-function FIFO/round-robin batch 2 |
| `platform/modules/sync-queue/module.properties` | `e402b87807a51eec88398ae003bf5b792863090167bc27846bff996967ad00ca` | sync descriptor |
| `platform/modules/sync-queue/openapi.yaml` | `7f44f26bcb152bb9ad290c29aaee7ae81cc2c36617ff619b3fb9fdff88729347` | sync OpenAPI overlay (429 headers) |
| `platform/modules/sync-queue/src/main/java/it/unimib/datai/nanofaas/modules/syncqueue/SyncQueueConfiguration.java` | `5486093fe3e94dd9763f5272f6475ace661f975d395fadb738dbde2e9a769a70` | strategy, config source, admission, estimator, metrics |
| `platform/modules/sync-queue/src/main/java/it/unimib/datai/nanofaas/modules/syncqueue/SharedQueueSchedulingStrategy.java` | `82480aeb6600957e47674b0357726982ca8c2779094040148539f86b6ab564b5` | shared global FIFO per generation/blocked-head bypass |
| `platform/modules/sync-queue/src/main/java/it/unimib/datai/nanofaas/modules/syncqueue/MutableSyncQueueConfigSource.java` | `79a49663158a6e534e713497943de9e9965d661c61dfa6fd95d70ada859a7739` | atomic correlated runtime settings |
| `platform/modules/sync-queue/src/main/java/it/unimib/datai/nanofaas/modules/syncqueue/SyncQueueRuntimeConfigAutoConfiguration.java` | `daf82444a14e1d3d6a065246753af8247f9b74ffd71ce8d77b0ecaa6ce3ebee9` | runtime-config namespace/validation |
| `platform/modules/sync-queue/src/main/java/it/unimib/datai/nanofaas/modules/syncqueue/config/SyncQueueProperties.java` | `064f96e0649baf2d3d9264a9715500f9beaf4ee409563a2c6260eef7997047be` | `sync-queue.*` properties/validation |
| `platform/modules/sync-queue/src/main/java/it/unimib/datai/nanofaas/modules/syncqueue/sync/SyncQueueMetrics.java` | `e798621b4b0886e1b670e5c830311fcdd748e0f1e163dc8e5af656cac15b89c5` | sync depth/admitted/rejected metrics |
| `platform/modules/autoscaler/module.properties` | `d3207241097741bcbc2ff5fe80aa2588dc2e6259cd3c474eb75876cb4251d95b` | autoscaler `requires.oneOf` |
| `platform/modules/autoscaler/src/main/java/it/unimib/datai/nanofaas/modules/autoscaler/AutoscalerConfiguration.java` | `bab8b7d5beabbc5a7fac305aa967b3c35c0a517f66bae4dd43c65d0184e83bf4` | follow-on seam composition |
| `platform/modules/concurrency-control/module.properties` | `3d3e63170b6dccbb1fca9c19395d5a34d432cd8b64e14d3bf6585867b9e55200` | concurrency-control `requires.oneOf` |
| `platform/modules/concurrency-control/src/main/java/it/unimib/datai/nanofaas/modules/concurrencycontrol/ConcurrencyControlConfiguration.java` | `d566f694866a9de82313024089783079734b93fc6c01a3700debc4b9df703117` | follow-on seam composition |
| `platform/modules/runtime-config/src/main/java/it/unimib/datai/nanofaas/modules/runtimeconfig/SchedulerRuntimeConfigExtension.java` | `b31cfdd48195e053b8f6d669cfd7ebf4ed59ca2615cd74c36f376583611b6557` | HTTP scheduler switch namespace (M5 decision) |
| `platform/libs/workload-metrics/src/main/java/it/unimib/datai/nanofaas/workloadmetrics/WorkloadMetricsSource.java` | `f1173414c0588d06be63c14fee1c202d486a4348fad3c7d0f12a551e4e5169d3` | workload readings SPI |
| `platform/libs/workload-metrics/src/main/java/it/unimib/datai/nanofaas/workloadmetrics/WorkloadCapacityController.java` | `6b83d262514d06b728cc28151e1dc8ff9ee5b44c62872c1bd7a342da66851f46` | effective-concurrency control |
| `platform/libs/workload-metrics/src/main/java/it/unimib/datai/nanofaas/workloadmetrics/WorkloadMetricsBinder.java` | `b6b04d49f5695fbd0db1823b05cbf2e1bdbad809e7a9c30910a1c8b24920949b` | per-function gauge lifecycle |

## Tests: control-plane HTTP/contract

| Path | SHA-256 | Role |
|---|---|---|
| `platform/control-plane/src/test/java/it/unimib/datai/nanofaas/controlplane/SchedulerSwitchContractGateTest.java` | `cacadb83a64e0f053623b1f74452959c608121c2ff440134f1346c4899be4a08` | gate-name guard for switch contract classes |
| `platform/control-plane/src/test/java/it/unimib/datai/nanofaas/controlplane/SchedulerSwitchHttpTest.java` | `6a3357426d77f95d29bdb84f5499210aa3acc15b5345a651d1f1b85e55ece93d` | HTTP switch on live sync/async work |
| `platform/control-plane/src/test/java/it/unimib/datai/nanofaas/controlplane/SchedulerSwitchInvocationEquivalenceTest.java` | `690fd05c262d8a3be5e6f39c3925b0e4f5103630e29afca38018c0ad0234ebf6` | sync waiter + async polling across switches |
| `platform/control-plane/src/test/java/it/unimib/datai/nanofaas/controlplane/SchedulerStrategyConfigurationTest.java` | `1a0e5d2d7f2dd001bcf7f985789c52ec18dd8977d37bef8eb53042fc27cbb550` | strategy selection/unknown id/restart |
| `platform/control-plane/src/test/java/it/unimib/datai/nanofaas/controlplane/AdmissionStrategyIndependenceApiTest.java` | `607ca51464bf1e482392334e859c2eef9cee17c7cfe8a41ca4be7a4379f5711d` | sync admission unchanged by strategy switch |
| `platform/control-plane/src/test/java/it/unimib/datai/nanofaas/controlplane/AsyncCapabilityStrategyIndependenceApiTest.java` | `d46a0fb801fd7bb17ffcebd59ed563aa81ade57ffc3126b1ed2100a15dc5d076` | async capability unchanged by strategy switch |
| `platform/control-plane/src/test/java/it/unimib/datai/nanofaas/controlplane/SchedulerCompositionTest.java` | `3cf6fc4b85f9efb77a010804ecc520e65ddabde6ec1df914afcad4830eaf4439` | one engine/control/lifecycle |
| `platform/control-plane/src/test/java/it/unimib/datai/nanofaas/controlplane/SyncQueueBackpressureApiTest.java` | `6fa00e48afc367e5996e10620939dc64160f8b163b65261b2067c99c28de97b7` | sync 429 Retry-After/reason |
| `platform/control-plane/src/test/java/it/unimib/datai/nanofaas/controlplane/service/EngineInvocationEnqueuerTimingTest.java` | `4a19a9a9ef02bf1c7ac930bd945faa3a3193e6c6aae196245db05c478ce23455` | retry due/admission clock/attempt fence |
| `platform/control-plane/src/test/java/it/unimib/datai/nanofaas/controlplane/service/EngineSyncQueueGatewaySettlementTest.java` | `78b20be6273ecb3546cfa3dc7ed0b8e19fe81e4339abb78f322a870f366cba0f` | sync deadline/retry refusal/settlement |
| `platform/control-plane/src/test/java/it/unimib/datai/nanofaas/controlplane/service/InvocationServiceRetryQueueFullTest.java` | `f5922c572e8982bfc60a38655193545a38366790323e3900774c388d1107e980` | retry queue-full concludes with error |
| `platform/control-plane/src/test/java/it/unimib/datai/nanofaas/controlplane/service/InvocationServiceAsyncReplayTest.java` | `bcdebcc5f7071fa75a369803febbd216211d9eb26c7c52438e9ec122209ab867` | async replay settled/gone/no duplicate admission |
| `platform/control-plane/src/test/java/it/unimib/datai/nanofaas/controlplane/service/QueuedAllocationTransitionTest.java` | `2b712b9342330950efa295ab0f84b341b562e7e7b2bdac575fb48d1cde38b24e` | queued local execution allocation transition |
| `platform/control-plane/src/test/java/it/unimib/datai/nanofaas/controlplane/capacity/FunctionGenerationTest.java` | `e32b04cd388b18baee950de5a37727c3c8b4b0c87dce4ab802b5fa62835c377c` | generation identity/supersede |
| `platform/control-plane/src/test/java/it/unimib/datai/nanofaas/controlplane/registry/CoreCapacityRegistrationTest.java` | `38b358123c27f3d7aa07b9238c93edc1bbda409cb19798e5e69e85b2791fbc5a` | core capacity registration/listener |

## Tests: execution-runtime

| Path | SHA-256 | Role |
|---|---|---|
| `platform/libs/execution-runtime/src/test/java/it/unimib/datai/nanofaas/execution/SchedulerEngineDispatchTest.java` | `b1169f8e73a2fd7a02f74e691c148cb409d9d5c90716cae6733d41d519a74982` | pass/claim/commit/submit/lease failure |
| `platform/libs/execution-runtime/src/test/java/it/unimib/datai/nanofaas/execution/SchedulerEngineSwitchTest.java` | `73e9e2256ea6c135dcf3ac03aa05266de726ddd5048f033276aa2b394fe33dfb` | switch rebuild/epoch/failure paths |
| `platform/libs/execution-runtime/src/test/java/it/unimib/datai/nanofaas/execution/SchedulerSwitchRaceTest.java` | `88e87ef954410eb0810d58a04e5a977d0ace87205adc416de405d238a544ea53` | barrier-forced switch/claim/removal races + turn perturbation |
| `platform/libs/execution-runtime/src/test/java/it/unimib/datai/nanofaas/execution/SchedulerEngineDeadlineGuardRegressionTest.java` | `41615ff28e3b18de5299e2059a118cc4fb4530c0300e6b3889e1eb75e89dd6fb` | mixed null/non-null queue deadline set |
| `platform/libs/execution-runtime/src/test/java/it/unimib/datai/nanofaas/execution/SchedulerEngineBackoffTest.java` | `6cc24dcaf45233e26526576d426ba901ec6e92b35f0fe646073e9b9f27010f3e` | delayed promotion/deadline reap/terminal lookup |
| `platform/libs/execution-runtime/src/test/java/it/unimib/datai/nanofaas/execution/SchedulerEngineQueueSnapshotTest.java` | `4e56ceb09440eea3d4479b3b72db264d827af1944880cfb30656fc57fdcb3f34` | queue snapshot counts |
| `platform/libs/execution-runtime/src/test/java/it/unimib/datai/nanofaas/execution/SchedulerEngineRemoveAllForGateDisciplineTest.java` | `ce50e8bea3c5e838bfdbe15b3631dc3593c3c277ffd08809be4e966dbabbb3bf` | removeAllFor under gate |
| `platform/libs/execution-runtime/src/test/java/it/unimib/datai/nanofaas/execution/SchedulerConformanceTest.java` | `4ff852353951fde0ff4282228c519ead766065f14e96f74db510138a97076def` | shared index/engine conformance both strategies |
| `platform/libs/execution-runtime/src/test/java/it/unimib/datai/nanofaas/execution/SchedulerModelTest.java` | `6aa29a884bbb49a4d595d2b1acb4c9a5781355bfb8fda4bff1807635793c6ea2` | 10k-operation model/work conservation/retry |
| `platform/libs/execution-runtime/src/test/java/it/unimib/datai/nanofaas/execution/CapacitySignalWakesTheEngineTest.java` | `29b4d88d9c183da0bc640fb6f2374bdf5a86e76a00038ccb1d5d61ded13df29d` | concurrency raise/direct release wakes engine |
| `platform/libs/execution-runtime/src/test/java/it/unimib/datai/nanofaas/execution/PendingWorkStoreTest.java` | `575310e916d5632d38d4de0cbdd32bc3fa34f0596d74df5512ac2505653807ff` | reservation lifecycle/bounds |
| `platform/libs/execution-runtime/src/test/java/it/unimib/datai/nanofaas/execution/SchedulingTicketTest.java` | `f1e508688402fb95686e094c5159810d54eb6cc109341543ceb83268bf622ea2` | ticket validation |
| `platform/libs/execution-runtime/src/test/java/it/unimib/datai/nanofaas/execution/AttemptCoordinatorTest.java` | `8e3d0bf2f6af7a57abc3c40c716a8457d3e9c9b304ea45c1b3f5d3d70cf5b3da` | logical/physical release, retry hint, callback/HTTP race |
| `platform/libs/execution-runtime/src/test/java/it/unimib/datai/nanofaas/execution/RetryBackoffTest.java` | `e2d370d8bacbfad135d70d1bf1644fb59d990469edecf6b316afd771a13c260c` | backoff/jitter/hint boundaries |
| `platform/libs/execution-runtime/src/test/java/it/unimib/datai/nanofaas/controlplane/capacity/GenerationLifecycleTest.java` | `c8cde1f3f6f53dd24eb4bdb5cf428c7bdc0af3e46825cb37983e40d54399c3e9` | generation lifecycle exactly-once close |
| `platform/libs/execution-runtime/src/test/java/it/unimib/datai/nanofaas/controlplane/capacity/FunctionCapacityRegistryTest.java` | `af9a0d312407a0c0238cf59449f5c7b37fdf5bc2ea7de380f7b4640fbdfe56fd` | generation/lease/listener/delete-recreate |
| `platform/libs/execution-runtime/src/test/java/it/unimib/datai/nanofaas/controlplane/capacity/InvocationCapacityTest.java` | `050f2422230012db6932ab6176d685a326cf54aa5063122e5a9ea4306045ab81` | execution/input admission transitions |
| `platform/libs/execution-runtime/src/test/java/it/unimib/datai/nanofaas/controlplane/capacity/ResourceQuotaTest.java` | `65c70a1f9a8e775ffe3927dbe1caf29096086098f624254d0da6e6ee56ef91b8` | global/per-function/per-generation quota |
| `platform/libs/execution-runtime/src/test/java/it/unimib/datai/nanofaas/controlplane/capacity/ResourceQuotaRuntimeLimitsTest.java` | `be865034fcf6142e9feae0568797fe23fada92aff5910e14c961dbc071b07070` | runtime limit updates |
| `platform/libs/execution-runtime/src/test/java/it/unimib/datai/nanofaas/controlplane/capacity/WaiterCapacityTest.java` | `e2fd109ea82dc988f2784aafcd2cea777196d7869a65142284013078ce4fa18b` | waiter quota |
| `platform/libs/execution-runtime/src/test/java/it/unimib/datai/nanofaas/execution/admission/SyncQueueAdmissionControllerTest.java` | `85ab3efe604477d144f632460165fdd61c0535acfb037cbaecd7bb74e9b23387` | depth/est-wait/sub-second |
| `platform/libs/execution-runtime/src/test/java/it/unimib/datai/nanofaas/execution/admission/WaitEstimatorTest.java` | `b9797c8737ae10278b98b29dca38b12d8d0baea8a59bf54454812e12e6c33b04` | estimator windows/fallback |
| `platform/libs/execution-runtime/src/test/java/it/unimib/datai/nanofaas/execution/admission/WaitEstimatorRetentionTest.java` | `045c40d7d28af84f15ef5394d56463d6d61f5fa0eb951dd4df734a14915555e6` | estimator state retention |
| `platform/libs/execution-runtime/src/testFixtures/java/it/unimib/datai/nanofaas/controlplane/execution/ManualScheduler.java` | `7c9945ca3f0dec88ce3a6ec133ebffc9e7a93af8d80e39101e5187c9e20d9302` | manual scheduler fixture |
| `platform/libs/execution-runtime/src/testFixtures/java/it/unimib/datai/nanofaas/execution/AttemptFixtures.java` | `889e56f0aaca99832518691d76cbf222cc90f6727724284eb126118bb25fff69` | attempt coordinator fixture |

## Tests: modules

| Path | SHA-256 | Role |
|---|---|---|
| `platform/modules/async-queue/src/test/java/it/unimib/datai/nanofaas/modules/asyncqueue/AsyncQueueConfigurationTest.java` | `00405a0055236df3fe79066e1a4cac81c6a2e7351f796183367d6906cd2f01ca` | generation listener/removal/admission race/metrics drain |
| `platform/modules/async-queue/src/test/java/it/unimib/datai/nanofaas/modules/asyncqueue/AsyncQueueContextTest.java` | `d5648b659521b7ecaf507624b7d18b369588df7ab33073ef2553eb9d72bf9620` | publishes workload contracts |
| `platform/modules/async-queue/src/test/java/it/unimib/datai/nanofaas/modules/asyncqueue/PerFunctionSchedulingStrategyTest.java` | `e39734620a204594def1390a57df89f165f4fcc0a4da21fb173446fb5ad4a4d4` | per-function batch 2/blocked/delayed |
| `platform/modules/async-queue/src/test/java/it/unimib/datai/nanofaas/modules/asyncqueue/architecture/LifecyclePortsTest.java` | `d2ea3b83b5f4e7168df4aea9f8b09e5745f9b72196335e6c3ee3883cf5558308` | module lifecycle ports |
| `platform/modules/async-queue/src/test/java/it/unimib/datai/nanofaas/modules/asyncqueue/architecture/ArchitectureTest.java` | `ccfc86eab1c8dc07d02d3e381005552085eb4d13dbc797dbd8cd62e6d67734fd` | module architecture |
| `platform/modules/sync-queue/src/test/java/it/unimib/datai/nanofaas/modules/syncqueue/SharedQueueSchedulingStrategyTest.java` | `e46670436c6fb9ce288d13aa3a4b28f81822039e00b7fc1c54738007f8d5b96e` | shared global FIFO/blocked-head bypass/no rotation |
| `platform/modules/sync-queue/src/test/java/it/unimib/datai/nanofaas/modules/syncqueue/SyncQueueContextTest.java` | `4f597e41c554ac402a061b4ccd3aef8794c4c745da90b917a3ae539b7bb6fbf1` | sync module context |
| `platform/modules/sync-queue/src/test/java/it/unimib/datai/nanofaas/modules/syncqueue/SyncQueueEstimatorMaintenanceTest.java` | `371da85c069be5254f0c6635ffa94147df88f0d26762ff4689c2912e16622060` | estimator maintenance bean |
| `platform/modules/sync-queue/src/test/java/it/unimib/datai/nanofaas/modules/syncqueue/SyncQueueRuntimeActivationRegressionTest.java` | `16f9ef74b541b0764f9cb5523d1fac50faa9fd9d158161b9670c58e7121c0bd7` | runtime enable dispatches without restart |
| `platform/modules/sync-queue/src/test/java/it/unimib/datai/nanofaas/modules/syncqueue/SyncQueueRuntimeConfigAutoConfigurationTest.java` | `775f2b4f5aab3603fd235425421245101b65d5b13c108edbfb4d4adea70ad453` | runtime-config namespace/atomic snapshot |
| `platform/modules/sync-queue/src/test/java/it/unimib/datai/nanofaas/modules/syncqueue/SyncQueueRuntimeLifecycleTest.java` | `ae5088e7ad1b8ad08a903db5789c529365031d56f13bd2c7fc05232d7e00fa39` | disable drains admitted work; retries not abandoned |
| `platform/modules/sync-queue/src/test/java/it/unimib/datai/nanofaas/modules/syncqueue/config/SyncQueuePropertiesTest.java` | `aa4c6d6c955b06ea0200406b59960e5305045362eebdccda13392691034d6bb7` | sync property binding |
| `platform/modules/sync-queue/src/test/java/it/unimib/datai/nanofaas/modules/syncqueue/sync/SyncQueueMetricsTest.java` | `d495e2ccdb60c82cd6d2028b7d496c89d5621706f2e47d6185104eace1492baf` | sync metric lifecycle |
| `platform/modules/sync-queue/src/test/java/it/unimib/datai/nanofaas/modules/syncqueue/architecture/LifecyclePortsTest.java` | `6a72b073c8ada0bcbb603f3f3cb50ebe09d61b36728b32ae936808b4f451f49d` | module lifecycle ports |
| `platform/modules/sync-queue/src/test/java/it/unimib/datai/nanofaas/modules/syncqueue/architecture/ArchitectureTest.java` | `3353c836191bfa7df8a28f09b636fa30aec1fc5fc5190425d5d428b0f3ed2783` | module architecture |
| `platform/modules/runtime-config/src/test/java/it/unimib/datai/nanofaas/modules/runtimeconfig/SchedulerRuntimeConfigIntegrationTest.java` | `1be6e2369d34716dd3da6d6a6a60e3615832eda735f680b7c1f3b5808b23b31c` | scheduler namespace switch integration |

## Rust anchors (baseline, no hashes required for this Java inventory)

Accepted Rust entry gate `6407e4a`; source-inspection baseline `7358420`. Existing files
that M3 will extend or preserve:

- `crates/control-plane/src/invocation.rs` — direct coordinator, `InputReferences`,
  `ExecutionOwnership`, terminal publication, retry/direct scheduler.
- `crates/control-plane/src/state.rs` — `AppState`, delivery cache, background sweep,
  shutdown.
- `crates/control-plane/src/api.rs` — ingress/rate gate, `:invoke`, unconditional `:enqueue`
  501, execution status.
- `crates/control-plane/src/config.rs` — existing admission/retention/retry limits.
- `crates/control-plane/src/startup_input.rs` — 27-key mapping and unsupported diagnostics.
- `crates/control-plane/src/registry.rs` — per-function generation, `DispatchSpec`.
- `crates/control-plane/src/retry.rs` — `RetryBackoff` direct policy.
- `crates/control-plane/src/lib.rs`, `build.rs`, `Cargo.toml` — feature gating and OpenAPI
  composition (only `build-metadata` implemented).
- `tools/xtask/src/modules.rs` — exact descriptor validation; no change required for M3 descriptor
  rules.

The Rust files are deliberately not hashed here: they are the baseline under active
implementation, not the pinned oracle. The Java hashes are the source authority for the port.

## Root-executed index oracle

The root executed 18 real index cases against the pinned seven Java classes, not a proposed
oracle. Preserve and use these artifacts; do not overwrite them:

- `tools/java-oracles/SchedulingIndexProbe.java`
- `tools/java-oracles/scheduling-index-results.tsv`
- `tools/java-oracles/scheduling-index-provenance.json` (baseline commit, JDK, seven source
  hashes, generator/output hashes)
- `tools/java-oracles/README.md` scheduling-index section
- `tools/java-oracles/SchedulingIndexReviewProbe.java`
- `tools/java-oracles/scheduling-index-review-results.tsv`
- `tools/java-oracles/scheduling-index-review-provenance.json` (8 additional edge cases)

The oracles are index-only: they are not engine or HTTP proof. The Rust M3-1 tests compare all
18 primary rows and all 8 review rows programmatically.
