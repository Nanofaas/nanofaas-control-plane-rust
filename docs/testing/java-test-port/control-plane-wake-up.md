# Riattivazione delle repliche dal percorso di invocazione

La scheda copre 41 metodi Java del pacchetto service, con 49 invocazioni
locali. Le prove Rust col prefisso `binary_kubernetes_` avviano il binario
con API Kubernetes e runtime funzione simulati su loopback. Il catalogo
possiede generazioni e transizioni di scala. Il provider osserva la
readiness e l'invocazione possiede la propria deadline. I test su
coordinatore, cancellazione e contatori non implicano che Rust abbia
gli stessi executor o timer condivisi della JVM.

| Caso Java · `DeploymentWakeUpGateTest` | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `registryObjectAndGenerationAreCapturedAtomicallyBeforeWakeUpPublication` | Un record rimosso non può usare la generazione della sostituzione per scalare | Equivalente per esito · `binary_kubernetes_a_removed_wake_up_cannot_scale_a_cold_replacement` rilascia il GET della vecchia generazione dopo aver registrato la sostituzione a zero. Il vecchio chiamante riceve `DEPLOYMENT_WAKE_UP_TARGET_UNAVAILABLE` e la sostituzione resta a zero su disco. Solo un’invocazione della sostituzione produce il PUT a uno e il dispatch. Java sospende il lookup del registro; Rust legge specifica e generazione sotto lo stesso lock, poi la prova sospende il GET del provider. |
| `ownerPublicationIsAtomicWithRemovalAndClose` | Ritiro o shutdown impediscono di pubblicare un nuovo owner | Portato per le garanzie di lifecycle Rust · `wake_up_waiters_are_counted_by_generation_and_cannot_debit_a_replacement` esercita entrambi gli ordini tra pubblicazione e ritiro. Una generazione ritirata non pubblica un nuovo waiter e un waiter vecchio non modifica i contatori della sostituzione. `binary_kubernetes_shutdown_closes_a_held_readiness_probe` verifica che il processo chiuda il probe e non esegua il dispatch dopo SIGTERM. Rust possiede il timer nella future del chiamante e non mantiene la coda timer condivisa di Java. |
| `ensureReady_thousandsOfFreshReadyObservationsDoNotFetchOrRetainTimers` | Il percorso già pronto evita nuovi probe e timer | Portato al confine HTTP · `binary_kubernetes_warm_invocations_do_not_repeat_readiness_checks` risveglia da zero e completa 2.000 invocazioni sequenziali senza ulteriori letture del Deployment o richieste a `/scale`. I contatori di risveglio restano a zero a ogni campione. Java ispeziona direttamente anche la coda dei timer. |
| `ensureReady_oneHundredCallersShareWakeUpWithoutAShortCallerCompletingTheOwner` | Più chiamanti condividono il risveglio, con cancellazione individuale | Portato al confine HTTP · `binary_kubernetes_one_hundred_callers_share_the_held_wake_up` attende cento chiamanti, isola il 408 del primo, verifica il probe condiviso e osserva il successo dei 99 follower. La suite ordinaria include il caso. |
| `ensureReady_doesNotLowerAnExistingDesiredTargetWhileWaitingForReadiness` | Non abbassare il target esistente durante l’attesa | Portato al confine HTTP · `binary_kubernetes_wake_up_preserves_a_higher_provider_target` parte con catalogo a zero e Kubernetes a dieci. Invia la richiesta dopo il probe positivo, con zero PUT e intento persistito a zero. La variante con target remoto che torna a zero verifica il timeout e la nuova invocazione che può alzarlo. |
| `ensureReady_asyncReadFailureRemovesItsTimeoutTask` | Errore di lettura elimina l'attesa e libera la protezione | Equivalente al confine pubblico · `binary_kubernetes_fails_the_first_read_without_a_ready_observation` controlla errore immediato, contatori a zero e secondo tentativo riuscito |
| `removalAndShutdownCancelPendingWakeUpsAndTheirTimers` | Rimozione e chiusura ritirano gli owner in attesa | Portato al confine pubblico · `binary_kubernetes_delete_cancels_the_waiter_before_replacement` osserva l’errore del chiamante e la chiusura del socket Kubernetes prima di registrare una sostituzione, senza fornire risposta al GET. I contatori arrivano a zero prima che una nuova invocazione possa procedere. `binary_kubernetes_shutdown_closes_a_held_readiness_probe` verifica chiusura del socket e assenza di dispatch dopo SIGTERM. La cancellazione rilascia la future che possiede attesa e scadenza. |
| `synchronousSubmissionFailureAndContextCloseDrainOwnersBeforeLateWork` | Rifiuto e chiusura lasciano nessun owner che possa pubblicare | Specifico dell'executor Java per il rifiuto sincrono. Rust usa un catalogo con ammissione limitata e owner che attendono le proprie mutazioni; la prova di shutdown del catalogo ne copre solo un lato |
| `configuredSchedulerRemovesCancelledTasksAndDropsDelayedWorkOnShutdown` | Rimuovere timer cancellati e lavoro ritardato in chiusura | Specifico Java per la policy dell'executor. Le prove Rust di scadenza verificano cancellazione e contatori, senza ispezionare un esecutore JVM |
| `properties_defaultAndRejectNonPositiveDurations` | Default e rifiuto dei valori non positivi | Equivalente · `wake_up_durations_accept_the_java_property_names` controlla default, valori non positivi e overflow |
| `ensureReady_routesObservationStateAndAgeThroughTheDeclaredPolicy` | L'età e lo stato determinano se riusare evidenza | Equivalente per composizione · `readiness_refetches_at_freshness_boundary_and_expires_fallback` verifica il riuso della lettura fresca senza GET e il nuovo GET alla scadenza. `failed_refresh_uses_previous_ready_status_until_successful_negative_observation` verifica l’errore di lettura e l’invalidazione dopo un esito negativo. Rust prevede un fallback positivo limitato a 20 s dopo un GET fallito. |
| `freshReadyObservationCannotBypassAConcurrentFunctionDetach` | Una lettura positiva non supera il fence di rimozione | Equivalente per esito · `binary_kubernetes_a_removed_wake_up_cannot_scale_a_cold_replacement` libera la risposta positiva della generazione rimossa dopo che il vecchio chiamante ha già ricevuto l’errore. Soltanto la nuova generazione scala e raggiunge il backend. Java controlla una precedente osservazione positiva in cache. |
| `removeAndReregisterFenceTheOldGenerationAndAllowOnlyTheReplacementToComplete` | Solo la generazione nuova può procedere | Portato al confine HTTP · la sostituzione con lo stesso nome completa l’invocazione prima che il server Kubernetes rilasci la vecchia lettura. Dopo il rilascio, il vecchio chiamante riceve `DEPLOYMENT_WAKE_UP_FAILED`, nessun PUT a `/scale` viene inviato e il catalogo conserva solo la sostituzione. |
| `absoluteTimeoutDrainsTheOwnerBeforeLateWorkCanPublish` | Il lavoro tardivo non ripubblica un esito dopo la scadenza | Equivalente per esito · `binary_kubernetes_late_scale_completion_keeps_the_wake_up_timeout` fa scadere il chiamante con un PUT già ricevuto dal provider. La mutazione può completarsi, ma il timeout archiviato resta invariato e soltanto l’invocazione successiva raggiunge il backend, senza un nuovo PUT. La prova della prima lettura verifica anche la chiusura del GET alla scadenza. Java sospende il lavoro prima di qualunque I/O e ispeziona la coda timer. |
| `pollThatExecutesBeforeScheduleReturnsCannotCancelItsSuccessorPublication` | Callback anticipata non cancella la pubblicazione successiva | Specifico della coppia task/future Java. Rust attende la pausa nel proprio loop, in sequenza |
| `zeroTargetWithLingeringReadyPodsMustWakeBeforeDispatch` | Endpoint già presente non basta a target zero | Equivalente · la prova binaria readiness parte da EndpointSlice con pod ready a target zero e non contatta il runtime prima di un GET Deployment corrente |
| `ensureReady_scalesEligibleZeroReplicaDeploymentToOneAndWaitsForReadiness` | Scala a uno e attende una replica effettiva | Equivalente · `binary_kubernetes_wake_up_fences_later_invocations_until_current_readiness` verifica target del singolo PUT e invocazioni solo dopo readiness |
| `ensureReady_releasesScaleDownProtectionAfterReadinessCompletes` | Rilasciare la protezione quando termina il wake | Equivalente · la prova binaria readiness controlla i tre contatori a zero dopo gli esiti |
| `ensureReady_doesNotScaleAnAlreadyReadyEligibleDeployment` | Prontezza già disponibile evita una scrittura | Equivalente per target positivo · `autoscaler_fences_wake_up_and_scale_to_zero_against_live_work` non invia nuovo lavoro provider quando il target manuale è pronto |
| `ensureReady_removesCompletedWakeUpSoALaterScaleToZeroCanWakeAgain` | Una seconda transizione da zero scala di nuovo e attende readiness | Equivalente · `binary_kubernetes_scale_zero_round_trip` verifica la sequenza PUT 1 → 0 → 1 e il secondo dispatch dopo readiness; il test usa la finestra reale di inattività |
| `ensureReady_coalescesConcurrentWakeUpsForTheSameFunction` | Concorrenza produce un solo scale-up e una sola osservazione condivisa | Equivalente al confine pubblico · la prova binaria readiness controlla un PUT, un GET condiviso e due POST al runtime |
| `ensureReady_timesOutDistinctlyWhenNoReplicaBecomesReady` | Scadenza esplicita, senza dispatch | Equivalente · `binary_kubernetes_wake_up_uses_the_configured_deadline` controlla `DEPLOYMENT_WAKE_UP_TIMEOUT` |
| `ensureReady_timesOutWithinTheWakeUpBudgetWhenPollIntervalIsLonger` | Il budget prevale su un intervallo di poll maggiore | Portato · `binary_kubernetes_wake_up_times_out_before_a_long_poll_interval` osserva il GET dopo il PUT, errore di timeout e zero POST prima di poter attendere un intero intervallo |
| `ensureReady_timeoutDoesNotDependOnTheSharedCompletableFutureDelayScheduler` | La scadenza non dipende dal timer globale della JVM | Specifico Java per interferenza con CompletableFuture. Le prove Rust di scadenza verificano il timeout al confine HTTP |
| `ensureReady_pollsIndependentlyOfTheSharedCompletableFutureDelayScheduler` | Il poll non dipende dal timer globale della JVM | Specifico Java. La prova binaria readiness osserva il poll dopo il PUT e durante una risposta stale |
| `ensureReady_timesOutWhileTheFirstProviderStatusCallIsBlocked` | La deadline interrompe il primo GET senza iniziare lo scale-up | Portato · `binary_kubernetes_wake_up_times_out_during_its_first_provider_read` verifica ricezione di un solo GET, chiusura della connessione e zero PUT o POST |
| `ensureReady_failsWhenTheDeploymentTargetIsMissing` | Rifiutare una funzione gestita priva di target | Equivalente per composizione · `binary_kubernetes_skips_wake_up_after_removal_before_first_readiness` osserva 404 per target assente, zero richieste al provider e zero dispatch. `binary_kubernetes_a_removed_wake_up_cannot_scale_a_cold_replacement` verifica l’errore `DEPLOYMENT_WAKE_UP_TARGET_UNAVAILABLE` quando la generazione già acquisita è ritirata. |
| `ensureReady_failsWhenARegisteredDeploymentHasNoBackend` | Il wake non può usare un record senza backend | Portato al confine del catalogo · `restored_deployments_without_a_backend_never_enter_managed_dispatch` ripristina deployment a zero con backend omesso, null, vuoto o spazio. Invocazione e lettura delle repliche restituiscono 409 `FUNCTION_APPLICATION_PENDING`, con catalogo intatto e zero richieste Kubernetes. |
| `ensureReady_propagatesReplicaScaleFailure` | L'errore del PUT emerge al chiamante e libera l'attesa | Portato al confine HTTP · `binary_kubernetes_wake_up_recovers_after_a_scale_write_failure` fa fallire con 403 l’unico PUT a una replica. Rust espone `DEPLOYMENT_WAKE_UP_FAILED` con `DEPLOYMENT_WAKE_UP_TARGET_UNAVAILABLE`, senza invocare la funzione e con i contatori di risveglio a zero. La richiesta successiva scala e raggiunge il backend una sola volta. Java verifica la causa dell’eccezione nel coordinatore. |
| `ensureReady_propagatesReplicaStatusFailure` | Un errore iniziale del provider emerge come errore di readiness | Equivalente · `binary_kubernetes_fails_the_first_read_without_a_ready_observation` copre l'errore iniziale sia a target positivo appena registrato, sia prima dello scale-up da zero |
| `ensureReady_isNoOpForIneligibleFunctions` | LOCAL, EXTERNAL, HPA e INTERNAL con minimo uno non passano dal coordinatore di wake-up | Portato al confine del provider · `ineligible_invocations_skip_kubernetes_wake_up` verifica i quattro casi nello stesso processo. Il primo dispatch di INTERNAL nel profilo Kubernetes verifica la readiness iniziale con un GET Deployment. A caldo HPA senza replica restituisce il 503 previsto, mentre LOCAL, EXTERNAL e INTERNAL completano. I quattro casi a caldo producono zero nuove richieste Kubernetes. `binary_kubernetes_skips_wake_up_for_unmanaged_functions` conserva la prova dal binario per LOCAL ed EXTERNAL. |
| `ensureReady_holdsAFreshlyRegisteredDeploymentUntilItsFirstReadiness` | Non instradare un deployment appena pubblicato su pod non pronto | Portato al confine HTTP · `binary_kubernetes_holds_an_always_on_deployment_until_first_readiness` registra una replica con INTERNAL e HPA. L’EndpointSlice annuncia già il pod, ma un GET del Deployment con zero ready sospende la richiesta. Il secondo GET conferma la prontezza e sblocca il dispatch. Due letture del Deployment, zero richieste a `/scale`. |
| `ensureReady_stopsHoldingAGenerationOnceItHasBeenReady` | La readiness chiude l'attesa della generazione | Portato al confine HTTP · la prova di prima readiness ripete l’invocazione sullo stesso Deployment. Il backend risponde senza altre letture del Deployment e i contatori di risveglio restano a zero. |
| `ensureReady_doesNotHoldARemovedRegistration` | Un record rimosso non rimane trattenuto | Portato al confine HTTP · `binary_kubernetes_skips_wake_up_after_removal_before_first_readiness` registra e rimuove un Deployment ancora non pronto, verifica la cancellazione Kubernetes e invoca dopo il 204. La route restituisce 404 vuoto prima del gate, senza nuovi I/O Kubernetes, dispatch o waiter. Java chiama direttamente il gate dopo la rimozione. |
| `ensureReady_neverHoldsARegisteredExternalFunction` | EXTERNAL invoca l'endpoint senza passare dal wake | Portato al confine HTTP · la prova dei profili non gestiti registra EXTERNAL con Kubernetes abilitato. Una invocazione produce un POST diretto alla funzione, zero I/O Kubernetes e zero contatori di risveglio. |

| Caso Java | Obiettivo | Stato ed evidenza Rust |
| --- | --- | --- |
| `DeploymentWakeUpResilienceTest.aRunningFunctionIsServedOnItsLastReadyReadingWhenOneProviderReadFails` | Una mancata lettura transitoria conserva l'ultima readiness valida | Equivalente al confine provider · `failed_refresh_uses_previous_ready_status_until_successful_negative_observation` differenzia errore e readiness negativa confermata |
| `DeploymentWakeUpResilienceTest.aPollThatFailsOnceDuringAWakeUpIsRetriedUntilTheDeadline` | Un errore di poll dopo il primo controllo lascia riprovare | Portato · `binary_kubernetes_wake_up_fences_later_invocations_until_current_readiness` inietta un 403 dopo il PUT, osserva un nuovo GET e verifica che due invocazioni condividano il risultato positivo senza riscalare |
| `DeploymentWakeUpResilienceTest.aCallerThatJoinsLateWaitsItsOwnBudgetAndKeepsTheFunctionProtected` | Il nuovo chiamante conserva deadline e protezione dopo la scadenza del primo | Equivalente · `binary_kubernetes_wake_up_uses_the_configured_deadline` osserva timeout del primo, protezione del successivo e dispatch riuscito soltanto per il secondo |
| `UnavailableFunctionWakeUpVisibilityTest.wakeUpCannotUseUnavailableRecordAfterDeleteRetryRollback` | Un record in recupero dopo DELETE fallita non diventa invocabile | Portato · `failed_rollback_reconcile_keeps_managed_record_hidden` verifica HTTP 409 e assenza di chiamate al provider dopo una cancellazione con errore di salvataggio e riconciliazione, e durante il successivo tentativo di pulizia |
| `WakeUpScaleRaceTest.aWakeUpDoesNotLowerATargetRaisedAfterItsReading` | La decisione di scale-up rilegge il target registrato prima di scrivere | Portato per esito · `binary_kubernetes_wake_up_keeps_a_concurrent_replica_target` trattiene la risposta iniziale a zero e completa la scrittura manuale a tre. Dopo il rilascio, l’invocazione riesce, il catalogo resta a tre e l’unico PUT al provider è quello manuale. Java sospende il risveglio sul lock dopo aver letto zero. |
| `WakeUpScaleRaceTest.scaleUpToRaisesAZeroTargetAndNeverLowersAHigherOne` | Scala a uno solo se serve e preserva un target maggiore | Equivalente per composizione · le prove binarie readiness e round trip coprono il target zero e `autoscaler_fences_wake_up_and_scale_to_zero_against_live_work` quello maggiore |

## Riproduzione

```sh
./gradlew --offline -PjavaVersion=25 :control-plane:test \
  --tests '*DeploymentWakeUpGateTest' --tests '*DeploymentWakeUpResilienceTest' \
  --tests '*WakeUpScaleRaceTest' --tests '*UnavailableFunctionWakeUpVisibilityTest'

cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features k8s-deployment-provider,autoscaler,sync-queue \
  --test catalog_restart binary_kubernetes_

cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features k8s-deployment-provider,autoscaler,sync-queue \
  --test catalog_restart binary_kubernetes_scale_zero_round_trip -- --ignored
```

Il round trip usa la finestra di inattività di produzione di 60 secondi.
I pod simulati ascoltano sulla porta 8080, come i runtime reali. Su Linux
usano indirizzi distinti della rete di loopback. Su macOS, quando gli altri
indirizzi non sono disponibili, i test si alternano su `127.0.0.1:8080`.
Lasciare libera questa porta prima di avviare la suite. La prenotazione del
socket attende fino a 120 secondi e precede la misura delle scadenze di wake-up.

Eseguire in sequenza le build con provider diversi se condividono la stessa
directory Cargo. Ogni avvio del processo figlio usa il binario presente in
quella directory.

### Raffica durante la readiness

```sh
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features k8s-deployment-provider,autoscaler,sync-queue \
  --test catalog_restart binary_kubernetes_one_hundred_callers_share_the_held_wake_up
```

Il test configura DIRECT, concorrenza 100 e una funzione inizialmente a
zero. La prima invocazione avvia lo scale-up con un budget di attesa HTTP
di 5 s. Mentre il provider trattiene il GET conclusivo della scrittura,
arrivano 99 richieste. La prima riceve 408 e le altre restano in attesa.
Dopo quel GET, la fixture blocca separatamente il probe di readiness.
Il runtime riceve i POST solo dopo la risposta del probe. Si osservano
un PUT a uno e tre GET del Deployment, rispettivamente la lettura
iniziale, il readback della scrittura e il probe condiviso.

I chiamanti già ammessi possono aspettare un permesso del catalogo entro
la stessa scadenza del risveglio. Il catalogo controlla la scadenza,
rilegge generazione e transizione dopo l’attesa e inoltra un comando
solo se serve ancora. Il worker serializzato conserva il controllo
prima della scrittura. L’attesa del permesso vive nella future
dell’invocazione e il limite dei task di mutazione resta otto.
Le altre mutazioni conservano il rifiuto immediato in saturazione.
Lo shutdown mantiene il drain dei permessi dei worker già accettati.

### Target più alto osservato soltanto su Kubernetes

```sh
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features k8s-deployment-provider,autoscaler,sync-queue \
  --test catalog_restart -- binary_kubernetes_wake_up_preserves_a_higher_provider_target \
  binary_kubernetes_wake_up_requires_a_new_attempt_after_remote_target_falls_to_zero
```

La funzione si registra a zero. Il primo GET del Deployment riporta
target dieci e nessuna replica pronta. Quando l’osservazione positiva
riguarda ancora la stessa generazione e lo stesso stato del catalogo,
il dispatch aspetta la readiness con il probe del provider. Conserva
l’intento persistito a zero e invia zero PUT a `/scale`. La prova
sospende il successivo GET e verifica che al runtime arrivi un solo
POST, dopo la readiness.

Se il successivo GET riporta di nuovo zero, il primo tentativo termina
con `DEPLOYMENT_WAKE_UP_TIMEOUT`. Una nuova invocazione osserva quel
target a zero e può inviare l’unico PUT a uno. La prova concorrente
verifica inoltre che la scrittura manuale a tre effettuata tramite
l’API NanoFaaS prevalga e resti nel catalogo.
