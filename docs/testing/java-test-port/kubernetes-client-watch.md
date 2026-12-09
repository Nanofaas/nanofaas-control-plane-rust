# Provider Kubernetes, client e watcher EndpointSlice

Questa scheda copre 19 metodi del provider Kubernetes. Le prove Rust del
watcher usano API HTTP su loopback. Il client gestisce autenticazione e
trasporto, il watcher possiede la vista EndpointSlice, il provider
possiede i pool e il catalogo possiede la registrazione della funzione.

| Metodo Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `EndpointSliceWatcherTest.readyBackendsFollowEndpointConditions` | L'eleggibilità segue le condizioni degli endpoint | Equivalente in `projection_filters_ready_and_terminating_and_ignores_serving` e `update_replaces_the_ready_backends`. |
| `EndpointSliceWatcherTest.backendsOfAServiceAreMergedAcrossSlices` | Gli indirizzi di più slice dello stesso servizio sono aggregati | Equivalente in `paginated_initial_list_publishes_complete_sorted_union`, che verifica anche ordinamento e deduplicazione. |
| `EndpointSliceWatcherTest.ipv6AddressesAreBracketed` | IPv6 è formattato correttamente per HTTP | Equivalente in `projection_brackets_only_exact_ipv6_and_ignores_ports`. |
| `EndpointSliceWatcherTest.changesAreReportedByServiceName` | Il callback riceve il nome del servizio | Equivalente in `apply_updates_the_store_and_reports_the_service` e `service_label_change_notifies_old_then_new`. |
| `EndpointSliceWatcherTest.deletingTheLastSliceLeavesNoBackends` | L'ultima cancellazione svuota gli endpoint | Equivalente in `delete_of_the_last_slice_leaves_no_backends`. |
| `EndpointSliceWatcherTest.slicesOfAnotherServiceWithACommonPrefixAreIgnored` | La selezione per servizio usa la chiave esatta | Portato in `paginated_initial_list_publishes_complete_sorted_union`. La seconda pagina contiene sia una slice di `svc` sia una di `svc-extra`. Le due liste di backend sono distinte e ciascuna è verificata. |
| `EndpointSliceWatcherRecoveryTest.aWatchClosedAndFailingAfterStartIsRecovered` | Dopo EOF e un errore 403 in-band, il watcher torna a pubblicare aggiornamenti | Portato in `clean_eof_then_in_band_forbidden_recovers_on_the_same_observer`. Tre watch sullo stesso osservatore ripartono dalle versioni 1, 2 e 2. La vista intermedia arriva prima dell’evento dell’ultimo watch, senza relist o notifiche duplicate. |
| `KubernetesClientConfigTest.kubernetesClient_usesTheJdkHttpClient` | L'implementazione Fabric8 usa il trasporto HTTP JDK | Specifico Java. Le prove Rust sul client e sul watcher esercitano il trasporto nativo contro le fixture HTTP. |
| `KubernetesClientConfigTest.inCluster_takesTheNamespaceFromTheServiceAccount` | Il fallback in-cluster carica il namespace del ServiceAccount | Equivalente per composizione in `missing_empty_and_directory_kubeconfigs_fall_back_to_service_account` e `provider_namespace_is_independent_and_preserves_raw_values`. |
| `KubernetesClientConfigTest.inCluster_refusesAnApiServerTheServiceAccountCaDidNotCertify` | La CA del ServiceAccount limita il trust del client configurato | Equivalente per composizione in `valid_service_account_ca_contains_only_supplied_roots` e `loaded_kubeconfig_untrusted_ca_fails`. La seconda prova esercita il rifiuto TLS con kubeconfig. |
| `KubernetesClientConfigTest.inCluster_presentsTheRotatedTokenOnceTheOldOneIsRefused` | Dopo 401 la richiesta riparte con il token aggiornato | Equivalente in `management_client_401_refresh_then_lifecycle` e `management_second_401_stops_after_one_refresh`. |
| `Fabric8RuntimeHintsBranchTest.findClassesInPackage_collectsFromDirectoryAndSkipsMetadataClasses` | Lo scan JVM seleziona le classi di istanziazione | Specifico di Native Image e del classloader Java. Il port Rust usa tipi compilati. |
| `Fabric8RuntimeHintsBranchTest.registerTypeHint_handlesInterfaceAndMissingClassSafely` | Il binder JVM gestisce interfacce e tipi opzionali | Specifico di Native Image. |
| `Fabric8RuntimeHintsTest.registerHints_registersEndpointSliceTypes` | I tipi EndpointSlice sono raggiungibili dal binder | Specifico di Native Image. Il decode Rust è esercitato dai test del watcher HTTP. |
| `Fabric8RuntimeHintsTest.registerHints_leavesOutTheModelBuildersAndFluents` | Il binder esclude i builder Fabric8 | Specifico di Native Image. |
| `Fabric8RuntimeHintsTest.registerHints_registersCoreFabric8Types` | I tipi Fabric8 principali sono raggiungibili dal binder | Specifico di Native Image. Le risorse del provider Rust sono coperte dai test del client nativo. |
| `Fabric8RuntimeHintsTest.registerHints_whenClassloaderEnumerationFails_keepsBaseHints` | Il fallback del classloader mantiene gli hint base | Specifico di Native Image. |
| `KubernetesManagedDeploymentProviderCloseTest.closingStopsDispatchForEveryFunction` | La chiusura del provider chiude tutti i pool e l'osservatore | Portato in `outstanding_lease_release_after_shutdown_is_safe_and_repeated_shutdown_is_idempotent`. Due funzioni hanno un lease ciascuna prima di shutdown. Dopo, entrambi i pool respingono nuovi lease e i lease preesistenti non possono fare dispatch. |
| `AdapterRuleCoverageTest.everySupportedScalingMetricHasAnAdapterRule` | Ogni metrica HPA standard corrisponde a un alias dell'adapter | Equivalente per composizione con il chart Java fissato. Il confronto esatto dei manifest Rust esercita la riga `hpa-min2-mixed`. Il comando qui sotto incrocia i nomi di quella riga con i valori del chart. |

## Riproduzione Rust

```sh
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features k8s-deployment-provider --lib kubernetes_endpointslice_watch
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features k8s-deployment-provider --lib outstanding_lease_release_after_shutdown
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features k8s-deployment-provider --lib matches_all_published_resource_builder_rows
python3 - ../nanofaas <<'PY'
import json
import re
import subprocess
import sys
from pathlib import Path

chart = subprocess.check_output([
    "git", "-C", sys.argv[1], "show",
    "723b29faa5a41e9880553944f253352cd9172441:deploy/helm/nanofaas/values.yaml",
], text=True)
rows = Path("tools/java-oracles/k8s-resource-builders/results.jsonl")
row = next(row for row in map(json.loads, rows.read_text().splitlines())
           if row["id"] == "hpa-min2-mixed")
metrics = row["output"]["hpa"]["spec"]["metrics"]
standard = {m["external"]["metric"]["name"] for m in metrics
            if m["type"] == "External"
            and not m["external"]["metric"]["name"].startswith("nanofaas_custom_")}
aliases = set(re.findall(r"^\s*as:\s+(\w+)\s*$", chart, re.M))
assert len(standard) == 3, standard
assert standard <= aliases, sorted(standard - aliases)
PY
```

Il controllo del chart verifica gli alias dichiarati. Le prove con un adapter
in esecuzione appartengono al perimetro di distribuzione.
