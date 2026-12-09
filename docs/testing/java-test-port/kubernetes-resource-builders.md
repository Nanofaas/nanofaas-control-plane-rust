# Provider Kubernetes, generazione dei manifest

La scheda copre 30 metodi del builder e nove del traduttore HPA.
I riferimenti alle righe del
[corpus Java dei manifest](../../../tools/java-oracles/k8s-resource-builders/results.jsonl)
sono esercitati da `matches_all_published_resource_builder_rows`, che
ricostruisce gli input e confronta le risorse Rust serializzate con
tutti i 59 risultati. Queste prove esercitano il builder a monte della
registrazione HTTP e dell’invio all’API Kubernetes.

| Metodo Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `KubernetesDeploymentBuilderTest.buildDeployment_correctMetadata` | Nome del Deployment e label app/function | Equivalente · `hpa-internal`. |
| `KubernetesDeploymentBuilderTest.buildDeployment_usesMinReplicasFromScalingConfig` | Il floor INTERNAL positivo determina le repliche iniziali | Portato · `deployment_and_service_preserve_name_and_internal_floor` verifica il floor a 3. |
| `KubernetesDeploymentBuilderTest.buildDeployment_startsAtOneWhenHpaScalesToZero` | Con floor HPA zero il Deployment parte comunque da uno | Equivalente · `hpa-min0`. |
| `KubernetesDeploymentBuilderTest.buildDeployment_keepsZeroReplicasForInternalScaling` | Con floor INTERNAL zero il Deployment parte da zero | Equivalente · `hpa-internal`. |
| `KubernetesDeploymentBuilderTest.serviceIsHeadless` | ClusterIP None, selettore, porte e scrape del Service | Equivalente · `headless-built-service`. |
| `KubernetesDeploymentBuilderTest.buildDeployment_defaultsTo1ReplicaWhenNoScalingConfig` | Repliche iniziali a uno quando manca lo scaling | Equivalente · `hpa-null-scaling`. |
| `KubernetesDeploymentBuilderTest.buildDeployment_containsRequiredEnvVars` | Variabili di base e modalità HTTP esplicita | Equivalente · `runtime-http`. |
| `KubernetesDeploymentBuilderTest.buildDeployment_givesSdkRuntimesTheFunctionTimeout` | Il timeout della funzione viene passato all’SDK | Equivalente · `handler-timeout-default`. |
| `KubernetesDeploymentBuilderTest.buildDeployment_keepsAHandlerTimeoutTheFunctionSets` | Un valore esplicito dell’SDK ha precedenza e compare una sola volta | Equivalente · `handler-timeout-explicit-override`. |
| `KubernetesDeploymentBuilderTest.buildDeployment_leavesTheSdkDefaultWithoutAFunctionTimeout` | Timeout assente lascia l’SDK al proprio default | Equivalente · `handler-timeout-null`. |
| `KubernetesDeploymentBuilderTest.buildDeployment_filtersReservedEnvVars` | Le variabili riservate non sono sovrascritte e quelle utente vengono preservate | Equivalente · `reserved-env-filtered`. |
| `KubernetesDeploymentBuilderTest.buildDeployment_hasReadinessProbe` | Probe su /health:8080 | Equivalente · `default-deployment-service`. |
| `KubernetesDeploymentBuilderTest.buildDeployment_usesDefaultImagePullPolicy` | Il default del builder è Always | Equivalente · `imagepullpolicy-null` e `image_pull_policy_defaults_follow_java_blank`. |
| `KubernetesDeploymentBuilderTest.buildDeployment_usesConfiguredImagePullPolicy` | IfNotPresent esplicito arriva al container | Equivalente · `imagepullpolicy-explicit`. |
| `KubernetesDeploymentBuilderTest.buildDeployment_addsPrometheusScrapeAnnotations` | Le annotazioni di scrape sono nel template del Pod | Equivalente · `default-deployment-service`. |
| `KubernetesDeploymentBuilderTest.buildService_addsPrometheusScrapeAnnotations` | Le annotazioni di scrape sono sul Service | Equivalente · `default-service-shape`. |
| `KubernetesDeploymentBuilderTest.buildDeployment_setsResources` | Quantità CPU e memoria nei distinti requests e limits | Equivalente · `resources-requests-limits` e `resources-cpu-milli`. |
| `KubernetesDeploymentBuilderTest.buildService_correctStructure` | Nome, tipo ClusterIP, selettore e porta Service | Equivalente · `default-service-shape`. |
| `KubernetesDeploymentBuilderTest.buildHpa_returnsNullForNonHpaStrategy` | INTERNAL lascia lo scaling al control plane | Equivalente · `hpa-internal`. |
| `KubernetesDeploymentBuilderTest.buildHpa_returnsNullForNoneStrategy` | NONE non crea un HPA | Equivalente · `hpa-none`. |
| `KubernetesDeploymentBuilderTest.buildHpa_createsHpaForHpaStrategy` | HPA con nome, limiti e riferimento al Deployment | Equivalente · `hpa-min1` e `hpa-min2-mixed`. |
| `KubernetesDeploymentBuilderTest.buildHpa_cpuMetricTranslation` | Metrica CPU Resource con target 80 | Equivalente · `hpa-target-valid`. |
| `KubernetesDeploymentBuilderTest.buildHpa_externalMetricTranslation` | Il nome della metrica esterna e il selettore funzione passano all’HPA | Equivalente · `hpa-min2-mixed`. |
| `KubernetesDeploymentBuilderTest.buildHpa_shortensDownscaleStabilizationWhenScalingToZero` | La finestra di downscale con floor zero è di 30 s | Equivalente · `hpa-min0`. |
| `KubernetesDeploymentBuilderTest.buildHpa_leavesDefaultBehaviourWhenFloorIsNotZero` | Il floor non nullo omette il comportamento di downscale | Equivalente · `hpa-min1`. |
| `KubernetesDeploymentBuilderTest.buildHpa_returnsNullWhenScalingConfigNull` | Config assente non crea un HPA | Equivalente · `hpa-null-scaling`. |
| `KubernetesDeploymentBuilderTest.buildDeployment_containsCallbackUrlEnvVar` | Il callback configurato entra nell’ambiente del container | Equivalente · `callback-present`. |
| `KubernetesDeploymentBuilderTest.buildDeployment_setsImagePullSecrets` | Più riferimenti validi conservano l’ordine | Equivalente · `imagepull-blank-trim-duplicates`. |
| `KubernetesDeploymentBuilderTest.deploymentName_format` | Nome sintetizzato con prefisso e maiuscole preservate nel builder | Portato · `deployment_and_service_preserve_name_and_internal_floor`. |
| `KubernetesDeploymentBuilderTest.serviceName_format` | Nome sintetizzato secondo la stessa regola nel Service | Portato · `deployment_and_service_preserve_name_and_internal_floor`. |
| `KubernetesMetricsTranslatorTest.toMetricSpecs_cpuTranslation` | CPU Resource e target di tipo Utilization con valore 80 | Equivalente · `hpa-target-valid`. |
| `KubernetesMetricsTranslatorTest.toMetricSpecs_memoryTranslation` | Memoria Resource con valore 70 | Equivalente · `hpa-min1`. |
| `KubernetesMetricsTranslatorTest.toMetricSpecs_externalQueueDepthTranslation` | Metrica esterna, selettore funzione e target Value 5 | Equivalente · `hpa-min2-mixed`. |
| `KubernetesMetricsTranslatorTest.toMetricSpecs_externalRpsTranslation` | Il nome esterno per rps è nanofaas_rps | Equivalente · `hpa-min2-mixed`. |
| `KubernetesMetricsTranslatorTest.toMetricSpecs_prometheusTranslation` | Prometheus produce il nome specifico della funzione | Equivalente · `hpa-min2-mixed`. |
| `KubernetesMetricsTranslatorTest.toMetricSpecs_unknownTypeIsSkipped` | La traduzione scarta tipi sconosciuti | Equivalente · `hpa-min2-mixed` confronta l’intero array e il tipo sconosciuto è assente. |
| `KubernetesMetricsTranslatorTest.toMetricSpecs_nullMetricsReturnsEmpty` | Una lista nulla non emette metriche | Equivalente · `hpa-metrics-null`. |
| `KubernetesMetricsTranslatorTest.toMetricSpecs_multipleMetrics` | Una lista mista mantiene prima la risorsa CPU e poi la metrica esterna | Portato · `hpa_preserves_order_of_resource_and_external_metrics`. |
| `KubernetesMetricsTranslatorTest.toMetricSpecs_invalidTargetDefaultsTo50` | Il target CPU non numerico ricade a 50 | Equivalente · `hpa-target-invalid`. |

```sh
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features k8s-deployment-provider --lib kubernetes_resources
```
