# Test del tooling di build Java

I descrittori rimangono il confine comune per la selezione dei moduli.
Il port costruisce il proprio artefatto e può essere composto con Gradle
quando la ricetta include servizi e SDK Java.

| Metodo Java | Invariante | Evidenza Rust |
| --- | --- | --- |
| `RepositoryModuleDescriptorsTest.everyImmediateGradleModuleHasExactlyOneValidDescriptor` | L’insieme dei moduli ha un solo descrittore valido per ID e riferimenti risolvibili | Equivalente al confine xtask · `known_descriptor_set_has_thirteen_modules`, `unknown_and_duplicate_module_requests_are_rejected` e `strong_and_one_of_requirements_never_enable_modules_implicitly`. |
| `RepositoryModuleDescriptorsTest.deploymentProvidersHaveOneDefaultAndSymmetricConflicts` | Il preset Java seleziona un solo provider e i tre provider sono mutuamente esclusivi | Equivalente · `java_default_is_the_eight_module_reference_preset` e `providers_are_mutually_exclusive_but_zero_or_one_is_valid`. La prova CLI verifica anche il rifiuto prima della creazione dell’output. |
| `DeadCodePmdTest.aSourceSetAddedAfterTheScriptGetsAWorkingPmdTask` | I source set Java aggiunti dopo l’installazione della regola ottengono un task PMD | Specifico del tooling Java. La suite Gradle originale resta la verifica del comportamento. |
| `WarmEchoAotTest.recipeModeDecidesServiceAot` | L’AOT del servizio Java warm-echo segue la ricetta Gradle | Specifico della build del servizio Java. Le prove Gradle originali conservano la matrice delle ricette. |
| `WarmEchoAotTest.withoutRecipeTaskNamesStillDecide` | Senza una ricetta, il nome del task Java determina la scelta AOT | Specifico della build del servizio Java. La verifica resta nel test TestKit originale. |
