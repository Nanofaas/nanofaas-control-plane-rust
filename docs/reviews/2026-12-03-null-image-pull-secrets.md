# Elementi nulli in imagePullSecrets — compatibilità verificata

Il port conserva ora `imagePullSecrets` con elementi nulli attraverso registrazione,
risposta API, CLI JSON/YAML, catalogo e riavvio. La conversione in riferimenti del Pod
ignora i null, poi applica le regole Java già verificate per blank e trim. Ordine,
duplicati e stringhe originali restano nella configurazione salvata.

La modifica usa solo `Option<Vec<Option<String>>>` nei cinque campi esistenti di
protocollo, modello risolto e CLI. Nessuna dipendenza o modifica SDK. È una correzione
di compatibilità con il riferimento Java, non una nuova decisione di scostamento.

Il confronto dei builder usa ora tutti i 59 input originali senza filtrare i null
nell'adattatore del test. Si chiude quindi il gap registrato nell'incremento 3493f3e.
Il [probe supplementare Java](../../tools/java-oracles/k8s-resource-builders/README.md)
verifica anche il binding del FunctionSpec originale con KubernetesSerialization:
lista assente/null, lista vuota e lista mista. È una prova del mapper, non un test
completo Spring HTTP/validazione. L'oracolo originale e il suo hash restano invariati.

## Verifica indipendente locale

- Workspace: 899 test passati, zero falliti, tre ignorati; core isolato: 786 passati,
  zero falliti, uno ignorato. Formatter e clippy workspace/all-targets riusciti.
- Il [controllo con processi reali](../../scripts/check_image_pull_secrets_local.py)
  prima falliva nella CLI con la lista mista. Dopo la correzione passano cinque casi:
  JSON/YAML misti, lista null, lista vuota e soli null; GET, salvataggio, riavvio e
  riapplicazione invariata conservano i valori. Riapplicare non cambia il catalogo.
- Il controllo preesistente sull'ordine delle variabili d'ambiente passa ancora.
- Cinque input con oggetto, oggetto nella lista, lista annidata, booleano e numero
  ricevono HTTP 400; il registro resta vuoto. Nessuna coercizione aggiunta.
- Hash sorgente invariati durante e dopo le verifiche; grafo normale del core
  identico alla baseline; SDK: 262 file verificati, zero modificati o mancanti.
- Il probe Java pubblicato è stato rieseguito con risultato identico.

[Comandi ed evidenze](../testing/m4-null-image-pull-secrets.json).
Nessuna nuova misura di footprint. Provider Kubernetes, normalizzazione dello
scaling DEPLOYMENT, HTTP/watch/pool e lifecycle D23 restano lavori M4 aperti.
