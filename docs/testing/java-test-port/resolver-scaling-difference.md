# Default di scalabilità delle funzioni DEPLOYMENT

Confronto fra NanoFaaS Java `723b29faa5a41e9880553944f253352cd9172441`
e il port Rust basato su `17012547b6a7dd24c39c1cd55617906ec4555a7f`.
Le prove esercitano resolver e selezione delle policy. Non richiedono
un cluster Kubernetes.

| Configurazione in ingresso | Java | Rust |
| --- | --- | --- |
| `scalingConfig` assente in DEPLOYMENT | INTERNAL, min 1, max 10, metrica `queue_depth` con target 5, controllo FIXED | Conserva il blocco assente. La funzione non entra fra i candidati dell'autoscaler |
| `scalingConfig: {"maxReplicas":5}` | INTERNAL, min 1, max 5, `queue_depth`, FIXED | Conserva i campi omessi. La funzione non entra fra i candidati finché manca `strategy: INTERNAL` |
| `STATIC_PER_POD` senza target, concorrenza 12, 4 repliche pronte | Target 2, concorrenza effettiva 8 | Target lasciato assente, calcolo effettivo 4 |
| `STATIC_PER_POD` con target 50, min 10, max 3, concorrenza 12 e 2 repliche pronte | Normalizza target, minimo e massimo a 3, concorrenza effettiva 6 | Conserva i valori, concorrenza effettiva 12 |

L'impatto riguarda nuove registrazioni DEPLOYMENT che affidano al server
la scelta dei default, e le funzioni gestite con controllo statico che
lasciano implicito il target o inviano limiti incoerenti. Il valore
salvato nel catalogo e quello restituito dall'API sono anch'essi diversi.

## Riproduzione Rust

```sh
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --lib deployment_static_per_pod_uses_unresolved_targets
cargo test --locked --offline -p nanofaas-control-plane --no-default-features \
  --features k8s-deployment-provider,autoscaler,sync-queue \
  --lib deployment_autoscaler_requires_explicit_internal_strategy
```

Il controllo positivo per l'autoscaler usa `strategy: INTERNAL` esplicito.
Quello del controller statico passa i target Java espliciti alla stessa
funzione Rust e verifica 8 e 6 come risultati di controllo.

## Riproduzione Java

Dalla radice di NanoFaaS Java, con il JDK del progetto:

```sh
./gradlew --offline -PjavaVersion=25 :control-plane:test --tests '*FunctionSpecResolverTest'
cp="platform/control-plane/build/classes/java/main:platform/libs/common/build/classes/java/main:platform/modules/concurrency-control/build/classes/java/main"
src=$(mktemp /tmp/nanofaas-resolver-XXXXXX.java)
trap 'rm -f -- "$src"' EXIT
cat > "$src" <<'JAVA'
import it.unimib.datai.nanofaas.common.model.*;
import it.unimib.datai.nanofaas.controlplane.registry.*;
import it.unimib.datai.nanofaas.modules.concurrencycontrol.StaticPerPodConcurrencyController;
import java.time.Duration;
import java.util.List;

class ScalingResolverProbe {
    static FunctionSpec deployment(ScalingConfig scaling) {
        return new FunctionSpec("probe", "img:latest", null, null, null,
                null, 12, null, null, null, ExecutionMode.DEPLOYMENT, null, null, scaling);
    }
    public static void main(String[] args) {
        var resolver = new FunctionSpecResolver(new FunctionDefaults(30000, 4, 100, 3), Duration.ofMinutes(30));
        var controller = new StaticPerPodConcurrencyController();
        for (var input : new ScalingConfig[] { null, new ScalingConfig(null, null, 5, null) }) {
            var cfg = resolver.resolve(deployment(input)).scalingConfig();
            System.out.printf("strategy=%s min=%s max=%s metric=%s%n", cfg.strategy(), cfg.minReplicas(), cfg.maxReplicas(), cfg.metrics().getFirst().type());
        }
        var mode = ConcurrencyControlMode.STATIC_PER_POD;
        var missing = new ConcurrencyControlConfig(mode, null, null, null, null, null, null, null);
        var inverted = new ConcurrencyControlConfig(mode, 50, 10, 3, null, null, null, null);
        for (var control : List.of(missing, inverted)) {
            var resolved = resolver.resolve(deployment(new ScalingConfig(ScalingStrategy.INTERNAL, 1, 5, List.of(), control)));
            int ready = control == missing ? 4 : 2;
            System.out.printf("target=%s ready=%d effective=%d%n", resolved.scalingConfig().concurrencyControl().targetInFlightPerPod(), ready, controller.computeEffectiveConcurrency(resolved, ready));
        }
    }
}
JAVA
java --class-path "$cp" "$src"
```

La modifica di compatibilità va decisa prima di cambiare il prodotto.
Normalizzare i default al confine di registrazione allinea rappresentazione
e comportamento per le nuove funzioni. Applicare retroattivamente il
cambiamento a un catalogo Rust esistente può attivare l'autoscaler per
funzioni che attualmente ne sono escluse.
