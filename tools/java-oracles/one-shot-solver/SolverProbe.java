import it.unimib.datai.nanofaas.modules.offload.oneshot.solver.*;
import java.io.File;
import java.time.Duration;
import java.util.ArrayList;
import tools.jackson.databind.json.JsonMapper;

class SolverProbe {
    public static void main(String[] args) throws Exception {
        var cases = new JsonMapper().readTree(new File(args[0]));
        var solver = new LocalReplicaSolver();
        int checked = 0;
        for (var test : cases) {
            var input = test.get("input");
            var expected = test.get("expected");
            String id = input.get("id").asText();
            var model = LocalProblem.Model.valueOf(input.get("model").asText());
            var rows = new ArrayList<LocalProblem.Function>();
            for (var f : input.get("functions")) {
                rows.add(new LocalProblem.Function(f.get("id").asText(), f.get("load").asDouble(),
                        f.get("demandSeconds").asDouble(), f.get("utilization").asDouble(),
                        f.get("memoryMiB").asLong(), f.get("alpha").asDouble(), f.get("delta").asDouble(),
                        f.get("gamma").asDouble(), f.get("price").asDouble(), f.get("fixedLocal").asDouble(),
                        f.get("fixedOffload").asDouble(), f.get("inbound").asDouble()));
            }
            var actual = solver.solve(new LocalProblem(model, input.get("memoryCapacityMiB").asLong(), rows),
                    SolveLimits.forDuration(Duration.ofSeconds(2)));
            require(actual.status().name().equals(expected.get("status").asText()), id, "status");
            if (actual.status() == LocalSolution.Status.OPTIMAL) {
                require(Math.abs(actual.objective() - expected.get("objective").asDouble()) <= 1e-9, id, "objective");
                var local = actual.local();
                var offload = actual.offload();
                var rejected = actual.rejected();
                var replicas = actual.replicas();
                for (int i = 0; i < rows.size(); i++) {
                    var out = expected.has("offload") ? expected.get("offload").get(i).asDouble() : rows.get(i).fixedOffload();
                    require(local[i] == expected.get("local").get(i).asDouble(), id, "local");
                    require(offload[i] == out, id, "offload");
                    require(rejected[i] == expected.get("rejected").get(i).asDouble(), id, "rejected");
                    require(replicas[i] == expected.get("replicas").get(i).asInt(), id, "replicas");
                }
            }
            checked++;
        }
        require(checked == 80, "suite", "case count");
        System.out.println("80 cases passed");
    }

    private static void require(boolean condition, String id, String check) {
        if (!condition) throw new AssertionError(id + " " + check);
    }
}
