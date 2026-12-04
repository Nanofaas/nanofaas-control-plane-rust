import it.unimib.datai.nanofaas.modules.offload.oneshot.api.OneShotConfigurationStore;
import it.unimib.datai.nanofaas.modules.offload.oneshot.api.ServiceProfileStore;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

class ServiceProfilesProbe {
    static void attempt(String key, ServiceProfileStore store, String id, long expected, String profile, boolean correctHash) {
        var bytes = profile.getBytes(StandardCharsets.UTF_8);
        var hash = correctHash ? ServiceProfileStore.hash(bytes) : "sha256:" + "0".repeat(64);
        try {
            var stored = store.replace(id, expected, hash, bytes);
            System.out.printf("%s\tok\t%d\t%s\t%d%n", key, stored.revision(), stored.contentHash(), stored.bytes());
        } catch (OneShotConfigurationStore.RevisionConflict e) {
            System.out.printf("%s\tconflict%n", key);
        } catch (IllegalArgumentException | tools.jackson.core.JacksonException e) {
            System.out.printf("%s\tinvalid%n", key);
        }
    }

    public static void main(String[] args) throws Exception {
        var profile = Files.readString(Path.of(args[0]));
        var store = new ServiceProfileStore();
        attempt("initial", store, "profile", 0, profile, true);
        attempt("revision_before_hash", store, "profile", 0, "{}", false);
        attempt("wrong_hash", store, "profile", 1, profile, false);
        attempt("profile_id_mismatch", store, "other", 0, profile, true);
        attempt("sample_count_missing", store, "profile", 1, profile.replace("\"sampleCount\": 100,", ""), true);
        attempt("unknown_key", store, "profile", 1, profile.replace("\"sampleCount\": 100", "\"sampleCount\": 100, \"unknown\": 0"), true);
        attempt("sample_count_coercion", store, "profile", 1, profile.replace("\"sampleCount\": 100", "\"sampleCount\": 100.0"), true);
        attempt("occupancy", store, "profile", 1, profile.replace("physical-handler", "logical-request"), true);
        attempt("duplicate_colocation", store, "profile", 1, profile.replace("\"coLocation\": []", "\"coLocation\": [\"g\", \"g\"]"), true);
        attempt("colocation_limit", store, "profile", 1, profile.replace("\"coLocation\": []", "\"coLocation\": [" + "\"x\",".repeat(128) + "\"y\"]"), true);
        attempt("java_blank", store, "profile", 1, profile.replace("\"test-cpu\"", "\"\\u001c\""), true);
        attempt("nonbreaking_space", store, "profile", 1, profile.replace("\"test-cpu\"", "\"\\u00a0\""), true);
        attempt("overflow_double", store, "profile", 2, profile.replace("\"serviceSeconds\": 1", "\"serviceSeconds\": 1e500"), true);
        attempt("number_length", store, "profile", 2, profile.replace("\"serviceSeconds\": 1", "\"serviceSeconds\": 1." + "0".repeat(64)), true);
        attempt("environment_array", store, "profile", 2,
                profile.replaceFirst("(?s)\"environment\": \\{.*?\\},",
                        "\"environment\": [\"local\",\"multipass\",\"linux\",\"aarch64\",\"test-cpu\"],"), true);
        attempt("replace_after_invalid", store, "profile", 2, profile, true);
        attempt("number_length_boundary", store, "profile", 3,
                profile.replace("\"serviceSeconds\": 1", "\"serviceSeconds\": 1e+" + "0".repeat(63)), true);
    }
}
