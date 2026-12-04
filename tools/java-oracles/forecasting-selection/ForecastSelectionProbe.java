package it.unimib.datai.nanofaas.modules.forecasting;

import java.util.Map;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.json.JsonMapper;

public class ForecastSelectionProbe {
    public static void main(String[] args) {
        var selection = new ForecastSelection(new ForecastSelection.Settings(
                ForecastingProperties.Provider.EWMA, new TrendForecastSource.Holt(.4, .4, .95),
                new TrendForecastSource.Ari(6)));
        var extension = new ForecastingRuntimeConfigExtension(selection, 16, false);
        var mapper = JsonMapper.builder().build();
        var patchType = new TypeReference<Map<String, Object>>() {};
        var cases = new String[][] {
            {"valid", "{\"provider\":\"ari\",\"ariOrder\":7.0}"},
            {"tiny_fraction", "{\"ariOrder\":7.000000000000000000000001}"},
            {"fraction", "{\"ariOrder\":7.01}"},
            {"history", "{\"ariOrder\":8}"},
            {"provider_null", "{\"provider\":null}"},
            {"provider_case", "{\"provider\":\"HOLT\"}"},
            {"wasm_missing", "{\"provider\":\"holt_wasm\"}"},
            {"holt_null", "{\"holtLevel\":null}"},
            {"unsupported", "{\"window\":10}"},
            {"mixed", "{\"provider\":\"oracle\",\"ariOrder\":8,\"holtLevel\":0}"},
            {"empty", "{}"}
        };
        for (String[] row : cases) {
            var values = mapper.readValue(row[1], patchType);
            var errors = extension.validate(values);
            System.out.printf("%s\t%s\t%s%n", row[0], row[1], mapper.writeValueAsString(errors));
        }
    }
}
