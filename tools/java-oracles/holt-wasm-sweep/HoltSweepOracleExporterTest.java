package it.unimib.datai.nanofaas.modules.forecasting;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Test;

class HoltSweepOracleExporterTest {
    @Test void exportsSamplesFromTheNativeJavaMatrix() throws IOException {
        var random = new Random(42);
        List<String> rows = new ArrayList<>();
        rows.add("iteration\thistory\tsteps\tfirst_rate\tlevel\ttrend\tdamping\tfirst\tmiddle\tlast");
        for (int iteration = 0; iteration < 100; iteration++) {
            double[] rates = random.doubles(1 + random.nextInt(1000), 0, 10000).toArray();
            var model = new TrendForecastSource.Holt(
                    .01 + .99 * random.nextDouble(),
                    .01 + .99 * random.nextDouble(),
                    .01 + .99 * random.nextDouble());
            int steps = 1 + random.nextInt(4096);
            double[] result = TrendForecastSource.holt(model, rates, steps);
            rows.add(String.join("\t",
                    Integer.toString(iteration), Integer.toString(rates.length),
                    Integer.toString(steps), Double.toString(rates[0]),
                    Double.toString(model.level()), Double.toString(model.trend()),
                    Double.toString(model.damping()), Double.toString(result[0]),
                    Double.toString(result[steps / 2]), Double.toString(result[steps - 1])));
        }
        Files.write(Path.of(System.getProperty("holtOracleOutput")), rows);
    }
}
