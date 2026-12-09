package it.unimib.datai.nanofaas.modules.forecasting;

public final class ForecastModelsProbe {
    public static void main(String[] args) {
        if (args.length == 1 && args[0].equals("selection")) {
            printSelectionRates();
            return;
        }
        double[] rates = {1, 2, 3, 4};
        var holt = new TrendForecastSource.Holt(1, 1, 1);
        var damped = new TrendForecastSource.Holt(1, 1, 0.5);
        var ari = new TrendForecastSource.Ari(1);
        var path = TrendForecastSource.holt(holt, rates, 2);
        print("holt_full", TrendForecastSource.mean(path, 10, 0, 20));
        print("holt_mid", TrendForecastSource.mean(path, 10, 5, 15));
        print("holt_later", TrendForecastSource.mean(path, 10, 12, 20));
        print("holt_past", TrendForecastSource.mean(path, 10, -5, 15));
        print("holt_damped", TrendForecastSource.mean(
                TrendForecastSource.holt(damped, rates, 2), 10, 0, 20));
        print("holt_last_step", TrendForecastSource.mean(
                TrendForecastSource.holt(holt, new double[]{1, 2}, 4096), 10, 50000, 60000));
        print("ari_short", TrendForecastSource.mean(
                TrendForecastSource.ari(ari, new double[]{1, 2, 3}, 2), 10, 0, 20));
        print("ari_ramp", TrendForecastSource.mean(
                TrendForecastSource.ari(ari, new double[]{1, 2, 3, 4, 5, 6, 7, 8}, 2), 10, 0, 20));
        print("ari_cap", TrendForecastSource.mean(
                TrendForecastSource.ari(ari, new double[]{1, 2, 4, 8, 16}, 3), 10, 0, 30));
    }

    private static void printSelectionRates() {
        double[] rates = {1, 2, 4, 3, 5, 6, 8, 7};
        long windowNanos = 10_000_000_000L;
        for (double trend : new double[]{0.2, 0.1}) {
            var holt = new TrendForecastSource.Holt(0.4, trend, 0.95);
            print("holt_" + trend, TrendForecastSource.mean(
                    TrendForecastSource.holt(holt, rates, 2), windowNanos, 0, 2 * windowNanos));
        }
        print("ari_3", TrendForecastSource.mean(
                TrendForecastSource.ari(new TrendForecastSource.Ari(3), rates, 2),
                windowNanos, 0, 2 * windowNanos));
        double ewma = rates[0];
        for (int i = 1; i < rates.length; i++) {
            ewma = 0.5 * (rates[i] + ewma);
        }
        print("ewma", ewma);
    }

    private static void print(String name, double result) {
        System.out.println(name + "\t" + result);
    }
}
