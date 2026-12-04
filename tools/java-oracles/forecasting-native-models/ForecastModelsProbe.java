package it.unimib.datai.nanofaas.modules.forecasting;

public final class ForecastModelsProbe {
    public static void main(String[] args) {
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

    private static void print(String name, double result) {
        System.out.println(name + "\t" + result);
    }
}
