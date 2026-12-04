class MetricTargets {
    public static void main(String[] args) {
        for (String value : new String[] {
            "0x.8p-1073",
            "0x1p-1075",
            "0x1.0000000000000001p-1075",
            "0x1.fffffffffffff8p0",
            "0x0.fffffffffffff8p-1022",
            "0x1.fffffffffffff7p1023",
            "0x1.fffffffffffff8p1023",
            "-0x0p+99999999999999999999"
        }) {
            System.out.printf("%s\t%016x%n", value, Double.doubleToRawLongBits(Double.parseDouble(value)));
        }
    }
}
