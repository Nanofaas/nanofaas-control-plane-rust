import it.unimib.datai.nanofaas.modules.offload.oneshot.solver.FlowUnits;

class FlowUnitsProbe {
    static void emit(String id, double quantum, double rate, double demand, boolean oracle) {
        System.out.printf("%s\t%016x\t%016x\t%016x\t%s\t", id,
                Double.doubleToRawLongBits(quantum), Double.doubleToRawLongBits(rate),
                Double.doubleToRawLongBits(demand), oracle);
        try {
            var units = new FlowUnits(quantum).convert(rate, demand, oracle);
            System.out.printf("%d\t%016x\t%016x%n", units.units(),
                    Double.doubleToRawLongBits(units.residualRate()),
                    Double.doubleToRawLongBits(units.solverDemandSeconds()));
        } catch (IllegalArgumentException error) {
            System.out.println(error.getMessage());
        }
    }

    public static void main(String[] args) {
        emit("exact_decimal", .1, .3, .02, true);
        emit("above_midpoint", .2, .15, .02, false);
        emit("half_up", .2, .1, .02, false);
        emit("below_midpoint", .2, .09, .02, false);
        emit("oracle_requires_grid", .2, .1, .02, true);
        emit("zero_oracle", .01, -0.0, 1, true);
        emit("max_units", 1, 9007199254740991.0, 1, true);
        emit("above_max_units", 1, 9007199254740992.0, 1, true);
        emit("small_exact_grid", Double.MIN_VALUE, Double.MIN_VALUE, 1, true);
        emit("subnormal_choice", Double.MIN_VALUE, Math.nextUp(Double.MIN_VALUE), 1, false);
        emit("subnormal_off_grid", Double.MIN_VALUE, Math.nextUp(Double.MIN_VALUE), 1, true);
        emit("tiny_quotient", 1, Double.MIN_VALUE, 1, false);
        emit("huge_quotient", Double.MIN_VALUE, 1, 1, false);
        emit("scaled_underflow", .1, 0, Double.MIN_VALUE, false);
        emit("scaled_overflow", Double.MAX_VALUE, 0, 2, false);
        emit("finite_large_load", 1e307, Double.MAX_VALUE, 1, false);
        emit("decimal_tie_residual", Double.longBitsToDouble(0x3fd2eded21b0bc75L),
                1448058075243888.25, .02, false);
        emit("decimal_tie_rounds_up", 2103620545760997.25, 1051810272880498.625, 1, false);
        emit("decimal_tie_rounds_down", 3412900659905448.5, 1706450329952724.25, 1, false);
        emit("decimal_tie_scaled_demand", Double.longBitsToDouble(0x4dafc6ccd1e0a9edL),
                0, 1780278828251700.25, false);
        emit("nonpositive_quantum", 0, 0, 1, false);
        emit("invalid_rate", .1, -1, 1, false);
        emit("invalid_demand", .1, 0, Double.NaN, false);
    }
}
