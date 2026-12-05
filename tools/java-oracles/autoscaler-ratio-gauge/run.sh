#!/bin/sh
set -eu

upstream=${1:?Usage: sh run.sh /path/to/nanofaas}
baseline=8a681ff4a83badd28f8350f68f227737e8cb5ce8
sources=platform/modules/autoscaler/src/main/java/it/unimib/datai/nanofaas/modules/autoscaler
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

git -C "$upstream" show "$baseline:$sources/ScalingDecisionCalculator.java" > "$tmp/calculator.txt"
git -C "$upstream" show "$baseline:$sources/ScalingDecisionMetrics.java" > "$tmp/metrics.txt"
python3 - "$tmp" <<'PY'
from pathlib import Path
import re
import sys

root = Path(sys.argv[1])
calculator = (root / "calculator.txt").read_text()
metrics = (root / "metrics.txt").read_text()
ratio = re.search(r"maxRatio = Math\.max\(maxRatio, currentValue / targetValue\);", calculator)[0]
gauge = re.search(r"values\.ratioMilli\.set\((.*)\);", metrics)[1]
assert 'gauge("function_scaling_ratio_milli", ratioMilli, functionName)' in metrics
(root / "RatioProbe.java").write_text(f"""
class RatioProbe {{
    record Decision(double maxRatio) {{}}

    public static void main(String[] args) {{
        double maxRatio = 0.0;
        double currentValue = 1.0;
        double targetValue = Double.parseDouble("0.0000004");
        {ratio}
        var decision = new Decision(maxRatio);
        int actual = {gauge};
        long expected = Math.round(maxRatio * 1000);
        if (expected != 2_500_000_000L || actual != -1_794_967_296)
            throw new AssertionError("Unexpected conversion: " + actual);
        System.out.printf("ratio=%s expected=%d actual=%d%n", maxRatio, expected, actual);
    }}
}}
""")
PY

java "$tmp/RatioProbe.java"
