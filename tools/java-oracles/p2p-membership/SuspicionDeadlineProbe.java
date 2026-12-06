package it.unimib.datai.nanofaas.modules.p2pdiscovery;

import io.scalecube.cluster.ClusterMath;

public final class SuspicionDeadlineProbe {
    public static void main(String[] args) {
        for (int members : new int[]{1, 2, 3, 4, 7, 8, 15, 16, 1024, 10000}) {
            System.out.printf("%d\t%d%n", members, ClusterMath.suspicionTimeout(5, members, 1000));
        }
    }
}
