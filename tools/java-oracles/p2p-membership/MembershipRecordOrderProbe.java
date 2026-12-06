package it.unimib.datai.nanofaas.modules.p2pdiscovery;

import io.scalecube.cluster.Member;
import java.util.ArrayList;
import java.util.List;

public final class MembershipRecordOrderProbe {
    private static final int[] INCARNATIONS = {Integer.MIN_VALUE, -1, 0, 1, Integer.MAX_VALUE};

    private record Sample(String status, int incarnation, Object record) {}

    public static void main(String[] args) throws Exception {
        var recordType = Class.forName("io.scalecube.cluster.membership.MembershipRecord");
        var statusType = Class.forName("io.scalecube.cluster.membership.MemberStatus");
        var constructor = recordType.getDeclaredConstructor(Member.class, statusType, int.class);
        constructor.setAccessible(true);
        var overrides = recordType.getDeclaredMethod("isOverrides", recordType);
        overrides.setAccessible(true);

        var incomingMember = new Member("edge-one", "new", "127.0.0.1:7733", "default");
        var previousMember = new Member("edge-one", "old", "127.0.0.1:7744", "default");
        List<Sample> incoming = new ArrayList<>();
        List<Sample> previous = new ArrayList<>();
        for (var status : statusType.getEnumConstants()) {
            var name = ((Enum<?>) status).name();
            for (int incarnation : INCARNATIONS) {
                incoming.add(new Sample(name, incarnation, constructor.newInstance(incomingMember, status, incarnation)));
                previous.add(new Sample(name, incarnation, constructor.newInstance(previousMember, status, incarnation)));
            }
        }
        // The bits correspond to no previous record, then every fixture row in row order.
        for (Sample sample : incoming) {
            var results = new StringBuilder();
            results.append((boolean) overrides.invoke(sample.record(), (Object) null) ? '1' : '0');
            for (Sample current : previous) {
                results.append((boolean) overrides.invoke(sample.record(), current.record()) ? '1' : '0');
            }
            System.out.printf("%s\t%d\t%s%n", sample.status(), sample.incarnation(), results);
        }
    }
}
