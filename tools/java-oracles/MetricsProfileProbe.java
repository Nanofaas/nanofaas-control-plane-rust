import java.util.Locale;
class MetricsProfileProbe {
    enum Profile { BASIC, ADVANCED, SOAK }
    public static void main(String[] args) {
        String[] cases = {" SoAk ", "\u0001SoAk\u001f", "\u00a0soak", "soak\u2003", "ſoak", "basıc"};
        for (int i = 0; i < cases.length; i++) {
            try {
                System.out.println(i + "\t" + Profile.valueOf(cases[i].trim().toUpperCase(Locale.ROOT)));
            } catch (IllegalArgumentException ex) {
                System.out.println(i + "\tERROR");
            }
        }
    }
}
