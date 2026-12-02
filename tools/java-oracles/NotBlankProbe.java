import org.hibernate.validator.internal.constraintvalidators.bv.NotBlankValidator;
public class NotBlankProbe {
  public static void main(String[] args) {
    var validator = new NotBlankValidator();
    String[] cases = {null, "", " ", "\t", "\u001c", "\u0085", "\u00a0", "\u1680", "\u2003", "\u2007", "\u2028", "\u202f", "\u3000", "x", " x "};
    for (String value : cases) {
      var label = new StringBuilder();
      if (value == null) label.append("null");
      else if (value.isEmpty()) label.append("empty");
      else value.codePoints().forEach(cp -> label.append(String.format("U+%04X ",cp)));
      System.out.println(label.toString().stripTrailing() + "\t" + validator.isValid(value,null));
    }
  }
}
