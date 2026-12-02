public final class JavaWhitespaceProbe { public static void main(String[] args) { for(int c=0;c<=Character.MAX_CODE_POINT;c++) if(Character.isWhitespace(c)) System.out.printf("%06X%n",c); } }
