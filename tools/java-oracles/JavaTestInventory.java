import com.sun.source.tree.ClassTree;
import com.sun.source.tree.CompilationUnitTree;
import com.sun.source.tree.MethodTree;
import com.sun.source.util.JavacTask;
import com.sun.source.util.TreePath;
import com.sun.source.util.TreePathScanner;
import com.sun.source.util.Trees;

import javax.tools.Diagnostic;
import javax.tools.DiagnosticCollector;
import javax.tools.JavaFileObject;
import javax.tools.ToolProvider;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/// Lists annotated test methods without resolving application or test dependencies.
class JavaTestInventory {
    private static final Set<String> TEST_ANNOTATIONS = Set.of(
            "Test", "ParameterizedTest", "RepeatedTest", "TestFactory", "TestTemplate");

    public static void main(String[] args) throws Exception {
        if (args.length != 2) {
            throw new IllegalArgumentException("Usage: java JavaTestInventory.java <source-root> <source-list>");
        }
        Path root = Path.of(args[0]).toAbsolutePath().normalize();
        List<Path> sources = Files.readAllLines(Path.of(args[1])).stream()
                .map(root::resolve)
                .toList();
        var compiler = ToolProvider.getSystemJavaCompiler();
        var diagnostics = new DiagnosticCollector<JavaFileObject>();
        try (var files = compiler.getStandardFileManager(diagnostics, Locale.ROOT, StandardCharsets.UTF_8)) {
            var task = (JavacTask) compiler.getTask(
                    null, files, diagnostics, List.of("-proc:none"), null,
                    files.getJavaFileObjectsFromPaths(sources));
            var units = task.parse();
            if (diagnostics.getDiagnostics().stream().anyMatch(d -> d.getKind() == Diagnostic.Kind.ERROR)) {
                diagnostics.getDiagnostics().forEach(System.err::println);
                throw new IllegalArgumentException("Test sources contain Java parse errors");
            }
            var positions = Trees.instance(task).getSourcePositions();
            System.out.print("source\tmethod\tannotation\tline\n");
            for (CompilationUnitTree unit : units) {
                String source = root.relativize(Path.of(unit.getSourceFile().toUri())).toString();
                new TreePathScanner<Void, Void>() {
                    @Override
                    public Void visitMethod(MethodTree method, Void unused) {
                        var annotations = method.getModifiers().getAnnotations().stream()
                                .map(a -> a.getAnnotationType().toString())
                                .map(a -> a.substring(a.lastIndexOf('.') + 1))
                                .filter(TEST_ANNOTATIONS::contains)
                                .toList();
                        if (!annotations.isEmpty()) {
                            long start = positions.getStartPosition(unit, method);
                            System.out.printf(Locale.ROOT, "%s\t%s.%s\t%s\t%d\n", source, enclosingClasses(getCurrentPath()),
                                    method.getName(), String.join(",", annotations), unit.getLineMap().getLineNumber(start));
                        }
                        return super.visitMethod(method, unused);
                    }
                }.scan(unit, null);
            }
        }
    }

    private static String enclosingClasses(TreePath path) {
        var names = new ArrayDeque<String>();
        for (TreePath parent = path.getParentPath(); parent != null; parent = parent.getParentPath()) {
            if (parent.getLeaf() instanceof ClassTree type) {
                names.addFirst(type.getSimpleName().toString());
            }
        }
        return String.join(".", names);
    }
}
