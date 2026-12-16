package io.kestra.plugin.alibaba.emr;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Parses the option portion of spark-submit without invoking a shell or expanding variables. */
record SparkOptions(Map<String, String> conf, String mainClass, Map<String, String> defines) {
    private static final Map<String, String> KEYS = Map.ofEntries(
        Map.entry("--name", "spark.app.name"),
        Map.entry("--driver-cores", "spark.driver.cores"),
        Map.entry("--driver-memory", "spark.driver.memory"),
        Map.entry("--driver-java-options", "spark.driver.extraJavaOptions"),
        Map.entry("--driver-library-path", "spark.driver.extraLibraryPath"),
        Map.entry("--driver-class-path", "spark.emr.serverless.user.defined.jars"),
        Map.entry("--executor-cores", "spark.executor.cores"),
        Map.entry("--executor-memory", "spark.executor.memory"),
        Map.entry("--num-executors", "spark.executor.instances"),
        Map.entry("--jars", "spark.jars"),
        Map.entry("--files", "spark.files"),
        Map.entry("--archives", "spark.archives"),
        Map.entry("--py-files", "spark.submit.pyFiles"),
        Map.entry("--packages", "spark.jars.packages"),
        Map.entry("--exclude-packages", "spark.jars.excludes"),
        Map.entry("--repositories", "spark.jars.repositories"),
        Map.entry("--queue", "spark.emr.serverless.queue"),
        Map.entry("--network-service-id", "spark.emr.serverless.network.service.name"),
        Map.entry("--release-version", "spark.emr.serverless.releaseVersion"),
        Map.entry("--template-id", "spark.emr.serverless.templateId"),
        Map.entry("--template-name", "spark.emr.serverless.templateName"),
        Map.entry("--timeout", "spark.emr.JR_TIMEOUT")
    );

    static SparkOptions parse(String raw) {
        var tokens = tokenize(raw);
        var conf = new LinkedHashMap<String, String>();
        var defines = new LinkedHashMap<String, String>();
        String mainClass = null;
        for (int i = 0; i < tokens.size(); i++) {
            String token = tokens.get(i).text();
            int eq = token.indexOf('=');
            String option = eq < 0 ? token : token.substring(0, eq);
            if ("--enable-template".equals(option)) {
                if (eq >= 0) throw new IllegalArgumentException("--enable-template takes no value");
                conf.put("spark.emr.serverless.template.enabled", "true");
                continue;
            }

            String key = KEYS.get(option);
            boolean isConf = "--conf".equals(option) || "-c".equals(option);
            boolean isDefine = switch (option) {
                case "--define", "-d", "--hivevar", "-hivevar" -> true;
                default -> false;
            };
            if (key == null && !isConf && !isDefine && !"--class".equals(option) && !"--proxy-user".equals(option)) {
                // Do not echo positional values, which may contain sensitive data.
                String hint = option.matches("--?[A-Za-z][A-Za-z0-9-]*") ? " " + option : "";
                throw new IllegalArgumentException("Unsupported sparkSubmitParameters option or positional argument" + hint);
            }

            String value;
            if (eq < 0) {
                i++;
                if (i >= tokens.size() || tokens.get(i).isOption()) {
                    throw new IllegalArgumentException("Missing value for " + option);
                }
                value = tokens.get(i).text();
            } else {
                value = token.substring(eq + 1);
            }
            if (value.isBlank()) throw new IllegalArgumentException("Empty value for " + option);
            if (isConf || isDefine) {
                int split = value.indexOf('=');
                if (split < 1 || split == value.length() - 1 || value.substring(0, split).chars().anyMatch(Character::isWhitespace)) {
                    throw new IllegalArgumentException("Expected key=value for " + option);
                }
                (isConf ? conf : defines).put(value.substring(0, split), value.substring(split + 1));
            } else if ("--class".equals(option)) {
                if (mainClass != null) throw new IllegalArgumentException("Duplicate --class");
                if (value.chars().anyMatch(Character::isWhitespace) || value.startsWith("-")) {
                    throw new IllegalArgumentException("Expected a single main class for --class");
                }
                mainClass = value;
            } else if ("--proxy-user".equals(option)) {
                conf.put("spark.kubernetes.driverEnv.HADOOP_USER_NAME", value);
                conf.put("spark.executorEnv.HADOOP_USER_NAME", value);
            } else {
                conf.put(key, value);
            }
        }
        return new SparkOptions(Collections.unmodifiableMap(conf), mainClass, Collections.unmodifiableMap(defines));
    }

    private record Word(String text, boolean quoted) {
        boolean isOption() {
            // A quoted JVM option such as "--add-opens=..." is itself a value.
            return !quoted && (text.startsWith("--") || text.matches("-c|-d|-hivevar"));
        }
    }

    /** Shell-like quotes, escaped spaces and line continuations. Preserve literal backslashes inside single quotes. */
    private static List<Word> tokenize(String raw) {
        if (raw == null || raw.isBlank()) return List.of();
        var tokens = new ArrayList<Word>();
        var word = new StringBuilder();
        char quote = 0;
        boolean quoted = false;
        for (int i = 0; i < raw.length(); i++) {
            char c = raw.charAt(i);
            if (quote == 0 && Character.isWhitespace(c)) {
                if (quoted || !word.isEmpty()) tokens.add(new Word(word.toString(), quoted));
                word.setLength(0);
                quoted = false;
                continue;
            }
            if (c == '\\' && quote != '\'') {
                if (++i >= raw.length()) throw new IllegalArgumentException("Dangling escape in sparkSubmitParameters");
                char escaped = raw.charAt(i);
                if (escaped == '\n') continue;
                if (escaped == '\r' && i + 1 < raw.length() && raw.charAt(i + 1) == '\n') {
                    i++;
                    continue;
                }
                if (quote == '"' && "\\\"$`".indexOf(escaped) < 0) word.append('\\');
                word.append(escaped);
            } else if (quote == 0 && (c == '\'' || c == '"')) {
                if (word.isEmpty()) quoted = true;
                quote = c;
            } else if (quote != 0 && c == quote) {
                quote = 0;
            } else {
                word.append(c);
            }
        }
        if (quote != 0) throw new IllegalArgumentException("Unclosed quote in sparkSubmitParameters");
        if (quoted || !word.isEmpty()) tokens.add(new Word(word.toString(), quoted));
        return tokens;
    }
}
