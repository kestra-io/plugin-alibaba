package io.kestra.plugin.alibaba.emr;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import com.aliyun.emr_serverless_spark20230808.models.StartJobRunRequest;
import com.aliyun.emr_serverless_spark20230808.models.Tag;

/** Resolve command-line aliases before overlaying each higher-priority layer. */
record SubmissionPlan(StartJobRunRequest request, TemplateResolver.Resolved template, Map<String,String> resources) {
    static final String TEMPLATE_ID = "spark.emr.serverless.templateId";
    static final String TEMPLATE_NAME = "spark.emr.serverless.templateName";
    static final String ENABLE_TEMPLATE = "spark.emr.serverless.template.enabled";
    static final String QUEUE = "spark.emr.serverless.queue";
    static final String TIMEOUT = "spark.emr.JR_TIMEOUT";
    static final String RELEASE = "spark.emr.serverless.releaseVersion";
    static final String DISPLAY = "spark.emr.serverless.engine.version";
    static final String FUSION = "spark.emr.serverless.fusion.enabled";
    static final String NAME = "spark.emr.serverless.jobName";
    private static final String INSTANCES = "spark.executor.instances";
    private static final String DYNAMIC = "spark.dynamicAllocation.";
    private static final Set<String> RESOURCES = Set.of("spark.driver.cores", "spark.driver.memory",
        "spark.executor.cores", "spark.executor.memory", INSTANCES, DYNAMIC + "enabled",
        DYNAMIC + "minExecutors", DYNAMIC + "maxExecutors", DYNAMIC + "initialExecutors");
    private static final Pattern VARIABLE = Pattern.compile("\\$\\{\\s*([^{}\\s]+)\\s*}");

    static final class Settings {
        private final Map<String,String> values = new LinkedHashMap<>();

        Settings overlay(Map<String, String> layer) {
            var normalized = new LinkedHashMap<String,String>();
            layer.forEach((key, value) -> {
                if (key == null || key.isBlank() || value == null) {
                    throw new IllegalArgumentException("Spark configuration keys and values cannot be null");
                }
                String canonical = switch (key) {
                    case "spark.yarn.queue" -> QUEUE;
                    case "spark.emr.serverless.fusion", "spark.fusion.enabled" -> FUSION;
                    default -> key;
                };
                var previous = normalized.put(canonical, value);
                if (previous != null && !previous.equals(value)) {
                    throw new IllegalArgumentException("Conflicting aliases for " + canonical);
                }
            });
            if (normalized.containsKey(TEMPLATE_ID) || normalized.containsKey(TEMPLATE_NAME)) {
                if (normalized.containsKey(TEMPLATE_ID) && normalized.containsKey(TEMPLATE_NAME)) {
                    throw new IllegalArgumentException("Use templateBizId or templateName, not both");
                }
                values.remove(TEMPLATE_ID);
                values.remove(TEMPLATE_NAME);
            }
            if (normalized.containsKey(RELEASE) || normalized.containsKey(DISPLAY)) {
                if (normalized.containsKey(RELEASE) && normalized.containsKey(DISPLAY)) {
                    throw new IllegalArgumentException("Choose releaseVersion or displayReleaseVersion");
                }
                values.remove(RELEASE);
                values.remove(DISPLAY);
            }
            values.putAll(normalized);
            return this;
        }

        boolean enabled() { return bool(values.get(ENABLE_TEMPLATE), true, ENABLE_TEMPLATE); }
        String templateId() { return values.get(TEMPLATE_ID); }
        String templateName() { return values.get(TEMPLATE_NAME); }
        String queue() { return values.get(QUEUE); }
    }

    record Input(String region, String workspace, String token, String type, String sql, String entryPoint,
                 List<String> args, String mainClass, Map<String,String> defines, Map<String,String> tags) {}

    static SubmissionPlan create(Input in, Settings options, TemplateResolver.Resolved template, String queue) {
        var user = options.values;
        var conf = new Settings().overlay(template.sparkConf()).overlay(user).values;
        // Template lookup, queue selection and version are resolved here exactly once.
        // Remove any remaining aliases so the server cannot reverse that decision.
        for (String key : List.of(TEMPLATE_ID, TEMPLATE_NAME, ENABLE_TEMPLATE, QUEUE,
             "spark.emr.serverless.fusion.precedence")) conf.remove(key);
        String release = conf.remove(RELEASE);
        String display = conf.remove(DISPLAY);
        String rawFusion = conf.remove(FUSION);
        if (release == null && display == null) display = template.displayReleaseVersion();
        Boolean fusion = release == null && !user.containsKey(DISPLAY) ? template.fusion() : null;
        if (user.containsKey(FUSION) || (rawFusion != null && release == null && !user.containsKey(DISPLAY))) {
            fusion = bool(rawFusion, false, FUSION);
        }
        String rawTimeout = conf.remove(TIMEOUT);
        Integer timeout = rawTimeout == null ? null : number(rawTimeout, TIMEOUT, 1);
        String name = conf.remove(NAME);
        if (name == null) name = conf.getOrDefault("spark.app.name",
            "kestra-" + Integer.toUnsignedString(in.token().hashCode(), 36));
        var tags = new LinkedHashMap<String,String>();
        conf.forEach((key, value) -> {
            if (key.startsWith("spark.tags.")) tags.put(key.substring("spark.tags.".length()), value);
        });
        tags.putAll(in.tags());
        tags.forEach((key, value) -> {
            if (key == null || key.isBlank() || value == null) throw new IllegalArgumentException("Invalid Spark tag");
            // Keep existing --conf tags in sync with explicit task tags.
            conf.replace("spark.tags." + key, value);
        });
        if (bool(conf.get(DYNAMIC + "enabled"), false, DYNAMIC + "enabled")) {
            if (!user.containsKey(INSTANCES)) conf.remove(INSTANCES);
            int min = number(conf.getOrDefault(DYNAMIC + "minExecutors", "0"), DYNAMIC + "minExecutors", 0);
            int max = number(conf.getOrDefault(DYNAMIC + "maxExecutors", "2147483647"), DYNAMIC + "maxExecutors", 1);
            int initial = number(conf.getOrDefault(DYNAMIC + "initialExecutors", String.valueOf(min)),
                DYNAMIC + "initialExecutors", 0);
            if (initial < min || initial > max) {
                throw new IllegalArgumentException("Require minExecutors <= initialExecutors <= maxExecutors");
            }
        }
        conf.forEach((key, value) -> {
            if (!RESOURCES.contains(key)) return;
            if (key.endsWith(".memory")) {
                if (!value.matches("[0-9]+(?:[.][0-9]+)?[mMgG]") ||
                    Double.parseDouble(value.substring(0, value.length()-1)) <= 0) {
                    throw new IllegalArgumentException("Use a positive m or g size for " + key);
                }
            } else if (!key.endsWith(".enabled")) {
                number(value, key, key.endsWith(".cores") || key.endsWith(".maxExecutors") ? 1 : 0);
            }
        });
        String type = inferType(in.type(), in.sql(), in.entryPoint());
        if (in.mainClass() != null && (!type.equals("JAR") || !in.mainClass().matches("[\\w.$]+"))) {
            throw new IllegalArgumentException("A Java main class is only valid for a JAR");
        }
        var args = new ArrayList<>(in.args());
        String sql = in.sql();
        if (!in.defines().isEmpty()) {
            if (!type.equals("SQL")) throw new IllegalArgumentException("sqlDefines requires SQL");
            if (sql != null) sql = substitute(sql, in.defines());
            else in.defines().forEach((k,v) -> {
                args.add("--hivevar");
                args.add(k + "=" + v);
            });
        }
        var spec = new JobSpec(in.region(), in.workspace(), queue, name, type, sql, in.entryPoint(), args,
            in.mainClass() == null ? null : "--class " + in.mainClass(), conf, release, timeout);
        var request = spec.request(in.token()).setDisplayReleaseVersion(display).setFusion(fusion);
        if (!tags.isEmpty()) request.setTags(tags.entrySet().stream().map(e ->
            new Tag().setKey(e.getKey()).setValue(e.getValue())).toList());
        var resources = new LinkedHashMap<String,String>();
        for (var item : request.getConfigurationOverrides().getConfigurations()) {
            if (RESOURCES.contains(item.getConfigItemKey())) resources.put(item.getConfigItemKey(), item.getConfigItemValue());
        }
        return new SubmissionPlan(request, template, Collections.unmodifiableMap(resources));
    }

    private static String inferType(String type, String sql, String file) {
        if (type != null) return type.toUpperCase(Locale.ROOT);
        String suffix = file == null ? "" : file.toLowerCase(Locale.ROOT);
        if (sql != null || suffix.endsWith(".sql")) return "SQL";
        if (suffix.endsWith(".py")) return "PYTHON";
        if (suffix.endsWith(".jar")) return "JAR";
        throw new IllegalArgumentException("Specify codeType or use sql or an OSS .sql, .jar or .py file");
    }

    static String substitute(String sql, Map<String,String> defines) {
        return VARIABLE.matcher(sql).replaceAll(m ->
            Matcher.quoteReplacement(defines.getOrDefault(m.group(1), m.group())));
    }

    private static boolean bool(String value, boolean fallback, String key) {
        if (value == null) return fallback;
        if ("true".equalsIgnoreCase(value)) return true;
        if ("false".equalsIgnoreCase(value)) return false;
        throw new IllegalArgumentException("Use true or false for " + key);
    }

    private static int number(String raw, String key, int min) {
        try {
            int n = Integer.parseInt(raw);
            if (n >= min) return n;
        } catch (NumberFormatException ignored) { }
        throw new IllegalArgumentException("Expected an integer >= " + min + " for " + key);
    }
}
