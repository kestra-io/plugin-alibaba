package io.kestra.plugin.alibaba.emr;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class SubmissionPlanTest {
    private static final String REGION = "cn-hangzhou";
    private static final String DYNAMIC = "spark.dynamicAllocation.";
    private static final String INSTANCES = "spark.executor.instances";
    private static final SubmissionPlan.Input SQL = new SubmissionPlan.Input(REGION, "w-test", "token",
        null, "SELECT 1", null, List.of(), null, Map.of(), Map.of());

    private static SubmissionPlan plan(SubmissionPlan.Settings settings, Map<String, String> templateConf) {
        var template = new TemplateResolver.Resolved("t-test", "etl", "3.5.2", true, templateConf);
        return SubmissionPlan.create(SQL, settings, template, settings.queue() == null ? "dev_queue" : settings.queue());
    }

    private static Map<String, String> conf(SubmissionPlan plan) {
        return plan.request().getConfigurationOverrides().getConfigurations().stream()
            .collect(Collectors.toMap(item -> item.getConfigItemKey(), item -> item.getConfigItemValue()));
    }

    @Test void taskFieldsOverrideSparkConfThenOptionsThenTemplate() {
        var raw = SparkOptions.parse("--driver-memory 6g --executor-memory 6g --driver-cores 2 "
            + "--template-id t-old --queue cli --timeout 600");
        var settings = new SubmissionPlan.Settings().overlay(raw.conf())
            .overlay(Map.of("spark.executor.memory", "8g", "spark.driver.memory", "8g", "spark.yarn.queue", "etl"))
            .overlay(Map.of("spark.driver.memory", "10g", SubmissionPlan.TEMPLATE_NAME, "etl"));
        var result = plan(settings, Map.of("spark.driver.memory", "4g", "spark.executor.memory", "4g",
            "spark.driver.cores", "1", "spark.executor.cores", "3", "spark.sql.shuffle.partitions", "64"));

        assertNull(settings.templateId());
        assertEquals("etl", settings.templateName());
        assertEquals("etl", result.request().getResourceQueueId());
        assertEquals(600, result.request().getExecutionTimeoutSeconds());
        assertEquals(Map.of("spark.driver.memory", "10g", "spark.executor.memory", "8g",
            "spark.driver.cores", "2", "spark.executor.cores", "3"), result.resources());
        var conf = conf(result);
        assertEquals("64", conf.get("spark.sql.shuffle.partitions"));
        for (String key : List.of(SubmissionPlan.TEMPLATE_NAME, SubmissionPlan.TEMPLATE_ID, SubmissionPlan.TIMEOUT,
            SubmissionPlan.QUEUE, "spark.yarn.queue")) {
            assertFalse(conf.containsKey(key), key);
        }
    }

    @Test void rejectsAmbiguousSettingsWithinOneLayer() {
        for (var layer : List.of(
            Map.of(SubmissionPlan.TEMPLATE_NAME, "etl", SubmissionPlan.TEMPLATE_ID, "t-test"),
            Map.of(SubmissionPlan.DISPLAY, "3.5.2", SubmissionPlan.RELEASE, "esr-3.5.2"),
            Map.of(SubmissionPlan.QUEUE, "one", "spark.yarn.queue", "two"),
            Map.of("spark.fusion.enabled", "true", "spark.emr.serverless.fusion", "false"))) {
            assertThrows(IllegalArgumentException.class, () -> new SubmissionPlan.Settings().overlay(layer));
        }
    }

    @Test void engineVersionOverridesClearIncompatibleTemplateSettings() {
        var settings = new SubmissionPlan.Settings();
        var inherited = plan(settings, Map.of()).request();
        assertEquals("3.5.2", inherited.getDisplayReleaseVersion());
        assertEquals(Boolean.TRUE, inherited.getFusion());

        settings.overlay(Map.of(SubmissionPlan.RELEASE, "esr-3.5.2"));
        var pinned = plan(settings, Map.of("spark.fusion.enabled", "true")).request();
        assertEquals("esr-3.5.2", pinned.getReleaseVersion());
        assertNull(pinned.getDisplayReleaseVersion());
        assertNull(pinned.getFusion());

        settings.overlay(Map.of(SubmissionPlan.DISPLAY, "4.0.0", "spark.fusion.enabled", "false"));
        var display = plan(settings, Map.of());
        assertNull(display.request().getReleaseVersion());
        assertEquals("4.0.0", display.request().getDisplayReleaseVersion());
        assertEquals(Boolean.FALSE, display.request().getFusion());
        assertFalse(conf(display).containsKey(SubmissionPlan.DISPLAY));
        assertFalse(conf(display).containsKey(SubmissionPlan.FUSION));
    }

    @Test void dynamicAllocationDropsOnlyInheritedInstanceCounts() {
        var settings = new SubmissionPlan.Settings().overlay(Map.of(DYNAMIC + "enabled", "true",
            DYNAMIC + "minExecutors", "0", DYNAMIC + "initialExecutors", "2", DYNAMIC + "maxExecutors", "4"));
        var template = Map.of(INSTANCES, "10");
        var dynamic = plan(settings, template);
        assertFalse(conf(dynamic).containsKey(INSTANCES));
        assertEquals("2", dynamic.resources().get(DYNAMIC + "initialExecutors"));
        assertEquals("3", plan(settings.overlay(Map.of(INSTANCES, "3")), template).resources().get(INSTANCES));
        assertEquals("10", plan(new SubmissionPlan.Settings(), template).resources().get(INSTANCES));
    }

    @Test void rejectsInvalidLimitsAndMalformedConfiguration() {
        for (var invalid : List.of(
            Map.of(DYNAMIC + "enabled", "true", DYNAMIC + "minExecutors", "2", DYNAMIC + "initialExecutors", "1"),
            Map.of(DYNAMIC + "enabled", "true", DYNAMIC + "maxExecutors", "2", DYNAMIC + "initialExecutors", "3"),
            Map.of(DYNAMIC + "enabled", "on"), Map.of("spark.driver.memory", "0g"),
            Map.of("spark.executor.memory", "512"), Map.of("spark.driver.cores", "0"),
            Map.of(INSTANCES, "-1"), Map.of(SubmissionPlan.TIMEOUT, "0"), Map.of("spark.tags.", "missing-key"))) {
            assertThrows(IllegalArgumentException.class,
                () -> plan(new SubmissionPlan.Settings().overlay(invalid), Map.of()), invalid.toString());
        }
    }

    @Test void taskTagsOverrideSparkTagsAndInlineVariablesAreLiteral() {
        var input = new SubmissionPlan.Input(REGION, "w-test", "token", null,
            "SELECT '${ path }', '${path}', '${unknown}'", null, List.of(), null,
            Map.of("path", "$1\\folder"), Map.of("team", "analytics", "env", "test"));
        var options = new SubmissionPlan.Settings().overlay(Map.of("spark.tags.team", "old", "spark.tags.cost", "42"));
        var result = SubmissionPlan.create(input, options, TemplateResolver.Resolved.EMPTY, "dev_queue");
        var tags = result.request().getTags().stream().collect(Collectors.toMap(t -> t.getKey(), t -> t.getValue()));
        assertEquals(Map.of("team", "analytics", "cost", "42", "env", "test"), tags);
        assertEquals("analytics", conf(result).get("spark.tags.team"));
        assertEquals(List.of("-e", "SELECT '$1\\folder', '$1\\folder', '${unknown}'"),
            result.request().getJobDriver().getSparkSubmit().getEntryPointArguments());
    }

    @Test void sqlFileVariablesBecomeHiveArgumentsWithoutSplittingValues() {
        var file = new SubmissionPlan.Input(REGION, "w-test", "token", null, null, "oss://b/job.sql",
            List.of("--database", "warehouse"), null, Map.of("label", "a b=c"), Map.of());
        var request = SubmissionPlan.create(file, new SubmissionPlan.Settings(),
            TemplateResolver.Resolved.EMPTY, "dev_queue").request();
        assertEquals("SQL", request.getCodeType());
        assertEquals(List.of("-f", "oss://b/job.sql", "--database", "warehouse", "--hivevar", "label=a b=c"),
            request.getJobDriver().getSparkSubmit().getEntryPointArguments());
    }

    @Test void rejectsSqlVariablesAndJavaMainClassOnPythonJobs() {
        for (var input : List.of(
            new SubmissionPlan.Input(REGION, "w-test", "token", null, null, "oss://b/main.py",
                List.of(), null, Map.of("dt", "today"), Map.of()),
            new SubmissionPlan.Input(REGION, "w-test", "token", null, null, "oss://b/main.py",
                List.of(), "example.Main", Map.of(), Map.of()))) {
            assertThrows(IllegalArgumentException.class, () -> SubmissionPlan.create(input,
                new SubmissionPlan.Settings(), TemplateResolver.Resolved.EMPTY, "dev_queue"));
        }
    }
}
