package io.kestra.plugin.alibaba.emr;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.enums.MonacoLanguages;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.swagger.v3.oas.annotations.media.Schema;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@SuperBuilder
@ToString(onlyExplicitlyIncluded = true, callSuper = false)
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Submit an EMR Serverless Spark job",
    description = """
        Run Spark SQL, a JAR or a PySpark script in an existing Alibaba Cloud EMR Serverless Spark workspace.
        Use `dryRun` to preview the queue, template and resources. A submitted job consumes cloud resources.
        Task properties take precedence over `sparkConf`, then `sparkSubmitParameters`, template settings and built-in defaults.
        The task waits for success by default. Set `waitForCompletion` to false to return the job run ID immediately.
        """
)
@Plugin(
    examples = {
        @Example(
            title = "Preview the default queue and resources for a SQL job",
            full = true,
            code = """
                id: emr_spark_preview
                namespace: company.team

                inputs:
                  - id: workspace
                    type: STRING

                tasks:
                  - id: preview
                    type: io.kestra.plugin.alibaba.emr.SubmitJobRun
                    accessKeyId: "{{ secret('ALIBABA_ACCESS_KEY_ID') }}"
                    accessKeySecret: "{{ secret('ALIBABA_ACCESS_KEY_SECRET') }}"
                    region: cn-hangzhou
                    workspaceId: "{{ inputs.workspace }}"
                    sql: SELECT 1
                    dryRun: true
                """
        ),
        @Example(
            title = "Submit a PySpark script from OSS and log the job run ID",
            full = true,
            code = """
                id: emr_spark_submit
                namespace: company.team

                inputs:
                  - id: workspace
                    type: STRING
                  - id: script
                    type: STRING
                    description: OSS URI of the PySpark script

                tasks:
                  - id: submit
                    type: io.kestra.plugin.alibaba.emr.SubmitJobRun
                    accessKeyId: "{{ secret('ALIBABA_ACCESS_KEY_ID') }}"
                    accessKeySecret: "{{ secret('ALIBABA_ACCESS_KEY_SECRET') }}"
                    region: cn-hangzhou
                    workspaceId: "{{ inputs.workspace }}"
                    name: daily-report
                    entryPoint: "{{ inputs.script }}"
                    executorCores: 2
                    executorMemory: 8g
                    executionTimeoutSeconds: 600
                    waitForCompletion: false

                  - id: log
                    type: io.kestra.plugin.core.log.Log
                    message: "{{ outputs.submit.jobRunId }}"
                """
        )
    }
)
public class SubmitJobRun extends MonitoredTask {

    @Schema(
        title = "Resource queue",
        description = "Name of the workspace queue. If omitted, the task looks up a development queue."
    )
    @PluginProperty(group = "main")
    private Property<String> resourceQueueId;

    @Schema(
        title = "Job name",
        description = "Name shown in EMR, up to 128 characters. If no name is configured, use the Spark application name or generate one from the client token."
    )
    @PluginProperty(group = "main")
    private Property<String> name;

    @Schema(
        title = "Job type",
        description = "The task infers the type from inline SQL or the .sql, .jar or .py extension of the entry point.",
        allowableValues = {"SQL", "JAR", "PYTHON"}
    )
    @PluginProperty(group = "main")
    private Property<String> codeType;

    @Schema(
        title = "Spark SQL",
        description = "Inline SQL statement. Provide exactly one of `sql` and `entryPoint`."
    )
    @PluginProperty(group = "main", language = MonacoLanguages.SQL)
    private Property<String> sql;

    @Schema(
        title = "SQL variables",
        description = "Replace `${key}` in inline SQL or pass each key and value as `--hivevar` for an OSS SQL file. Use trusted values because inline substitution does not escape SQL."
    )
    @PluginProperty(group = "processing")
    private Property<Map<String, String>> sqlDefines;

    @Schema(
        title = "Job entry point",
        description = "OSS URI of a JAR, PySpark script or SQL file that EMR can read, for example `oss://my-bucket/jobs/report.py`."
    )
    @PluginProperty(group = "main")
    private Property<String> entryPoint;

    @Schema(
        title = "Application arguments",
        description = "Arguments passed to the application in order. Put each argument in a separate list element to preserve spaces."
    )
    @PluginProperty(group = "main")
    private Property<List<String>> entryPointArguments;

    @Schema(
        title = "Main class",
        description = "Fully qualified Java or Scala main class for a JAR job. Overrides `--class` in `sparkSubmitParameters`."
    )
    @PluginProperty(group = "main")
    private Property<String> mainClass;

    @Schema(
        title = "Spark submit options",
        description = "Options such as `--executor-memory 8g --conf spark.sql.shuffle.partitions=64`. The task parses supported options locally without invoking a shell. Use `entryPointArguments` for application arguments."
    )
    @PluginProperty(group = "processing")
    private Property<String> sparkSubmitParameters;

    @Schema(
        title = "Spark configuration",
        description = "Spark property names and values for `spark-defaults.conf`. These override command-line options and the selected template."
    )
    @PluginProperty(group = "processing")
    private Property<Map<String, String>> sparkConf;

    @Schema(
        title = "Use the default template",
        description = "Look up the workspace default template when no selector is set. Defaults to true. An explicit template ID or name always triggers a lookup."
    )
    @PluginProperty(group = "processing")
    private Property<Boolean> enableTemplate;

    @Schema(
        title = "Template ID",
        description = "Workspace template ID. Specify either `templateBizId` or `templateName`."
    )
    @PluginProperty(group = "processing")
    private Property<String> templateBizId;

    @Schema(
        title = "Template name",
        description = "Exact name of a workspace template. The task fails if the name is missing or ambiguous. Use `templateBizId` to select a specific match."
    )
    @PluginProperty(group = "processing")
    private Property<String> templateName;

    @Schema(
        title = "Release version",
        description = "Internal EMR Spark release identifier. Specify either `releaseVersion` or `displayReleaseVersion`."
    )
    @PluginProperty(group = "advanced")
    private Property<String> releaseVersion;

    @Schema(
        title = "Display release version",
        description = "Spark release name shown in the EMR console. Overrides the template version."
    )
    @PluginProperty(group = "advanced")
    private Property<String> displayReleaseVersion;

    @Schema(
        title = "Fusion acceleration",
        description = "Enable or disable Fusion on a supported release. Selecting a release explicitly clears the template's Fusion setting."
    )
    @PluginProperty(group = "advanced")
    private Property<Boolean> fusion;

    @Schema(
        title = "Job tags",
        description = "Key-value pairs to attach to the EMR job. Explicit tags override matching `spark.tags.*` properties."
    )
    @PluginProperty(group = "advanced")
    private Property<Map<String, String>> tags;

    @Schema(
        title = "Driver cores",
        description = "CPU cores for the Spark driver. Defaults to one core when the configuration and template omit this setting.",
        minimum = "1"
    )
    @PluginProperty(group = "processing")
    private Property<Integer> driverCores;

    @Schema(
        title = "Driver memory",
        description = "Spark driver memory with an `m` or `g` suffix, for example `4096m` or `4g`. Defaults to `4g` when unspecified."
    )
    @PluginProperty(group = "processing")
    private Property<String> driverMemory;

    @Schema(
        title = "Executor cores",
        description = "CPU cores per Spark executor. Defaults to one core when the configuration and template omit this setting.",
        minimum = "1"
    )
    @PluginProperty(group = "processing")
    private Property<Integer> executorCores;

    @Schema(
        title = "Executor memory",
        description = "Memory per executor with an `m` or `g` suffix, for example `8192m` or `8g`. Defaults to `4g` when unspecified."
    )
    @PluginProperty(group = "processing")
    private Property<String> executorMemory;

    @Schema(
        title = "Executor count",
        description = "Number of executor instances to request. With dynamic allocation enabled, omit this field to discard a fixed count inherited from the template.",
        minimum = "0"
    )
    @PluginProperty(group = "processing")
    private Property<Integer> numExecutors;

    @Schema(
        title = "Network service ID",
        description = "Workspace network service to use for the Spark job. Overrides `--network-service-id`."
    )
    @PluginProperty(group = "advanced")
    private Property<String> networkServiceId;

    @Schema(
        title = "Additional JARs",
        description = "JARs to add to the driver and executor classpaths. Specify one URI per element."
    )
    @PluginProperty(group = "advanced")
    private Property<List<String>> jars;

    @Schema(
        title = "Distributed files",
        description = "Files to distribute to the executors. Specify one URI per element."
    )
    @PluginProperty(group = "advanced")
    private Property<List<String>> files;

    @Schema(
        title = "Distributed archives",
        description = "Archives to extract in the working directory of each executor. Specify one URI per element."
    )
    @PluginProperty(group = "advanced")
    private Property<List<String>> archives;

    @Schema(
        title = "Python dependencies",
        description = "Python files or archives to distribute with the PySpark application. Specify one URI per element."
    )
    @PluginProperty(group = "advanced")
    private Property<List<String>> pyFiles;

    @Schema(
        title = "Maven packages",
        description = "Maven coordinates to resolve for the Spark job. Use one `groupId:artifactId:version` per element."
    )
    @PluginProperty(group = "advanced")
    private Property<List<String>> packages;

    @Schema(
        title = "Maven repositories",
        description = "Additional Maven repository URLs for resolving `packages`. Specify one URL per element."
    )
    @PluginProperty(group = "advanced")
    private Property<List<String>> repositories;

    @Schema(
        title = "EMR timeout in seconds",
        description = "Maximum job duration enforced by EMR. When waiting for completion, set a longer Kestra task `timeout` to allow for submission and polling.",
        minimum = "1"
    )
    @PluginProperty(group = "execution")
    private Property<Integer> executionTimeoutSeconds;

    @Schema(
        title = "Wait for completion",
        description = "Wait for the job to succeed or fail. Set to false to return `jobRunId` as soon as EMR accepts the request."
    )
    @PluginProperty(group = "execution")
    @Builder.Default
    private Property<Boolean> waitForCompletion = Property.ofValue(true);

    @Schema(
        title = "Preview submission",
        description = "Resolve the template, queue and resource settings without creating a job. The task can still call read-only EMR APIs. Defaults to false."
    )
    @PluginProperty(group = "execution")
    private Property<Boolean> dryRun;

    @Schema(
        title = "Idempotency token",
        description = "Optional token of 1 to 64 characters. The default derives from the execution and task run IDs when available, so attempts of the same task run use the same token."
    )
    @PluginProperty(group = "advanced")
    private Property<String> clientToken;

    @Override
    protected boolean ownsJob() {
        return true;
    }

    @Override
    protected JobResult prepare(RunContext runContext, SparkApi api) throws Exception {
        var rOptions = SparkOptions.parse(value(runContext, sparkSubmitParameters));
        var rSettings = new SubmissionPlan.Settings()
            .overlay(rOptions.conf())
            .overlay(runContext.render(sparkConf).asMap(String.class, String.class))
            .overlay(renderOverrides(runContext));
        var rDefines = new LinkedHashMap<>(rOptions.defines());
        rDefines.putAll(runContext.render(sqlDefines).asMap(String.class, String.class));
        var rToken = runContext.render(clientToken).as(String.class).orElseGet(() -> defaultToken(runContext));
        var rInput = new SubmissionPlan.Input(
            api.region(),
            api.workspace(),
            rToken,
            value(runContext, codeType),
            value(runContext, sql),
            value(runContext, entryPoint),
            runContext.render(entryPointArguments).asList(String.class),
            runContext.render(mainClass).as(String.class).orElse(rOptions.mainClass()),
            rDefines,
            runContext.render(tags).asMap(String.class, String.class)
        );
        var rDryRun = runContext.render(dryRun).as(Boolean.class).orElse(false);
        var rWaitForCompletion = runContext.render(waitForCompletion).as(Boolean.class).orElse(true);

        var resolver = new TemplateResolver(api.client(), api.region(), api.workspace());
        var template = api.call(rSettings.templateName() == null ? "GetTemplate" : "ListTemplate",
            () -> resolver.resolve(rSettings.enabled(), rSettings.templateId(), rSettings.templateName()));
        checkStopped();
        var queue = api.call("ListWorkspaceQueues", () -> resolver.resolveQueue(rSettings.queue()));
        var plan = SubmissionPlan.create(rInput, rSettings, template, queue);
        runContext.logger().info("EMR workspace={}, queue={}, template={}, dryRun={}", api.workspace(), queue,
            template.bizId() == null ? "none" : template.bizId(), rDryRun);
        checkStopped();
        var result = api.submit(plan, rDryRun);
        return rDryRun || !rWaitForCompletion ? result : null;
    }

    private static String defaultToken(RunContext runContext) {
        var taskRun = runContext.taskRunInfo();
        if (taskRun == null || taskRun.taskRunId() == null || taskRun.taskRunId().isBlank()) {
            // A context without task run metadata must not reuse a constant token.
            return UUID.randomUUID().toString();
        }
        // Kestra 1.3 can expose execution.id without populating taskRunInfo().executionId().
        var executionId = taskRun.executionId();
        if (executionId == null && runContext.getVariables().get("execution") instanceof Map<?, ?> execution
            && execution.get("id") instanceof String id) {
            executionId = id;
        }
        return JobSpec.token(executionId == null ? "" : executionId, taskRun.taskRunId());
    }

    private Map<String, String> renderOverrides(RunContext runContext) throws Exception {
        var rFields = new LinkedHashMap<String, String>();
        put(rFields, SubmissionPlan.NAME, value(runContext, name));
        put(rFields, SubmissionPlan.QUEUE, value(runContext, resourceQueueId));
        put(rFields, SubmissionPlan.ENABLE_TEMPLATE, runContext.render(enableTemplate).as(Boolean.class).orElse(null));
        put(rFields, SubmissionPlan.TEMPLATE_ID, value(runContext, templateBizId));
        put(rFields, SubmissionPlan.TEMPLATE_NAME, value(runContext, templateName));
        put(rFields, SubmissionPlan.RELEASE, value(runContext, releaseVersion));
        put(rFields, SubmissionPlan.DISPLAY, value(runContext, displayReleaseVersion));
        put(rFields, SubmissionPlan.FUSION, runContext.render(fusion).as(Boolean.class).orElse(null));
        put(rFields, SubmissionPlan.TIMEOUT, renderNumber(runContext, executionTimeoutSeconds, "executionTimeoutSeconds", 1));
        put(rFields, "spark.driver.cores", renderNumber(runContext, driverCores, "driverCores", 1));
        put(rFields, "spark.executor.cores", renderNumber(runContext, executorCores, "executorCores", 1));
        put(rFields, "spark.driver.memory", value(runContext, driverMemory));
        put(rFields, "spark.executor.memory", value(runContext, executorMemory));
        put(rFields, "spark.executor.instances", renderNumber(runContext, numExecutors, "numExecutors", 0));
        put(rFields, "spark.emr.serverless.network.service.name", value(runContext, networkServiceId));
        csv(rFields, "spark.jars", runContext.render(jars).asList(String.class));
        csv(rFields, "spark.files", runContext.render(files).asList(String.class));
        csv(rFields, "spark.archives", runContext.render(archives).asList(String.class));
        csv(rFields, "spark.submit.pyFiles", runContext.render(pyFiles).asList(String.class));
        csv(rFields, "spark.jars.packages", runContext.render(packages).asList(String.class));
        csv(rFields, "spark.jars.repositories", runContext.render(repositories).asList(String.class));
        return rFields;
    }

    private static Integer renderNumber(RunContext runContext, Property<Integer> property, String field, int minimum)
        throws IllegalVariableEvaluationException {
        var rValue = runContext.render(property).as(Integer.class).orElse(null);
        if (rValue != null && rValue < minimum) {
            throw new IllegalArgumentException("`" + field + "` must be at least " + minimum);
        }
        return rValue;
    }

    private static void put(Map<String, String> fields, String key, Object value) {
        if (value == null) {
            return;
        }
        if (value.toString().isBlank()) {
            throw new IllegalArgumentException("Empty value for " + key);
        }
        fields.put(key, value.toString());
    }

    private static void csv(Map<String, String> fields, String key, List<String> items) {
        if (items.isEmpty()) {
            return;
        }
        if (items.stream().anyMatch(item -> item == null || item.isBlank() || item.contains(","))) {
            throw new IllegalArgumentException("Use one item per element for " + key);
        }
        put(fields, key, String.join(",", items));
    }
}
