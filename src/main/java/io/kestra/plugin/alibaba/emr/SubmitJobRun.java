package io.kestra.plugin.alibaba.emr;

import com.aliyun.emr_serverless_spark20230808.models.JobDriver;
import com.aliyun.emr_serverless_spark20230808.models.StartJobRunRequest;
import com.aliyun.emr_serverless_spark20230808.models.StartJobRunRequest.StartJobRunRequestConfigurationOverrides;
import com.aliyun.emr_serverless_spark20230808.models.StartJobRunRequest.StartJobRunRequestConfigurationOverridesConfigurations;
import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.enums.MonacoLanguages;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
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
        Run SQL, a JAR or a PySpark script in an existing workspace and queue. Submitted jobs consume cloud resources.
        The task waits for success by default. Set `waitForCompletion` to false to return the job run ID immediately.
        """
)
@Plugin(
    examples = {
        @Example(
            title = "Run a Spark SQL statement",
            full = true,
            code = """
                id: emr_submit_sql
                namespace: company.team

                tasks:
                  - id: submit
                    type: io.kestra.plugin.alibaba.emr.SubmitJobRun
                    accessKeyId: "{{ secret('ALIBABA_ACCESS_KEY_ID') }}"
                    accessKeySecret: "{{ secret('ALIBABA_ACCESS_KEY_SECRET') }}"
                    region: cn-hangzhou
                    workspaceId: w-example
                    resourceQueueId: batch
                    sql: "SELECT 1"
                    sparkConf:
                      spark.driver.cores: "1"
                      spark.driver.memory: "4g"
                      spark.executor.cores: "1"
                      spark.executor.memory: "4g"
                    timeout: PT15M
                """
        )
    }
)
public class SubmitJobRun extends AbstractEmr {
    @Schema(
        title = "Resource queue ID",
        description = """
            Name of an existing resource queue in the workspace.
            """
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> resourceQueueId;

    @Schema(
        title = "Job name",
        description = """
            Up to 128 characters. Defaults to a name derived from the client token.
            """
    )
    @PluginProperty(group = "main")
    private Property<String> name;

    @Schema(
        title = "Code type",
        description = """
            SQL (default), JAR or PYTHON for PySpark.
            """
    )
    @Builder.Default
    @PluginProperty(group = "main")
    private Property<CodeType> codeType = Property.ofValue(CodeType.SQL);

    @Schema(
        title = "SQL statement",
        description = """
            Inline Spark SQL. For a SQL file use entryPoint instead.
            """
    )
    @PluginProperty(group = "main", language = MonacoLanguages.SQL)
    private Property<String> sql;

    @Schema(
        title = "Entry point",
        description = """
            OSS URI of a SQL file, application JAR or PySpark script.
            """
    )
    @PluginProperty(group = "main")
    private Property<String> entryPoint;

    @Schema(
        title = "Main class",
        description = """
            Fully qualified application class, required for JAR jobs only.
            """
    )
    @PluginProperty(group = "main")
    private Property<String> mainClass;

    @Schema(
        title = "Entry point arguments",
        description = """
            Ordered arguments passed to the Spark application.
            """
    )
    @PluginProperty(group = "main")
    private Property<List<String>> entryPointArguments;

    @Schema(
        title = "Spark configuration",
        description = """
            Settings for spark-defaults.conf. Supply driver and executor cores and memory when required by EMR.
            The task forwards only the settings you provide.
            """
    )
    @PluginProperty(group = "processing")
    private Property<Map<String, String>> sparkConf;

    @Schema(
        title = "Release version",
        description = """
            Optional Spark engine release available in the workspace.
            """
    )
    @PluginProperty(group = "advanced")
    private Property<String> releaseVersion;

    @Schema(
        title = "Execution timeout",
        description = """
            Maximum runtime enforced by EMR even after an asynchronous submission. Minimum PT1S.
            """
    )
    @PluginProperty(group = "execution")
    private Property<Duration> executionTimeout;

    @Schema(
        title = "Wait for completion",
        description = """
            Wait for the job to succeed. Set to false to monitor it later with WaitForJobRun.
            """
    )
    @Builder.Default
    @PluginProperty(group = "execution")
    private Property<Boolean> waitForCompletion = Property.ofValue(true);

    @Schema(
        title = "Client token",
        description = """
            Idempotency token of 1 to 64 characters. Defaults to a stable token per task run attempt. A Kestra retry creates a new token.
            """
    )
    @PluginProperty(group = "advanced")
    private Property<String> clientToken;

    @Override
    protected boolean ownsJob() {
        return true;
    }

    @Override
    protected Output execute(RunContext runContext, SparkJob job) throws Exception {
        var rWait = runContext.render(waitForCompletion).as(Boolean.class).orElse(true);
        var rToken = runContext.render(clientToken).as(String.class).orElseGet(() -> defaultToken(runContext));
        var rName = runContext.render(name).as(String.class).orElse("kestra-" + Integer.toUnsignedString(rToken.hashCode(), 36));
        var rTimeout = runContext.render(executionTimeout).as(Duration.class).orElse(null);
        if (rToken.isBlank() || rToken.length() > 64) {
            throw new IllegalArgumentException("clientToken must contain 1 to 64 characters");
        }
        if (rName.isBlank() || rName.length() > 128) {
            throw new IllegalArgumentException("name must contain 1 to 128 characters");
        }
        if (rTimeout != null && rTimeout.compareTo(Duration.ofSeconds(1)) < 0) {
            throw new IllegalArgumentException("executionTimeout must be at least PT1S");
        }
        if (rTimeout != null && rTimeout.toSeconds() > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("executionTimeout exceeds the EMR limit of " + Integer.MAX_VALUE + " seconds");
        }
        var rType = runContext.render(codeType).as(CodeType.class).orElse(CodeType.SQL);
        var request = new StartJobRunRequest()
            .setResourceQueueId(required(runContext, resourceQueueId, "resourceQueueId"))
            .setName(rName)
            .setClientToken(rToken)
            .setCodeType(rType.name())
            .setExecutionTimeoutSeconds(rTimeout == null ? null : (int) rTimeout.toSeconds())
            .setReleaseVersion(runContext.render(releaseVersion).as(String.class).orElse(null))
            .setJobDriver(driver(runContext, rType))
            .setConfigurationOverrides(configuration(runContext.render(sparkConf).asMap(String.class, String.class)));
        var submitted = job.submit(request);
        return rWait ? job.awaitCompletion() : submitted;
    }

    private JobDriver driver(RunContext runContext, CodeType type) throws IllegalVariableEvaluationException {
        var rSql = runContext.render(sql).as(String.class).orElse(null);
        var rFile = runContext.render(entryPoint).as(String.class).orElse(null);
        var rClass = runContext.render(mainClass).as(String.class).orElse(null);
        if (rFile != null && !rFile.matches("oss://[^/\\s]+/.+")) {
            throw new IllegalArgumentException("entryPoint must be an OSS file URI");
        }
        if (rClass != null && type != CodeType.JAR) {
            throw new IllegalArgumentException("mainClass only applies to JAR jobs");
        }
        var submit = new JobDriver.JobDriverSparkSubmit();
        var args = new ArrayList<String>();
        switch (type) {
            case SQL -> {
                if ((rSql == null) == (rFile == null) || (rSql != null && rSql.isBlank())) {
                    throw new IllegalArgumentException("For SQL supply exactly one of sql or entryPoint");
                }
                submit.setSparkSubmitParameters("--class org.apache.spark.sql.hive.thriftserver.SparkSQLCLIDriver");
                args.addAll(rSql == null ? List.of("-f", rFile) : List.of("-e", rSql));
            }
            case JAR, PYTHON -> {
                if (rFile == null || rSql != null) {
                    throw new IllegalArgumentException("For JAR or PYTHON provide entryPoint and omit sql");
                }
                submit.setEntryPoint(rFile);
                if (type == CodeType.JAR) {
                    if (rClass == null || !rClass.matches("[\\w.$]+")) {
                        throw new IllegalArgumentException("JAR jobs require a valid mainClass");
                    }
                    submit.setSparkSubmitParameters("--class " + rClass);
                }
            }
        }
        args.addAll(runContext.render(entryPointArguments).asList(String.class));
        return new JobDriver().setSparkSubmit(submit.setEntryPointArguments(args));
    }

    private static StartJobRunRequestConfigurationOverrides configuration(Map<String, String> values) {
        if (values.isEmpty()) return null;
        var configs = values.entrySet().stream().map(e ->
            new StartJobRunRequestConfigurationOverridesConfigurations()
                .setConfigFileName("spark-defaults.conf")
                .setConfigItemKey(e.getKey())
                .setConfigItemValue(e.getValue())).toList();
        return new StartJobRunRequestConfigurationOverrides().setConfigurations(configs);
    }

    private static String defaultToken(RunContext runContext) {
        var taskRun = runContext.taskRunInfo();
        if (taskRun == null || taskRun.taskRunId() == null || taskRun.taskRunId().isBlank()) {
            return UUID.randomUUID().toString();
        }
        var variables = runContext.getVariables().get("taskrun");
        var attempt = variables instanceof Map<?, ?> task && task.get("attemptsCount") instanceof Number count
            ? count.intValue() : 0;
        var seed = taskRun.taskRunId() + ":" + attempt;
        return UUID.nameUUIDFromBytes(seed.getBytes(StandardCharsets.UTF_8)).toString();
    }

    public enum CodeType {
        SQL, JAR, PYTHON
    }
}
