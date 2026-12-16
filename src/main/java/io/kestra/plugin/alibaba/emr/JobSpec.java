package io.kestra.plugin.alibaba.emr;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Pattern;

import com.aliyun.emr_serverless_spark20230808.models.JobDriver;
import com.aliyun.emr_serverless_spark20230808.models.StartJobRunRequest;
import com.aliyun.emr_serverless_spark20230808.models.StartJobRunRequest.StartJobRunRequestConfigurationOverrides;
import com.aliyun.emr_serverless_spark20230808.models.StartJobRunRequest.StartJobRunRequestConfigurationOverridesConfigurations;

record JobSpec(String regionId, String workspaceId, String queue, String name, String codeType,
               String sql, String entryPoint, List<String> arguments, String parameters,
               Map<String, String> conf, String release, Integer executionTimeoutSeconds) {
    private static final String SQL_MAIN = "--class org.apache.spark.sql.hive.thriftserver.SparkSQLCLIDriver";
    private static final Pattern CLASS = Pattern.compile("(?:^|\\s)--class(?:=|\\s)");

    static String token(String execution, String taskRun) {
        return UUID.nameUUIDFromBytes((execution + "/" + taskRun).getBytes(StandardCharsets.UTF_8)).toString();
    }

    StartJobRunRequest request(String token) {
        if (!regionId.matches("[a-z0-9]+(?:-[a-z0-9]+)+") || !workspaceId.matches("w-[A-Za-z0-9-]+")) {
            throw new IllegalArgumentException("Invalid regionId or workspaceId");
        }
        if (name.isBlank() || name.length() > 128 || queue.isBlank()) {
            throw new IllegalArgumentException("Provide a name (1–128 characters) and resourceQueueId");
        }
        if (token.isBlank() || token.length() > 64) {
            throw new IllegalArgumentException("clientToken must contain 1–64 characters");
        }
        if (executionTimeoutSeconds != null && executionTimeoutSeconds <= 0) {
            throw new IllegalArgumentException("executionTimeoutSeconds must be positive");
        }
        var driver = new JobDriver.JobDriverSparkSubmit();
        if (entryPoint != null && !entryPoint.matches("oss://[^/\\s]+/.+")) {
            throw new IllegalArgumentException("entryPoint must be an OSS file URI");
        }
        switch (codeType) {
            case "SQL" -> {
                if ((sql == null) == (entryPoint == null) || (sql != null && sql.isBlank())) {
                    throw new IllegalArgumentException("For SQL supply exactly one of sql or entryPoint");
                }
                if (parameters != null && CLASS.matcher(parameters).find()) {
                    throw new IllegalArgumentException("SQL already has a --class argument");
                }
                List<String> args = new ArrayList<>(sql != null ? List.of("-e", sql) : List.of("-f", entryPoint));
                args.addAll(arguments);
                driver.setEntryPointArguments(args).setSparkSubmitParameters(
                    parameters == null ? SQL_MAIN : SQL_MAIN + " " + parameters);
            }
            case "PYTHON", "JAR" -> {
                if (entryPoint == null || sql != null) {
                    throw new IllegalArgumentException("For JAR or PYTHON provide entryPoint and omit sql");
                }
                driver.setEntryPoint(entryPoint).setEntryPointArguments(arguments).setSparkSubmitParameters(parameters);
            }
            default -> throw new IllegalArgumentException("codeType must be SQL, JAR or PYTHON");
        }
        var result = new StartJobRunRequest().setRegionId(regionId).setName(name).setCodeType(codeType)
            .setResourceQueueId(queue).setClientToken(token).setReleaseVersion(release)
            .setExecutionTimeoutSeconds(executionTimeoutSeconds)
            .setJobDriver(new JobDriver().setSparkSubmit(driver));
        // EMR validates all four resource settings. Match the serverless spark-submit
        // client's defaults while preserving explicit task configuration.
        var settings = new LinkedHashMap<>(conf);
        settings.putIfAbsent("spark.driver.cores", "1");
        settings.putIfAbsent("spark.driver.memory", "4g");
        settings.putIfAbsent("spark.executor.cores", "1");
        settings.putIfAbsent("spark.executor.memory", "4g");
        var configs = settings.entrySet().stream().map(e ->
            new StartJobRunRequestConfigurationOverridesConfigurations()
                .setConfigFileName("spark-defaults.conf").setConfigItemKey(e.getKey())
                .setConfigItemValue(e.getValue())).toList();
        result.setConfigurationOverrides(
            new StartJobRunRequestConfigurationOverrides().setConfigurations(configs));
        return result;
    }
}
