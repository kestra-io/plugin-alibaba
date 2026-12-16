package io.kestra.plugin.alibaba.emr;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class JobSpecTest {
    private JobSpec spec(String type, String sql, String file) {
        return new JobSpec("cn-hangzhou", "w-test", "dev_queue", "demo", type, sql, file,
            List.of(), null, Map.of("spark.executor.instances", "1"), "esr-3.5.2", 600);
    }

    @Test void inlineSqlIsOneArgument() {
        String sql = "SELECT 'quoted value', 1;\nSELECT '中文'";
        var request = spec("SQL", sql, null).request("abc");
        var driver = request.getJobDriver().getSparkSubmit();
        assertEquals(List.of("-e", sql), driver.getEntryPointArguments());
        assertNull(driver.getEntryPoint());
        assertTrue(driver.getSparkSubmitParameters().endsWith(".SparkSQLCLIDriver"));
        assertEquals("1", request.getConfigurationOverrides().getConfigurations().getFirst().getConfigItemValue());
        assertEquals("esr-3.5.2", request.getReleaseVersion());
        assertEquals(600, request.getExecutionTimeoutSeconds());
    }

    @Test void sqlFilePassedWithFileFlag() {
        var driver = spec("SQL", null, "oss://bucket/job.sql").request("token").getJobDriver().getSparkSubmit();
        assertEquals(List.of("-f", "oss://bucket/job.sql"), driver.getEntryPointArguments());
    }

    @Test void resourceDefaultsAndOverrides() {
        var request = new JobSpec("cn-hangzhou", "w-test", "dev_queue", "demo", "SQL", "SELECT 1",
            null, List.of(), null, Map.of("spark.driver.memory", "8g"), null, null).request("abc");
        var items = request.getConfigurationOverrides().getConfigurations();
        var sizes = items.stream().collect(java.util.stream.Collectors.toMap(
            item -> item.getConfigItemKey(), item -> item.getConfigItemValue()));
        assertEquals(Map.of("spark.driver.memory", "8g", "spark.driver.cores", "1",
            "spark.executor.memory", "4g", "spark.executor.cores", "1"), sizes);
    }

    @Test void invalidJobsFailBeforeNetwork() {
        assertThrows(IllegalArgumentException.class, () -> spec("SQL", "SELECT 1", "oss://b/a.sql").request("a"));
        assertThrows(IllegalArgumentException.class, () -> spec("SQL", " ", null).request("a"));
        assertThrows(IllegalArgumentException.class, () -> spec("JAR", null, null).request("a"));
        assertThrows(IllegalArgumentException.class, () -> spec("PYTHON", null, "/tmp/job.py").request("a"));
        assertThrows(IllegalArgumentException.class, () -> spec("SQL", "SELECT 1", null).request("x".repeat(65)));
    }

    @Test void idempotencyIsPerTaskRun() {
        String token = JobSpec.token("e", "task1");
        assertEquals(token, JobSpec.token("e", "task1"));
        assertNotEquals(token, JobSpec.token("e", "task2"));
        assertNotEquals(token, JobSpec.token("e2", "task1"));
        assertTrue(token.length() <= 64);
    }

    @Test void limitsPlaintextEndpointsToLocalEmulators() {
        assertEquals("https://emr-serverless-spark.cn-hangzhou.aliyuncs.com",
            EmrTask.endpoint("cn-hangzhou", null).toString());
        assertEquals(1234, EmrTask.endpoint("cn-hangzhou", "http://localhost:1234").getPort());
        for (var unsafe : List.of("https://name@example.com", "http://api.example.com",
            "https://example.com?token=private", "https://example.com/path", "invalid")) {
            var failure = assertThrows(IllegalArgumentException.class, () -> EmrTask.endpoint("cn-hangzhou", unsafe));
            assertFalse(failure.getMessage().contains(unsafe));
        }
    }
}
