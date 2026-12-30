package io.kestra.plugin.alibaba.emr;

import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import com.github.tomakehurst.wiremock.http.RequestMethod;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTaskException;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.serializers.JacksonMapper;
import io.kestra.plugin.alibaba.AbstractConnection;
import io.kestra.plugin.alibaba.emr.SubmitJobRun.CodeType;
import jakarta.inject.Inject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static com.github.tomakehurst.wiremock.client.WireMock.delete;
import static com.github.tomakehurst.wiremock.client.WireMock.deleteRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.equalToJson;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.getRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.okJson;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static com.github.tomakehurst.wiremock.stubbing.Scenario.STARTED;
import static io.kestra.core.models.property.Property.ofValue;
import static org.awaitility.Awaitility.await;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
@Timeout(15)
class EmrTest {
    private static final String JOBS = "/api/v1/workspaces/w-demo/jobRuns";
    private static final String JOB = JOBS + "/jr-1";
    private static final String ACCEPTED = "{\"jobRunId\":\"jr-1\",\"requestId\":\"req-1\"}";
    private WireMockServer wireMock;

    @Inject
    private RunContextFactory runContextFactory;

    @BeforeEach
    void startServer() {
        wireMock = new WireMockServer(WireMockConfiguration.options().dynamicPort());
        wireMock.start();
    }

    @AfterEach
    void stopServer() {
        wireMock.stop();
    }

    @Test
    void submitsRenderedSqlWithStsAndWaitsByDefault() throws Exception {
        wireMock.stubFor(post(urlPathEqualTo(JOBS)).willReturn(okJson(ACCEPTED)));
        wireMock.stubFor(get(urlPathEqualTo(JOB)).willReturn(okJson(job("Success"))));

        var output = submit()
            .securityToken(Property.ofExpression("{{ token }}"))
            .sql(Property.ofExpression("SELECT {{ value }}"))
            .sparkConf(ofValue(Map.of("spark.driver.cores", "2")))
            .clientToken(ofValue("token-1"))
            .build().run(runContextFactory.of(Map.of("value", 42, "token", "sts-token")));

        assertThat(output.getJobRunId(), is("jr-1"));
        assertThat(output.getState(), is("Success"));
        var requests = wireMock.findAll(postRequestedFor(urlPathEqualTo(JOBS))
            .withHeader("x-acs-security-token", equalTo("sts-token"))
            .withQueryParam("regionId", equalTo("cn-hangzhou")));
        assertThat(requests, hasSize(1));
        var body = JacksonMapper.ofJson().readTree(requests.getFirst().getBody());
        assertThat(body.path("codeType").asText(), is("SQL"));
        assertThat(body.path("resourceQueueId").asText(), is("batch"));
        assertThat(body.path("clientToken").asText(), is("token-1"));
        var driver = body.at("/jobDriver/sparkSubmit");
        assertThat(driver.at("/entryPointArguments/0").asText(), is("-e"));
        assertThat(driver.at("/entryPointArguments/1").asText(), is("SELECT 42"));
        assertThat(driver.path("sparkSubmitParameters").asText(), containsString("SparkSQLCLIDriver"));
        var settings = new HashMap<String, String>();
        for (var item : body.at("/configurationOverrides/configurations")) {
            assertThat(item.path("configFileName").asText(), is("spark-defaults.conf"));
            assertThat(settings.put(item.path("configItemKey").asText(), item.path("configItemValue").asText()), nullValue());
        }
        assertThat(settings.get("spark.driver.cores"), is("2"));
        assertThat(settings.size(), is(1));
        wireMock.verify(1, getRequestedFor(urlPathEqualTo(JOB)).withHeader("x-acs-security-token", equalTo("sts-token")));
        assertThat(wireMock.getAllServeEvents(), hasSize(2));
    }

    @Test
    void runsSqlFromOssWithAServiceTimeout() throws Exception {
        wireMock.stubFor(post(urlPathEqualTo(JOBS)).willReturn(okJson(ACCEPTED)));
        submit().entryPoint(ofValue("oss://jobs/script.sql")).executionTimeout(ofValue(Duration.ofMinutes(10)))
            .waitForCompletion(ofValue(false)).build().run(runContextFactory.of(Map.of()));

        wireMock.verify(1, postRequestedFor(urlPathEqualTo(JOBS)).withRequestBody(equalToJson("""
            {"executionTimeoutSeconds":600,"jobDriver":{"sparkSubmit":{"entryPointArguments":["-f","oss://jobs/script.sql"]}}}
            """, false, true)));
    }

    @Test
    void submitsJarWithoutPollingAndReusesClientTokenWithinAnAttempt() throws Exception {
        wireMock.stubFor(post(urlPathEqualTo(JOBS)).inScenario("retry").whenScenarioStateIs(STARTED)
            .willReturn(okJson("{\"Code\":\"ServiceUnavailable\",\"Message\":\"Try again\"}").withStatus(503))
            .willSetStateTo("retry"));
        wireMock.stubFor(post(urlPathEqualTo(JOBS)).inScenario("retry").whenScenarioStateIs("retry")
            .willReturn(okJson(ACCEPTED)));
        var task = submit().codeType(ofValue(CodeType.JAR)).entryPoint(ofValue("oss://jobs/app.jar"))
            .mainClass(ofValue("example.Main")).waitForCompletion(ofValue(false)).build();
        var context = runContextFactory.of(Map.of("execution", Map.of("id", "exec-1"), "taskrun", Map.of("id", "task-1")));

        assertThrows(IllegalStateException.class, () -> task.run(context));
        var output = task.run(context);
        assertThat(output.getState(), is("Submitted"));
        assertThat(output.getJobRunId(), is("jr-1"));
        var requests = wireMock.findAll(postRequestedFor(urlPathEqualTo(JOBS)).withRequestBody(equalToJson("""
            {"codeType":"JAR","jobDriver":{"sparkSubmit":{
                "entryPoint":"oss://jobs/app.jar","sparkSubmitParameters":"--class example.Main"}}}
            """, false, true)));
        assertThat(requests, hasSize(2));
        var first = JacksonMapper.ofJson().readTree(requests.getFirst().getBody());
        assertThat(first.path("clientToken").asText().isBlank(), is(false));
        assertThat(first.has("configurationOverrides"), is(false));
        assertThat(first, is(JacksonMapper.ofJson().readTree(requests.getLast().getBody())));
        wireMock.verify(0, getRequestedFor(urlPathEqualTo(JOB)));
    }

    @Test
    void generatesANewClientTokenForEachKestraRetry() throws Exception {
        wireMock.stubFor(post(urlPathEqualTo(JOBS)).willReturn(okJson(ACCEPTED)));
        for (int attempt = 0; attempt < 2; attempt++) {
            var context = runContextFactory.of(Map.of("execution", Map.of("id", "exec-1"),
                "taskrun", Map.of("id", "task-1", "attemptsCount", attempt)));
            submit().sql(ofValue("SELECT 1")).waitForCompletion(ofValue(false)).build().run(context);
        }
        var requests = wireMock.findAll(postRequestedFor(urlPathEqualTo(JOBS)));
        assertThat(requests, hasSize(2));
        var first = JacksonMapper.ofJson().readTree(requests.getFirst().getBody()).path("clientToken");
        var second = JacksonMapper.ofJson().readTree(requests.getLast().getBody()).path("clientToken");
        assertThat(first, not(is(second)));
    }

    @Test
    void preservesPySparkArgumentsIncludingSpaces() throws Exception {
        wireMock.stubFor(post(urlPathEqualTo(JOBS)).willReturn(okJson(ACCEPTED)));
        submit().codeType(ofValue(CodeType.PYTHON)).entryPoint(ofValue("oss://jobs/app.py"))
            .entryPointArguments(ofValue(List.of("--name", "two words")))
            .waitForCompletion(ofValue(false))
            .build().run(runContextFactory.of(Map.of()));

        wireMock.verify(1, postRequestedFor(urlPathEqualTo(JOBS)).withRequestBody(equalToJson("""
            {"codeType":"PYTHON","jobDriver":{"sparkSubmit":{"entryPoint":"oss://jobs/app.py",
             "entryPointArguments":["--name","two words"]}}}
            """, false, true)));
    }

    @Test
    void waitsForAnExistingJobWithoutSubmitting() throws Exception {
        wireMock.stubFor(get(urlPathEqualTo(JOB)).inScenario("wait").whenScenarioStateIs(STARTED)
            .willReturn(okJson(job("Running"))).willSetStateTo("finished"));
        wireMock.stubFor(get(urlPathEqualTo(JOB)).inScenario("wait").whenScenarioStateIs("finished")
            .willReturn(okJson(job("Success"))));

        var output = waitTask().jobRunId(Property.ofExpression("{{ outputs.submit.jobRunId }}")).build()
            .run(runContextFactory.of(Map.of("outputs", Map.of("submit", Map.of("jobRunId", "jr-1")))));

        assertThat(output.getState(), is("Success"));
        wireMock.verify(2, getRequestedFor(urlPathEqualTo(JOB)).withQueryParam("regionId", equalTo("cn-hangzhou")));
        wireMock.verify(0, postRequestedFor(urlPathEqualTo(JOBS)));
    }

    @Test
    void failsOnAnUnknownStateWithoutPollingForever() {
        wireMock.stubFor(get(urlPathEqualTo(JOB)).willReturn(okJson(job("Unexpected"))));
        var failure = assertThrows(RunnableTaskException.class,
            () -> waitTask().build().run(runContextFactory.of(Map.of())));

        assertThat(failure.getMessage(), containsString("Unexpected"));
        assertThat(((AbstractEmr.Output) failure.getOutput()).getJobRunId(), is("jr-1"));
        wireMock.verify(1, getRequestedFor(urlPathEqualTo(JOB)));
    }

    @Test
    void waitsForCancellationToFinish() {
        wireMock.stubFor(get(urlPathEqualTo(JOB)).inScenario("cancel").whenScenarioStateIs(STARTED)
            .willReturn(okJson(job("Cancelling"))).willSetStateTo("finished"));
        wireMock.stubFor(get(urlPathEqualTo(JOB)).inScenario("cancel").whenScenarioStateIs("finished")
            .willReturn(okJson(job("Cancelled"))));

        var failure = assertThrows(RunnableTaskException.class,
            () -> waitTask().build().run(runContextFactory.of(Map.of())));

        assertThat(((AbstractEmr.Output) failure.getOutput()).getState(), is("Cancelled"));
        wireMock.verify(2, getRequestedFor(urlPathEqualTo(JOB)));
    }

    @Test
    void retriesTransientPollingErrorsWithoutResubmitting() throws Exception {
        wireMock.stubFor(post(urlPathEqualTo(JOBS)).willReturn(okJson(ACCEPTED)));
        wireMock.stubFor(get(urlPathEqualTo(JOB)).inScenario("poll").whenScenarioStateIs(STARTED)
            .willReturn(okJson("{\"Code\":\"ServiceUnavailable\"}").withStatus(503)).willSetStateTo("ready"));
        wireMock.stubFor(get(urlPathEqualTo(JOB)).inScenario("poll").whenScenarioStateIs("ready")
            .willReturn(okJson(job("Success"))));

        var output = submit().sql(ofValue("SELECT 1")).build().run(runContextFactory.of(Map.of()));

        assertThat(output.getState(), is("Success"));
        wireMock.verify(1, postRequestedFor(urlPathEqualTo(JOBS)));
        wireMock.verify(2, getRequestedFor(urlPathEqualTo(JOB)));
    }

    @Test
    void recoversFromAReadTimeoutWhilePolling() throws Exception {
        wireMock.stubFor(get(urlPathEqualTo(JOB)).inScenario("slow").whenScenarioStateIs(STARTED)
            .willReturn(okJson(job("Failed")).withFixedDelay(1500)).willSetStateTo("ready"));
        wireMock.stubFor(get(urlPathEqualTo(JOB)).inScenario("slow").whenScenarioStateIs("ready")
            .willReturn(okJson(job("Success"))));

        var output = waitTask().timeout(ofValue(Duration.ofSeconds(1))).build().run(runContextFactory.of(Map.of()));

        assertThat(output.getState(), is("Success"));
        wireMock.verify(2, getRequestedFor(urlPathEqualTo(JOB)));
    }

    @Test
    void stopsAfterThreeConsecutivePollRetries() {
        wireMock.stubFor(get(urlPathEqualTo(JOB))
            .willReturn(okJson("{\"Code\":\"ServiceUnavailable\"}").withStatus(503)));

        var failure = assertThrows(IllegalStateException.class,
            () -> waitTask().build().run(runContextFactory.of(Map.of())));

        assertThat(failure.getMessage(), containsString("503"));
        wireMock.verify(4, getRequestedFor(urlPathEqualTo(JOB)));
    }

    @Test
    void preservesTheJobIdAndReasonForUnsuccessfulJobs() {
        var context = runContextFactory.of(Map.of());
        for (var state : List.of("Failed", "Cancelled", "CancelFailed")) {
            wireMock.stubFor(get(urlPathEqualTo(JOB)).willReturn(okJson("""
                {"jobRun":{"jobRunId":"jr-1","workspaceId":"w-demo","state":"%s",
                  "stateChangeReason":{"code":"JobStopped","message":"Job timed out at https://user:private@example.com"}}}
                """.formatted(state))));
            var failure = assertThrows(RunnableTaskException.class, () -> waitTask().build().run(context));
            var output = (AbstractEmr.Output) failure.getOutput();
            assertThat(output.getJobRunId(), is("jr-1"));
            assertThat(output.getState(), is(state));
            assertThat(output.getErrorCode(), is("JobStopped"));
            assertThat(failure.getMessage(), containsString("Job timed out"));
            assertThat(failure.getMessage(), containsString("driver log"));
            assertThat(failure.getMessage(), not(containsString("user:private")));
        }
    }

    @Test
    void redactsApiErrorsAndDoesNotRetryForbiddenRequests() {
        wireMock.stubFor(get(urlPathEqualTo(JOB)).willReturn(okJson("""
            {"Code":"Forbidden.RAM","Message":"Denied via https://user:private@example.com","RequestId":"req-2"}
            """).withStatus(403)));
        var failure = assertThrows(IllegalStateException.class, () -> waitTask().build().run(runContextFactory.of(Map.of())));

        assertThat(failure.getMessage(), containsString("Forbidden.RAM"));
        assertThat(failure.getMessage(), containsString("RAM permission"));
        assertThat(failure.getMessage(), containsString("Denied via"));
        assertThat(failure.getMessage(), not(containsString("user:private")));
        assertThat(failure.getCause().getMessage(), containsString("Denied via"));
        assertThat(failure.getCause().getMessage(), not(containsString("user:private")));
        wireMock.verify(1, getRequestedFor(urlPathEqualTo(JOB)));
    }

    @Test
    void rejectsInvalidInputsBeforeContactingEmr() {
        var context = runContextFactory.of(Map.of());
        assertThrows(IllegalArgumentException.class, () -> submit().sql(ofValue("SELECT 1"))
            .entryPoint(ofValue("oss://jobs/app.sql")).build().run(context));
        assertThrows(IllegalArgumentException.class, () -> submit().codeType(ofValue(CodeType.JAR))
            .entryPoint(ofValue("oss://jobs/app.jar")).build().run(context));
        assertThrows(IllegalArgumentException.class, () -> submit().codeType(ofValue(CodeType.PYTHON))
            .entryPoint(ofValue("file:///app.py")).build().run(context));
        assertThrows(IllegalArgumentException.class, () -> submit().sql(ofValue("SELECT 1"))
            .executionTimeout(ofValue(Duration.ofMillis(999))).build().run(context));
        assertThrows(IllegalArgumentException.class, () -> waitTask().pollInterval(ofValue(Duration.ZERO)).build().run(context));
        assertThrows(IllegalArgumentException.class, () -> waitTask().endpointOverride(ofValue("ftp://example.com")).build().run(context));
        var error = assertThrows(IllegalArgumentException.class, () ->
            waitTask().endpointOverride(ofValue("https://user:password@example.com")).build().run(context));
        assertThat(error.getMessage(), not(containsString("password")));
        assertThat(wireMock.getAllServeEvents(), hasSize(0));
    }

    @Test
    void killDuringSubmissionCancelsTheReturnedJobEvenForAsyncSubmit() {
        assertSubmitCancelled(RequestMethod.POST, false);
        wireMock.verify(0, getRequestedFor(urlPathEqualTo(JOB)));
    }

    @Test
    void killWhilePollingCancelsTheSubmittedJobOnce() {
        assertSubmitCancelled(RequestMethod.GET, true);
    }

    private void assertSubmitCancelled(RequestMethod killOn, boolean wait) {
        wireMock.stubFor(post(urlPathEqualTo(JOBS)).willReturn(okJson(ACCEPTED)));
        wireMock.stubFor(get(urlPathEqualTo(JOB)).willReturn(okJson(job("Running"))));
        wireMock.stubFor(delete(urlPathEqualTo(JOB)).willReturn(okJson(ACCEPTED)));
        var task = submit().sql(ofValue("SELECT 1")).waitForCompletion(ofValue(wait)).build();
        // WireMock calls the listener before sending the response, including the first job ID.
        wireMock.addMockServiceRequestListener((request, response) -> {
            if (killOn.equals(request.getMethod())) {
                task.kill();
                task.kill();
            }
        });

        assertThrows(InterruptedException.class, () -> task.run(runContextFactory.of(Map.of())));
        assertCancelledOnce();
    }

    @Test
    void killingAWaitLeavesTheExistingJobRunningByDefault() {
        wireMock.stubFor(get(urlPathEqualTo(JOB)).willReturn(okJson(job("Running"))));
        var task = waitTask().build();
        wireMock.addMockServiceRequestListener((request, response) -> {
            if (RequestMethod.GET.equals(request.getMethod())) {
                task.kill();
            }
        });

        assertThrows(InterruptedException.class, () -> task.run(runContextFactory.of(Map.of())));
        wireMock.verify(1, getRequestedFor(urlPathEqualTo(JOB)));
        wireMock.verify(0, deleteRequestedFor(urlPathEqualTo(JOB)));
    }

    @Test
    void killingAnOptedInWaitRequestsCancellation() {
        wireMock.stubFor(get(urlPathEqualTo(JOB)).willReturn(okJson(job("Running"))));
        wireMock.stubFor(delete(urlPathEqualTo(JOB)).willReturn(okJson(ACCEPTED)));
        var task = waitTask().cancelOnKill(ofValue(true)).build();
        wireMock.addMockServiceRequestListener((request, response) -> {
            if (RequestMethod.GET.equals(request.getMethod())) task.kill();
        });

        assertThrows(InterruptedException.class, () -> task.run(runContextFactory.of(Map.of())));
        assertCancelledOnce();
    }

    private void assertCancelledOnce() {
        // WireMock invokes request listeners before recording the asynchronous DELETE in its journal.
        var cancellation = deleteRequestedFor(urlPathEqualTo(JOB));
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> wireMock.verify(1, cancellation));
        wireMock.verify(1, cancellation.withQueryParam("regionId", equalTo("cn-hangzhou")));
    }

    @Test
    void killReturnsBeforeADelayedCancellationResponse() throws Exception {
        wireMock.stubFor(get(urlPathEqualTo(JOB)).willReturn(okJson(job("Running"))));
        wireMock.stubFor(delete(urlPathEqualTo(JOB)).willReturn(okJson(ACCEPTED)));
        var task = waitTask().cancelOnKill(ofValue(true)).build();
        var received = new CompletableFuture<Void>();
        var respond = new CompletableFuture<Void>();
        wireMock.addMockServiceRequestListener((request, response) -> {
            if (RequestMethod.GET.equals(request.getMethod())) task.kill();
            if (RequestMethod.DELETE.equals(request.getMethod())) {
                received.complete(null);
                respond.orTimeout(5, TimeUnit.SECONDS).join();
            }
        });

        try {
            assertThrows(InterruptedException.class, () -> task.run(runContextFactory.of(Map.of())));
            received.get(5, TimeUnit.SECONDS);
            task.kill();
            assertThat(respond.isDone(), is(false));
        } finally {
            respond.complete(null);
        }
        assertCancelledOnce();
    }

    @Test
    void workerShutdownDoesNotCancelSubmittedJob() {
        wireMock.stubFor(post(urlPathEqualTo(JOBS)).willReturn(okJson(ACCEPTED)));
        var task = submit().sql(ofValue("SELECT 1")).build();
        wireMock.addMockServiceRequestListener((request, response) -> task.stop());

        assertThrows(InterruptedException.class, () -> task.run(runContextFactory.of(Map.of())));
        wireMock.verify(0, deleteRequestedFor(urlPathEqualTo(JOB)));
    }

    private SubmitJobRun.SubmitJobRunBuilder<?, ?> submit() {
        return connected(SubmitJobRun.builder(), SubmitJobRun.class)
            .workspaceId(ofValue("w-demo")).resourceQueueId(ofValue("batch"))
            .name(ofValue("kestra-test")).pollInterval(ofValue(Duration.ofSeconds(1)));
    }

    private WaitForJobRun.WaitForJobRunBuilder<?, ?> waitTask() {
        return connected(WaitForJobRun.builder(), WaitForJobRun.class)
            .workspaceId(ofValue("w-demo")).jobRunId(ofValue("jr-1")).pollInterval(ofValue(Duration.ofSeconds(1)));
    }

    private <B extends AbstractConnection.AbstractConnectionBuilder<?, ?>> B connected(B builder, Class<?> type) {
        builder.id("test-" + UUID.randomUUID()).type(type.getName()).accessKeyId(ofValue("test-id")).accessKeySecret(ofValue("test-secret"))
            .region(ofValue("cn-hangzhou")).endpointOverride(ofValue("http://127.0.0.1:" + wireMock.port()));
        return builder;
    }

    private static String job(String state) {
        return """
            {"jobRun":{"jobRunId":"jr-1","state":"%s","workspaceId":"w-demo"}}
            """.formatted(state);
    }
}
