package io.kestra.plugin.alibaba.emr;

import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTaskException;
import io.kestra.core.models.tasks.common.FetchType;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.serializers.FileSerde;
import io.kestra.core.serializers.JacksonMapper;
import io.kestra.core.utils.IdUtils;
import io.kestra.plugin.alibaba.AbstractConnection;
import jakarta.inject.Inject;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.delete;
import static com.github.tomakehurst.wiremock.client.WireMock.deleteRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.getRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.okJson;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static com.github.tomakehurst.wiremock.stubbing.Scenario.STARTED;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
class EmrTest {
    private static final String WORKSPACE = "/api/v1/workspaces/w-demo";
    private static final String JOBS = WORKSPACE + "/jobRuns";
    private static final String JOB = JOBS + "/jr-1";
    private static final String EXECUTORS = JOB + "/executors";
    private static final String UI = "https://spark.example.com/history/app?token=temporary";
    private static final String LOG = "https://spark.example.com/logs/app?token=mock-log";
    private static WireMockServer wireMock;

    @Inject
    private RunContextFactory runContextFactory;

    @BeforeAll
    static void startServer() {
        wireMock = new WireMockServer(WireMockConfiguration.options().dynamicPort());
        wireMock.start();
    }

    @AfterAll
    static void stopServer() {
        wireMock.stop();
    }

    @BeforeEach
    void reset() {
        wireMock.resetAll();
    }

    @Test
    void previewsTemplateAndQueueWithoutSubmitting() throws Exception {
        wireMock.stubFor(get(urlPathEqualTo("/api/interactive/v1/workspace/w-demo/template")).willReturn(okJson("""
            {"success":true,"data":{"bizId":"tpl-1","name":"default","sparkDriverCores":2,"sparkExecutorMemory":8589934592}}
            """)));
        wireMock.stubFor(get(urlPathEqualTo(WORKSPACE + "/queues")).withQueryParam("environment", equalTo("dev"))
            .willReturn(okJson("""
                {"queues":[{"queueName":"analytics","queueStatus":"RUNNING"}]}
                """)));

        var output = connected(SubmitJobRun.builder(), SubmitJobRun.class)
            .workspaceId(Property.ofValue("w-demo"))
            .sql(Property.ofValue("SELECT 1"))
            .driverCores(Property.ofValue(3))
            .dryRun(Property.ofValue(true))
            .build().run(runContextFactory.of(Map.of("execution", Map.of("id", "execution-1"),
                "taskrun", Map.of("id", "preview-1"))));

        assertThat(output.state(), is("Preview"));
        assertThat(output.jobRunId(), nullValue());
        assertThat(output.templateBizId(), is("tpl-1"));
        assertThat(output.resourceQueueId(), is("analytics"));
        assertThat(output.resources().get("spark.driver.cores"), is("3"));
        assertThat(output.resources().get("spark.executor.memory"), is("8g"));
        wireMock.verify(0, postRequestedFor(urlPathEqualTo(JOBS)));
    }

    @Test
    void taskRetryReusesTheTokenAndDoesNotPollAsyncJobs() throws Exception {
        wireMock.stubFor(post(urlPathEqualTo(JOBS)).inScenario("submit").whenScenarioStateIs(STARTED)
            .willReturn(okJson("""
                {"Code":"ServiceUnavailable","Message":"Retry later"}
                """).withStatus(503))
            .willSetStateTo("retry"));
        wireMock.stubFor(post(urlPathEqualTo(JOBS)).inScenario("submit").whenScenarioStateIs("retry")
            .willReturn(okJson("""
                {"jobRunId":"jr-1","requestId":"req-1"}
                """)));

        var task = connected(SubmitJobRun.builder(), SubmitJobRun.class)
            .workspaceId(Property.ofValue("w-demo"))
            .resourceQueueId(Property.ofValue("batch"))
            .enableTemplate(Property.ofValue(false))
            .sql(Property.ofExpression("SELECT {{ value }}"))
            .waitForCompletion(Property.ofValue(false))
            .build();
        var context = runContextFactory.of(Map.of("value", 1, "execution", Map.of("id", "execution-1"),
            "taskrun", Map.of("id", "task-run-1")));

        assertThrows(IllegalStateException.class, () -> task.run(context));
        wireMock.verify(1, postRequestedFor(urlPathEqualTo(JOBS)));
        var output = task.run(context);
        assertThat(output.state(), is("Submitted"));
        assertThat(output.jobRunId(), is("jr-1"));
        var requests = wireMock.findAll(postRequestedFor(urlPathEqualTo(JOBS)).withQueryParam("regionId", equalTo("cn-hangzhou")));
        assertThat(requests, hasSize(2));
        var body = JacksonMapper.ofJson().readTree(requests.getFirst().getBody());
        assertThat(body, is(JacksonMapper.ofJson().readTree(requests.getLast().getBody())));
        assertThat(body.path("clientToken").asText(), is(JobSpec.token("execution-1", "task-run-1")));
        assertThat(body.path("resourceQueueId").asText(), is("batch"));
        assertThat(body.at("/jobDriver/sparkSubmit/entryPointArguments/1").asText(), is("SELECT 1"));
        wireMock.verify(0, getRequestedFor(urlPathEqualTo(JOB)));
    }

    @Test
    void returnsWebUIByDefaultWithoutLiveDriverLinks() throws Exception {
        wireMock.stubFor(get(urlPathEqualTo(JOB)).willReturn(okJson(jobWithLinks("Running"))));
        var output = getJob().waitForWebUI(Property.ofValue(Duration.ofSeconds(1)))
            .build().run(runContextFactory.of(Map.of()));

        assertThat(output.webUI(), is(UI));
        assertDriverLinks(output, null);
        assertThat(output.toString(), not(containsString("token=")));
        wireMock.verify(1, getRequestedFor(urlPathEqualTo(JOB)));
    }

    @Test
    void controlsSignedLogLinksIndependentlyOfWebUI() throws Exception {
        wireMock.stubFor(get(urlPathEqualTo(JOB)).willReturn(okJson(jobWithLinks("Running"))));
        var context = runContextFactory.of(Map.of("showUI", false, "showLogs", true));
        var logsOnly = getJob().includeWebUI(Property.ofExpression("{{ showUI }}"))
            .includeSignedLogUrls(Property.ofExpression("{{ showLogs }}"))
            .build().run(context);
        assertThat(logsOnly.webUI(), nullValue());
        assertDriverLinks(logsOnly, LOG);
        assertThat(logsOnly.toString(), not(containsString("token=")));

        var both = getJob().includeSignedLogUrls(Property.ofValue(true)).build().run(context);
        assertThat(both.webUI(), is(UI));
        assertDriverLinks(both, LOG);

        var neither = getJob().includeWebUI(Property.ofValue(false)).build().run(context);
        assertThat(neither.webUI(), nullValue());
        assertDriverLinks(neither, null);
    }

    @Test
    void explicitSettingsOverrideTheLegacyFlagPerLinkType() throws Exception {
        wireMock.stubFor(get(urlPathEqualTo(JOB)).willReturn(okJson(jobWithLinks("Running"))));
        var context = runContextFactory.of(Map.of());
        var legacyOff = getJob().includeSignedUrls(Property.ofValue(false)).build().run(context);
        assertThat(legacyOff.webUI(), nullValue());
        assertDriverLinks(legacyOff, null);
        var legacyOn = getJob().includeSignedUrls(Property.ofValue(true)).build().run(context);
        assertThat(legacyOn.webUI(), is(UI));
        assertDriverLinks(legacyOn, LOG);

        var noUI = getJob().includeSignedUrls(Property.ofValue(true)).includeWebUI(Property.ofValue(false))
            .build().run(context);
        assertThat(noUI.webUI(), nullValue());
        assertDriverLinks(noUI, LOG);
        var noLogs = getJob().includeSignedUrls(Property.ofValue(true)).includeSignedLogUrls(Property.ofValue(false))
            .build().run(context);
        assertThat(noLogs.webUI(), is(UI));
        assertDriverLinks(noLogs, null);
    }

    @Test
    void rejectsWaitingForADisabledWebUIBeforePolling() {
        var context = runContextFactory.of(Map.of());
        var disabled = getJob().waitForWebUI(Property.ofValue(Duration.ofSeconds(1)))
            .includeWebUI(Property.ofValue(false)).includeSignedLogUrls(Property.ofValue(true)).build();
        var failure = assertThrows(IllegalArgumentException.class, () -> disabled.run(context));
        assertThat(failure.getMessage(), containsString("includeWebUI"));
        var negative = getJob().waitForWebUI(Property.ofValue(Duration.ofSeconds(-1))).build();
        assertThrows(IllegalArgumentException.class, () -> negative.run(context));
        wireMock.verify(0, getRequestedFor(urlPathEqualTo(JOB)));
    }

    @Test
    void synchronousSubmissionIncludesHistoryLinkWithoutSignedLogUrls() throws Exception {
        wireMock.stubFor(post(urlPathEqualTo(JOBS)).willReturn(okJson("{\"jobRunId\":\"jr-1\"}")));
        wireMock.stubFor(get(urlPathEqualTo(JOB)).willReturn(okJson(jobWithLinks("Success"))));
        var result = connected(SubmitJobRun.builder(), SubmitJobRun.class)
            .workspaceId(Property.ofValue("w-demo"))
            .resourceQueueId(Property.ofValue("batch"))
            .enableTemplate(Property.ofValue(false))
            .sql(Property.ofValue("SELECT 1"))
            .build().run(runContextFactory.of(Map.of()));
        assertThat(result.webUI(), is(UI));
        assertDriverLinks(result, null);
    }

    @Test
    void waitsForSuccessWithoutResubmission() throws Exception {
        wireMock.stubFor(get(urlPathEqualTo(JOB)).inScenario("wait").whenScenarioStateIs(STARTED)
            .willReturn(okJson(job("Running"))).willSetStateTo("finished"));
        wireMock.stubFor(get(urlPathEqualTo(JOB)).inScenario("wait").whenScenarioStateIs("finished")
            .willReturn(okJson(jobWithLinks("Success"))));

        var output = connected(WaitForJobRun.builder(), WaitForJobRun.class)
            .workspaceId(Property.ofValue("w-demo"))
            .jobRunId(Property.ofValue("jr-1"))
            .pollInterval(Property.ofValue(Duration.ofSeconds(1)))
            .build().run(runContextFactory.of(Map.of()));

        assertThat(output.state(), is("Success"));
        assertThat(output.webUI(), is(UI));
        assertDriverLinks(output, null);
        wireMock.verify(2, getRequestedFor(urlPathEqualTo(JOB)));
        wireMock.verify(0, postRequestedFor(urlPathEqualTo(JOBS)));
    }

    @Test
    void killingTheSubmitterCancelsTheRemoteJobOnce() throws Exception {
        wireMock.stubFor(post(urlPathEqualTo(JOBS)).willReturn(okJson("{\"jobRunId\":\"jr-1\"}")));
        wireMock.stubFor(get(urlPathEqualTo(JOB)).willReturn(okJson(job("Running"))));
        wireMock.stubFor(delete(urlPathEqualTo(JOB)).willReturn(okJson("{\"jobRunId\":\"jr-1\"}")));
        var task = connected(SubmitJobRun.builder(), SubmitJobRun.class)
            .workspaceId(Property.ofValue("w-demo"))
            .resourceQueueId(Property.ofValue("batch"))
            .enableTemplate(Property.ofValue(false))
            .sql(Property.ofValue("SELECT 1"))
            .pollInterval(Property.ofValue(Duration.ofSeconds(1)))
            .build();
        var context = runContextFactory.of(Map.of());
        try (var worker = Executors.newVirtualThreadPerTaskExecutor()) {
            var run = worker.submit(() -> task.run(context));
            try {
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (!run.isDone() && wireMock.findAll(getRequestedFor(urlPathEqualTo(JOB))).isEmpty()
                    && System.nanoTime() < deadline) {
                    Thread.sleep(25);
                }
                wireMock.verify(getRequestedFor(urlPathEqualTo(JOB)));
                task.kill();
                task.kill();
                var failure = assertThrows(ExecutionException.class, () -> run.get(5, TimeUnit.SECONDS));
                assertThat(failure.getCause() instanceof InterruptedException, is(true));
                long cancelledBy = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (wireMock.findAll(deleteRequestedFor(urlPathEqualTo(JOB))).isEmpty()
                    && System.nanoTime() < cancelledBy) {
                    Thread.sleep(25);
                }
                wireMock.verify(1, deleteRequestedFor(urlPathEqualTo(JOB)));
            } finally {
                run.cancel(true);
            }
        }
    }

    @Test
    void preservesFailedJobOutput() {
        wireMock.stubFor(get(urlPathEqualTo(JOB)).willReturn(okJson(jobWithLinks("Failed"))));
        var task = connected(WaitForJobRun.builder(), WaitForJobRun.class)
            .workspaceId(Property.ofValue("w-demo"))
            .jobRunId(Property.ofValue("jr-1"))
            .build();

        var failure = assertThrows(RunnableTaskException.class, () -> task.run(runContextFactory.of(Map.of())));
        var output = (JobResult) failure.getOutput();
        assertThat(output.state(), is("Failed"));
        assertThat(output.webUI(), is(UI));
        assertDriverLinks(output, null);
        assertThat(output.jobRunId(), is("jr-1"));
    }

    @Test
    void redactsApiMessagesAndDoesNotRetryPermissionErrors() {
        wireMock.stubFor(get(urlPathEqualTo(JOB)).willReturn(okJson("""
            {"Code":"Forbidden.RAM","Message":"private user data","RequestId":"req-2"}
            """).withStatus(403)));
        var task = connected(GetJobRun.builder(), GetJobRun.class)
            .workspaceId(Property.ofValue("w-demo"))
            .jobRunId(Property.ofValue("jr-1"))
            .build();

        var failure = assertThrows(IllegalStateException.class, () -> task.run(runContextFactory.of(Map.of())));
        assertThat(failure.getMessage(), containsString("Forbidden.RAM"));
        assertThat(failure.getMessage(), not(containsString("private user data")));
        wireMock.verify(1, getRequestedFor(urlPathEqualTo(JOB)));
    }

    @Test
    void cancelsOnlyOnceAndReadsBackTheState() throws Exception {
        wireMock.stubFor(get(urlPathEqualTo(JOB)).inScenario("cancel").whenScenarioStateIs(STARTED)
            .willReturn(okJson(job("Running"))));
        wireMock.stubFor(delete(urlPathEqualTo(JOB)).inScenario("cancel").whenScenarioStateIs(STARTED)
            .willReturn(okJson("""
                {"jobRunId":"jr-1","requestId":"req-3"}
                """)).willSetStateTo("cancelled"));
        wireMock.stubFor(get(urlPathEqualTo(JOB)).inScenario("cancel").whenScenarioStateIs("cancelled")
            .willReturn(okJson(job("Cancelled"))));
        var task = connected(CancelJobRun.builder(), CancelJobRun.class)
            .workspaceId(Property.ofValue("w-demo"))
            .jobRunId(Property.ofValue("jr-1"))
            .build();

        var output = task.run(runContextFactory.of(Map.of()));
        assertThat(output.requested(), is(true));
        assertThat(output.state(), is("Cancelled"));
        assertThat(task.run(runContextFactory.of(Map.of())).requested(), is(false));
        wireMock.verify(1, deleteRequestedFor(urlPathEqualTo(JOB)));
    }

    @Test
    void listsOnePageOfJobsWithTheRequestedCursor() throws Exception {
        wireMock.stubFor(get(urlPathEqualTo(JOBS)).withQueryParam("nextToken", equalTo("page-2"))
            .withQueryParam("maxResults", equalTo("1")).willReturn(okJson("""
                {"jobRuns":[{"jobRunId":"jr-1","state":"Success"}],"nextToken":"page-3","totalCount":3}
                """)));

        var output = connected(ListJobRuns.builder(), ListJobRuns.class)
            .workspaceId(Property.ofValue("w-demo"))
            .maxResults(Property.ofValue(1))
            .nextToken(Property.ofValue("page-2"))
            .build().run(runContextFactory.of(Map.of()));

        assertThat(output.jobRuns().getFirst().jobRunId(), is("jr-1"));
        assertThat(output.nextToken(), is("page-3"));
        assertThat(output.totalCount(), is(3));
    }

    @Test
    void fetchesOnlyTheFirstJob() throws Exception {
        wireMock.stubFor(get(urlPathEqualTo(JOBS)).willReturn(okJson("""
            {"jobRuns":[{"jobRunId":"jr-1"},{"jobRunId":"jr-2"}],"totalCount":2}
            """)));

        var output = connected(ListJobRuns.builder(), ListJobRuns.class)
            .workspaceId(Property.ofValue("w-demo"))
            .fetchType(Property.ofValue(FetchType.FETCH_ONE))
            .build().run(runContextFactory.of(Map.of()));

        assertThat(JacksonMapper.ofJson().convertValue(output.row(), Map.class).get("jobRunId"), is("jr-1"));
        assertThat(output.uri(), nullValue());
    }

    @Test
    void storesExecutorRowsInInternalStorage() throws Exception {
        stubExecutors();
        var context = runContextFactory.of(Map.of());

        var output = connected(ListJobExecutors.builder(), ListJobExecutors.class)
            .workspaceId(Property.ofValue("w-demo"))
            .jobRunId(Property.ofValue("jr-1"))
            .fetchType(Property.ofValue(FetchType.STORE))
            .build().run(context);

        try (var stream = context.storage().getFile(output.uri())) {
            var rows = new ArrayList<Object>();
            FileSerde.read(stream, rows::add);
            assertThat(rows, hasSize(2));
            assertThat(((Map<?, ?>) rows.getLast()).get("executorId"), is("1"));
        }
    }

    @Test
    void returnsOnlyWorkerIdsForLogCollection() throws Exception {
        stubExecutors();

        var output = connected(ListJobExecutors.builder(), ListJobExecutors.class)
            .workspaceId(Property.ofValue("w-demo"))
            .jobRunId(Property.ofValue("jr-1"))
            .build().run(runContextFactory.of(Map.of()));

        assertThat(output.executors(), hasSize(2));
        assertThat(output.executorIds(), is(List.of("1")));
    }

    @Test
    void storesExecutorSyslogAndTruncatesAtAUtf8Boundary() throws Exception {
        stubLog("1", "log4j");
        var context = runContextFactory.of(Map.of());

        var output = connected(GetJobLogs.builder(), GetJobLogs.class)
            .workspaceId(Property.ofValue("w-demo"))
            .jobRunId(Property.ofValue("jr-1"))
            .executorId(Property.ofValue("1"))
            .logType(Property.ofValue("syslog"))
            .maxBytes(Property.ofValue(3))
            .build().run(context);

        assertThat(output.truncated(), is(true));
        assertThat(output.bytes(), is(2));
        try (var stream = context.storage().getFile(output.uri())) {
            assertThat(new String(stream.readAllBytes(), StandardCharsets.UTF_8), is("ok"));
        }
    }

    @Test
    void collectsDriverAndExecutorStreamsAndReportsMissingFiles() throws Exception {
        stubExecutors();
        stubLog("driver", "stdout");
        wireMock.stubFor(get(urlPathEqualTo(EXECUTORS + "/1/logs")).willReturn(okJson("""
            {"logs":[]}
            """)));
        var context = runContextFactory.of(Map.of());

        var output = connected(CollectJobLogs.builder(), CollectJobLogs.class)
            .workspaceId(Property.ofValue("w-demo"))
            .jobRunId(Property.ofValue("jr-1"))
            .maxExecutors(Property.ofValue(1))
            .logTypes(Property.ofValue(List.of("stdout")))
            .build().run(context);

        assertThat(output.missing(), is(List.of("1-stdout.log")));
        assertThat(output.files().keySet(), is(java.util.Set.of("driver-stdout.log")));
        try (var stream = context.storage().getFile(output.files().get("driver-stdout.log"))) {
            assertThat(new String(stream.readAllBytes(), StandardCharsets.UTF_8), is("ok✓"));
        }
    }

    private static <B extends AbstractConnection.AbstractConnectionBuilder<?, ?>> B connected(B builder, Class<?> type) {
        builder.id(IdUtils.create())
            .type(type.getName())
            .accessKeyId(Property.ofValue("test-id"))
            .accessKeySecret(Property.ofValue("test-secret"))
            .region(Property.ofValue("cn-hangzhou"))
            .endpointOverride(Property.ofValue("http://127.0.0.1:" + wireMock.port()));
        return builder;
    }

    private GetJobRun.GetJobRunBuilder<?, ?> getJob() {
        return connected(GetJobRun.builder(), GetJobRun.class)
            .workspaceId(Property.ofValue("w-demo")).jobRunId(Property.ofValue("jr-1"));
    }

    private static void assertDriverLinks(JobResult result, String expected) {
        assertThat(result.driverStdout(), is(expected));
        assertThat(result.driverStderr(), is(expected));
        assertThat(result.driverSyslog(), is(expected));
        assertThat(result.driverStartup(), is(expected));
    }

    private static String jobWithLinks(String state) {
        return """
            {"jobRun":{"jobRunId":"jr-1","state":"%s","webUI":"%s",
              "log":{"driverStdOut":"%s","driverStdError":"%s","driverSyslog":"%s","driverStartup":"%s"}}}
            """.formatted(state, UI, LOG, LOG, LOG, LOG);
    }

    private static String job(String state) {
        return """
            {"jobRun":{"jobRunId":"jr-1","state":"%s","workspaceId":"w-demo"}}
            """.formatted(state);
    }

    private static void stubExecutors() {
        // The service and its generated SDK use "exexutors" as the response key.
        wireMock.stubFor(get(urlPathEqualTo(EXECUTORS)).willReturn(okJson("""
            {"exexutors":[{"executorId":"driver","executorType":"driver"},{"executorId":"1","executorType":"executor"}]}
            """)));
    }

    private static void stubLog(String executor, String type) {
        wireMock.stubFor(get(urlPathEqualTo(EXECUTORS + "/" + executor + "/logs"))
            .withQueryParam("logType", equalTo(type)).willReturn(okJson("""
                {"logs":[{"fileName":"oss://bucket/file.log","fileSize":5}]}
                """)));
        wireMock.stubFor(get(urlPathEqualTo(WORKSPACE + "/action/listLogContents"))
            .withQueryParam("fileName", equalTo("oss://bucket/file.log"))
            .withQueryParam("offset", equalTo("0"))
            .willReturn(okJson("""
                {"listLogContent":{"totalLength":5,"contents":[{"LineContent":"ok✓"}]}}
                """)));
    }
}
