package io.kestra.plugin.alibaba.emr;

import java.net.URI;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicBoolean;

import com.aliyun.emr_serverless_spark20230808.Client;
import com.aliyun.emr_serverless_spark20230808.models.CancelJobRunRequest;
import com.aliyun.emr_serverless_spark20230808.models.GetJobRunRequest;
import com.aliyun.tea.TeaException;
import com.aliyun.teaopenapi.models.Config;
import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.plugin.alibaba.AlibabaProxy;
import org.slf4j.Logger;

/** One SDK connection per task attempt. Only cancellation can race with the main thread. */
final class SparkApi {
    private final Client client;
    private final String workspace;
    private final String region;
    private final String endpoint;
    private final Logger log;
    private final ProxyConfiguration proxy;
    private final AtomicBoolean cancelSent = new AtomicBoolean();
    private volatile String id;
    private String startRequestId;
    private SubmissionPlan plan;
    private boolean linksLogged;

    SparkApi(Config config, String workspace, Logger log, ProxyConfiguration proxy) throws Exception {
        this.client = new Client(config);
        this.region = config.getRegionId();
        this.endpoint = config.getEndpoint();
        this.workspace = workspace;
        this.log = log;
        this.proxy = proxy;
    }

    Client client() { return client; }
    String region() { return region; }
    String workspace() { return workspace; }

    void attach(String jobId) { this.id = jobId; }

    JobResult submit(SubmissionPlan resolved, boolean dryRun) throws InterruptedException {
        plan = resolved;
        if (!dryRun) {
            var body = call("StartJobRun", () -> client.startJobRun(workspace, resolved.request()).getBody());
            if (body == null || body.getJobRunId() == null || body.getJobRunId().isBlank()) {
                throw new IllegalStateException("StartJobRun returned no jobRunId");
            }
            if (!body.getJobRunId().matches("jr-[a-zA-Z0-9_-]+")) throw new IllegalStateException("Invalid EMR job ID");
            id = body.getJobRunId();
            startRequestId = body.getRequestId();
            log.info("Spark job submitted. jobRunId={}", id);
            logLinks();
        }
        var request = resolved.request();
        return new JobResult(region, workspace, id, request.getName(), dryRun ? "Preview" : "Submitted",
            request.getCodeType(), request.getResourceQueueId(), request.getReleaseVersion(),
            request.getDisplayReleaseVersion(), request.getFusion(), plan.template().bizId(), plan.template().name(),
            plan.resources(), startRequestId, null, console("overview"), console("exploration/driver/stdout"),
            console("exploration/executor/list"), null, null, null, null, null, null, null);
    }

    private void logLinks() {
        if (linksLogged || console("overview") == null) return;
        linksLogged = true;
        // These console routes require a browser login. Never log a signed Spark URL.
        log.info("Spark job and UI: {}", console("overview"));
        log.info("Driver logs: {}", console("exploration/driver/stdout"));
        log.info("Executor logs: {}", console("exploration/executor/list"));
    }

    private String console(String page) {
        if (id == null || !(endpoint.equals("emr-serverless-spark." + region + ".aliyuncs.com")
            || endpoint.equals("emr-serverless-spark-vpc." + region + ".aliyuncs.com"))) return null;
        return "https://emr-next.console.aliyun.com/spark/#/region/" + region +
            "/workspace/" + workspace + "/jobRuns/" + id + "/" + page;
    }

    static String link(String raw, boolean includeSignedUrls) {
        if (raw == null || raw.isBlank()) return null;
        try {
            URI u = URI.create(raw);
            if (u.getHost() == null || u.getRawUserInfo() != null) return null;
            if ("oss".equals(u.getScheme()) && u.getRawQuery() == null) return raw;
            if (!includeSignedUrls) return null;
            if ("https".equalsIgnoreCase(u.getScheme())) return raw;
            if ("http".equalsIgnoreCase(u.getScheme()) && u.getPort() == -1 &&
                (u.getHost().endsWith(".aliyun.com") || u.getHost().endsWith(".aliyuncs.com"))) {
                // Some gateways return HTTP even for signed URLs. Preserve the signed path and query.
                return "https" + raw.substring(4);
            }
        } catch (IllegalArgumentException ignored) {
            // A malformed link must not turn a completed Spark job into a failed task.
        }
        return null;
    }

    record LinkOptions(boolean webUI, boolean signedLogUrls) {
        static final LinkOptions NONE = new LinkOptions(false, false);
    }

    JobResult describe(LinkOptions links) throws InterruptedException {
        var body = call("GetJobRun", () -> client.getJobRun(workspace, id,
            new GetJobRunRequest().setRegionId(region)).getBody());
        var job = body == null ? null : body.getJobRun();
        if (job == null || job.getState() == null || !id.equals(job.getJobRunId())
            || (job.getWorkspaceId() != null && !workspace.equals(job.getWorkspaceId()))) {
            throw new IllegalStateException("Invalid GetJobRun result for " + id);
        }
        logLinks();
        var logs = job.getLog();
        return new JobResult(region, workspace, id, job.getName(), job.getState(), job.getCodeType(),
            job.getResourceQueueId(), job.getReleaseVersion(), job.getDisplayReleaseVersion(), job.getFusion(),
            plan == null ? null : plan.template().bizId(), plan == null ? null : plan.template().name(),
            plan == null ? null : plan.resources(), startRequestId == null ? body.getRequestId() : startRequestId,
            links.webUI() ? link(job.getWebUI(), true) : null, console("overview"), console("exploration/driver/stdout"),
            console("exploration/executor/list"),
            logs == null ? null : link(logs.getDriverStdOut(), links.signedLogUrls()),
            logs == null ? null : link(logs.getDriverStdError(), links.signedLogUrls()),
            logs == null ? null : link(logs.getDriverSyslog(), links.signedLogUrls()),
            logs == null ? null : link(logs.getDriverStartup(), links.signedLogUrls()),
            job.getSubmitTime(), job.getEndTime(),
            job.getStateChangeReason() == null ? null : job.getStateChangeReason().getCode());
    }

    String requestCancel() throws InterruptedException {
        var response = call("CancelJobRun", () -> client.cancelJobRun(workspace, id,
            new CancelJobRunRequest().setRegionId(region)));
        if (response.getBody() == null || !id.equals(response.getBody().getJobRunId())) {
            throw new IllegalStateException("Unexpected CancelJobRun response. Check jobRunId=" + id);
        }
        log.info("Requested cancellation of {}", id);
        return response.getBody().getRequestId();
    }

    void cancel() {
        if (id == null || !cancelSent.compareAndSet(false, true)) return;
        // A slow gateway must never block Kestra's kill thread.
        Thread.startVirtualThread(() -> {
            try {
                requestCancel();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.warn("Cancellation interrupted. Check jobRunId={}", id);
            } catch (RuntimeException e) {
                log.warn("Cancellation not confirmed. Check jobRunId={}", id);
            }
        });
    }

    static final class ApiFailure extends IllegalStateException {
        private final String code;
        ApiFailure(String message, String code) {
            super(message);
            this.code = code;
        }

        boolean missingFile() {
            return code != null && (code.startsWith("ResourceNotFound.FileName") || "LogNotFound".equals(code));
        }
    }

    // Do not forward raw API exceptions, which can include headers or user data.
    <T> T call(String operation, Callable<T> request) throws InterruptedException {
        try {
            var result = request.call();
            if (result == null) throw new ApiFailure("Empty response from EMR " + operation + ". Check the endpoint.", null);
            return result;
        } catch (InterruptedException | TemplateResolver.SelectionException | ApiFailure e) {
            throw e;
        } catch (Exception e) {
            if (AlibabaProxy.isTeaAuthFailure(proxy, e)) {
                throw new ApiFailure(AlibabaProxy.AUTH_FAILURE_HINT, null);
            }
            String detail = "";
            String code = null;
            String hint = "Check the region, workspace and service endpoint.";
            if (e instanceof TeaException tea) {
                code = tea.getCode();
                var status = tea.getStatusCode();
                var requestId = tea.getData() == null ? null : tea.getData().get("RequestId");
                detail = " (HTTP " + status + ", code=" + code + ", requestId=" + requestId + ")";
                if (status != null) {
                    hint = switch (status) {
                        case 401, 403 -> "Check credentials and the RAM permission for " + operation + ".";
                        case 404 -> "Check the resource ID and region.";
                        case 429 -> "Reduce concurrency or configure a Kestra retry with backoff.";
                        default -> status >= 500 ? "Check the job state before retrying." : "Check the request parameters.";
                    };
                }
            }
            throw new ApiFailure("EMR " + operation + " failed" + detail + ". " + hint
                + (id == null ? "" : " jobRunId=" + id), code);
        }
    }
}
