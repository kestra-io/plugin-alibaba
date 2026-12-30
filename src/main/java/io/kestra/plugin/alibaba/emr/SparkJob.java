package io.kestra.plugin.alibaba.emr;

import com.aliyun.emr_serverless_spark20230808.Client;
import com.aliyun.emr_serverless_spark20230808.models.CancelJobRunRequest;
import com.aliyun.emr_serverless_spark20230808.models.GetJobRunRequest;
import com.aliyun.emr_serverless_spark20230808.models.StartJobRunRequest;
import com.aliyun.tea.TeaException;
import io.kestra.core.models.tasks.RunnableTaskException;
import io.kestra.plugin.alibaba.AlibabaProxy;
import io.kestra.plugin.alibaba.emr.AbstractEmr.Output;
import org.slf4j.Logger;

import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/** Holds one task attempt's client and the job ID shared with the Kestra kill callback. */
final class SparkJob {
    private static final int MAX_POLL_RETRIES = 3;
    private final Client client;
    private final String region;
    private final String workspace;
    private final Duration interval;
    private final boolean cancelOnKill;
    private final Logger log;
    private final CountDownLatch stopped;
    private final AtomicBoolean cancellationSent = new AtomicBoolean();
    private volatile String id;

    SparkJob(Client client, String region, String workspace, Duration interval, boolean cancelOnKill, Logger log, CountDownLatch stopped) {
        this.client = client;
        this.region = region;
        this.workspace = workspace;
        this.interval = interval;
        this.cancelOnKill = cancelOnKill;
        this.log = log;
        this.stopped = stopped;
    }

    void attach(String jobRunId) {
        if (jobRunId == null || jobRunId.isBlank()) {
            throw new IllegalStateException("EMR returned an empty job run ID");
        }
        id = jobRunId;
    }

    Output submit(StartJobRunRequest request) throws InterruptedException {
        var response = call("StartJobRun", 0, () -> client.startJobRun(workspace, request.setRegionId(region)).getBody());
        attach(response.getJobRunId());
        checkStopped();
        log.info("Submitted Spark job {}", id);
        return Output.builder().jobRunId(id).state("Submitted").build();
    }

    Output awaitCompletion() throws Exception {
        var request = new GetJobRunRequest().setRegionId(region);
        String previous = null;
        while (true) {
            var response = call("GetJobRun", MAX_POLL_RETRIES, () -> client.getJobRun(workspace, id, request).getBody());
            checkStopped();
            var job = response.getJobRun();
            if (job == null || job.getState() == null || !id.equals(job.getJobRunId())
                || (job.getWorkspaceId() != null && !workspace.equals(job.getWorkspaceId()))) {
                throw new IllegalStateException("Invalid GetJobRun response for " + id);
            }
            var state = job.getState();
            if (!state.equals(previous)) {
                log.info("Spark job {} changed state to {}", id, state);
                previous = state;
            }
            var reason = job.getStateChangeReason();
            var result = Output.builder().jobRunId(id).state(state)
                .errorCode(reason == null ? null : safeCode(reason.getCode())).build();
            switch (state) {
                case "Success" -> { return result; }
                case "Pending", "Submitted", "Running", "Cancelling" -> stopped.await(interval.toMillis(), TimeUnit.MILLISECONDS);
                case "Failed", "Cancelled", "CancelFailed" -> {
                    var detail = reason == null ? null : AlibabaProxy.redact(reason.getMessage());
                    var hint = state.equals("CancelFailed") ? " Check whether the job is still running." : "";
                    throw new RunnableTaskException("Spark job " + id + " " + state
                        + (detail == null || detail.isBlank() ? "" : ": " + detail)
                        + "." + hint + " Check the Spark driver log in EMR.", result);
                }
                default -> throw new RunnableTaskException("Unknown state " + state + " for Spark job " + id, result);
            }
        }
    }

    private void checkStopped() throws InterruptedException {
        if (stopped.getCount() == 0 || Thread.currentThread().isInterrupted()) {
            throw new InterruptedException("Kestra stopped the Spark task");
        }
    }

    void cancel() {
        if (!cancelOnKill || id == null || !cancellationSent.compareAndSet(false, true)) return;
        // Keep the worker's kill callback independent of the remote request timeout.
        Thread.startVirtualThread(() -> {
            try {
                var response = client.cancelJobRun(workspace, id, new CancelJobRunRequest().setRegionId(region));
                if (response.getBody() != null && id.equals(response.getBody().getJobRunId())) {
                    log.info("Requested cancellation of Spark job {}", id);
                    return;
                }
            } catch (Exception ignored) {
                // Raw SDK exceptions may include credentials or request data.
            }
            log.warn("Cancellation not confirmed. Check Spark job {}", id);
        });
    }

    private static String safeCode(String code) {
        return code != null && code.matches("[a-zA-Z0-9._-]{1,128}") ? code : null;
    }

    private <T> T call(String operation, int maxRetries, Callable<T> request) throws InterruptedException {
        for (int retry = 0; ; retry++) {
            checkStopped();
            T body;
            try {
                body = request.call();
            } catch (InterruptedException e) {
                throw e;
            } catch (Exception e) {
                checkStopped();
                if (retry >= maxRetries || !retryable(e)) {
                    throw failure(operation, e);
                }
                log.warn("EMR {} for {} failed temporarily. Retrying in {} ({}/{}).",
                    operation, id, interval, retry + 1, maxRetries);
                stopped.await(interval.toMillis(), TimeUnit.MILLISECONDS);
                continue;
            }
            if (body == null) throw new IllegalStateException("Empty response from EMR " + operation);
            return body;
        }
    }

    private static boolean retryable(Throwable error) {
        for (var cause = error; cause != null; cause = cause.getCause()) {
            if (cause instanceof TeaException tea && tea.getStatusCode() != null) {
                return tea.getStatusCode() >= 500 && tea.getStatusCode() < 600;
            }
            if (cause instanceof IOException) return true;
        }
        return false;
    }

    private static IllegalStateException failure(String operation, Exception e) {
        var status = e instanceof TeaException tea ? tea.getStatusCode() : null;
        var code = e instanceof TeaException tea ? safeCode(tea.getCode()) : null;
        var message = e.getMessage() == null ? e.getClass().getSimpleName() : AlibabaProxy.redact(e.getMessage());
        var hint = status != null && status == 403
            ? "Check the credentials and RAM permission for " + operation + "."
            : "Check the endpoint, region and job state before retrying.";
        return new IllegalStateException("EMR " + operation + " failed"
            + (status == null ? "" : " (HTTP " + status + ")")
            + (code == null ? "" : " " + code)
            + ": " + message + ". " + hint, AlibabaProxy.redacted(e));
    }
}
