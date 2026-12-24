package io.kestra.plugin.alibaba.emr;

import com.aliyun.emr_serverless_spark20230808.Client;
import com.aliyun.emr_serverless_spark20230808.models.CancelJobRunRequest;
import com.aliyun.emr_serverless_spark20230808.models.GetJobRunRequest;
import com.aliyun.emr_serverless_spark20230808.models.StartJobRunRequest;
import com.aliyun.tea.TeaException;
import io.kestra.core.models.tasks.RunnableTaskException;
import org.slf4j.Logger;

import java.time.Duration;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/** Holds one task attempt's client and the job ID shared with the Kestra kill callback. */
final class SparkJob {
    private final Client client;
    private final String region;
    private final String workspace;
    private final Duration interval;
    private final boolean cancelOnKill;
    private final Logger log;
    private final CountDownLatch stopped = new CountDownLatch(1);
    private final AtomicBoolean cancellationSent = new AtomicBoolean();
    private volatile String id;

    SparkJob(Client client, String region, String workspace, Duration interval, boolean cancelOnKill, Logger log) {
        this.client = client;
        this.region = region;
        this.workspace = workspace;
        this.interval = interval;
        this.cancelOnKill = cancelOnKill;
        this.log = log;
    }

    void attach(String jobRunId) {
        if (jobRunId == null || !jobRunId.matches("jr-[a-zA-Z0-9_-]+")) {
            throw new IllegalArgumentException("Expected a jobRunId starting with jr-");
        }
        id = jobRunId;
    }

    JobResult submit(StartJobRunRequest request) throws InterruptedException {
        checkStopped();
        var response = call("StartJobRun", () -> client.startJobRun(workspace, request.setRegionId(region)).getBody());
        attach(response.getJobRunId());
        checkStopped();
        log.info("Submitted Spark job {}", id);
        return new JobResult(region, workspace, id, "Submitted", null);
    }

    JobResult awaitCompletion() throws Exception {
        var request = new GetJobRunRequest().setRegionId(region);
        String previous = null;
        while (true) {
            checkStopped();
            var response = call("GetJobRun", () -> client.getJobRun(workspace, id, request).getBody());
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
            var result = new JobResult(region, workspace, id, state, reason == null ? null : safeCode(reason.getCode()));
            switch (state) {
                case "Success" -> { return result; }
                case "Pending", "Submitted", "Running", "Cancelling" -> stopped.await(interval.toMillis(), TimeUnit.MILLISECONDS);
                case "Failed", "Cancelled" -> throw new RunnableTaskException("Spark job " + id + " " + state, result);
                case "CancelFailed" -> throw new RunnableTaskException("Cancellation failed. Check whether Spark job " + id + " is still running.", result);
                default -> throw new RunnableTaskException("Unknown state for Spark job " + id, result);
            }
        }
    }

    void stopWaiting() {
        stopped.countDown();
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

    private <T> T call(String operation, Callable<T> request) throws InterruptedException {
        T body;
        try {
            body = request.call();
        } catch (InterruptedException e) {
            throw e;
        } catch (TeaException e) {
            var code = safeCode(e.getCode());
            throw new IllegalStateException("EMR " + operation + " failed (HTTP " + e.getStatusCode()
                + (code == null ? "" : ", code=" + code) + ")");
        } catch (Exception e) {
            throw new IllegalStateException("No response from EMR " + operation + ". Check the endpoint and job state before retrying.");
        }
        if (body == null) throw new IllegalStateException("Empty response from EMR " + operation);
        return body;
    }
}
