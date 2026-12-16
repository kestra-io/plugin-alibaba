# How to use the Alibaba Cloud plugin

This plugin integrates Kestra flows with Alibaba Cloud. It covers OSS file transfers, MaxCompute SQL, Simple Log Service (SLS) log ingestion, queries, and polling triggers, Function Compute (FC) invocations, Elastic Compute Service (ECS) instances, Message Service (MNS) queues, and EMR Serverless Spark jobs. See the [OSS Java SDK reference](https://www.alibabacloud.com/help/en/oss/developer-reference/oss-java-sdk/) for the underlying API.

## Authentication

Every task needs an AccessKey pair, and a Security Token Service (STS) token when you use temporary credentials.

- `accessKeyId`: the AccessKey ID.
- `accessKeySecret`: the AccessKey secret.
- `securityToken`: optional STS token.
- `region`: the region ID, for example `cn-hangzhou`. Default endpoints are `https://oss-<region>.aliyuncs.com`, `https://service.<region>.maxcompute.aliyun.com/api`, `https://<region>.log.aliyuncs.com`, `https://<accountId>.<region>.fc.aliyuncs.com`, `https://ecs.<region>.aliyuncs.com`, and `https://<accountId>.mns.<region>.aliyuncs.com`. ECS, EMR and MNS tasks always require `region`.
- `accountId`: your Alibaba Cloud account ID, required by Function Compute and MNS unless `endpointOverride` is set.
- `endpointOverride`: optional URL that replaces the region-derived endpoint. OSS requires https unless `pathStyleAccess` is true. MaxCompute and SLS also accept explicit http URLs for local endpoints. For SLS, specify the full service endpoint, including the project hostname for private endpoints; an explicit port is preserved. Treat it as trusted input, because signed requests and the STS token are sent to it.
- `proxy`: optional proxy (`type: HTTP`, `address`, `port`, and optionally `username` and `password`) used by every task and trigger. OSS, MNS and SLS only support HTTP proxies. Function Compute, ECS and EMR reject a username or password containing `:@/?#%`. MaxCompute supports a proxy without authentication only and fails when `username` or `password` is set. `type` defaults to `DIRECT`, which is rejected when an `address` is set. With wrong proxy credentials, the Function Compute, ECS and EMR SDK retries the same credentials about 20 times in one run (task retries multiply that), which can lock the proxy account.

Role-based credentials (ECS instance roles and RAM roles) are not supported.

Store the credentials as [secrets](https://kestra.io/docs/concepts/secret) and set them once for all tasks with [plugin defaults](https://kestra.io/docs/workflow-components/plugin-defaults):

```yaml
pluginDefaults:
  - type: io.kestra.plugin.alibaba.oss
    values:
      accessKeyId: "{{ secret('ALIBABA_ACCESS_KEY_ID') }}"
      accessKeySecret: "{{ secret('ALIBABA_ACCESS_KEY_SECRET') }}"
      region: cn-hangzhou
```

## Tasks

### `io.kestra.plugin.alibaba.oss.Upload`

Uploads a file from Kestra internal storage to a bucket. The file is sent in a single request, so it is limited to 5 GB.

- Required: `bucket`, `key`, `from`.
- Optional: `pathStyleAccess` (address buckets as `<endpoint>/<bucket>`, useful with emulators).
- Outputs: `etag`, `key`.

### `io.kestra.plugin.alibaba.oss.Download`

Downloads an object into Kestra internal storage.

- Required: `bucket`, `key`.
- Optional: `pathStyleAccess`.
- Outputs: `uri`, `size`.

### `io.kestra.plugin.alibaba.oss.List`

Lists the objects of a bucket. Folder placeholder keys (ending with `/`) are skipped.

- Required: `bucket`.
- Optional: `prefix`, `delimiter`, `regexp` (the whole key must match, at most 256 characters, evaluation is time-boxed), `maxFiles` (1 to 1000, default 25, a warning is logged when more objects match), `pathStyleAccess`.
- Outputs: `objects` with `key`, `size`, `etag`, `lastModified`, `storageClass`.

### `io.kestra.plugin.alibaba.oss.Delete`

Deletes an object. OSS reports success for a missing key.

- Required: `bucket`, `key`.
- Optional: `pathStyleAccess`.
- Outputs: `key`.

### `io.kestra.plugin.alibaba.oss.Copy`

Copies an object in a single request, so it is limited to objects of at most 1 GB, which is checked before copying. If the source cannot be deleted after a successful copy, the task fails and says the copy exists.

- Required: `bucket`, `key`, `destinationKey`.
- Optional: `destinationBucket` (defaults to `bucket`), `delete` (delete the source afterwards, which moves the object), `pathStyleAccess`.
- Outputs: `bucket`, `key`, `etag`.

### `io.kestra.plugin.alibaba.oss.Downloads`

Lists the objects of a bucket by `prefix` and `regexp`, downloads up to `maxFiles` of them into Kestra internal storage and then leaves, deletes or moves each one. Objects are downloaded first, so nothing is removed from the bucket before it is in internal storage. An object that cannot be downloaded is skipped and left in place, and the task only fails when none can be downloaded. If the delete or move of an object fails, the task keeps going and sets `actionFailed` on that object.

- Required: `bucket`.
- Optional: `prefix`, `regexp`, `maxFiles` (1 to 1000, default 25), `action` (`NONE` by default, `DELETE` or `MOVE`), `pathStyleAccess`.
- Required for `MOVE`: `moveToPrefix`, prepended to the original key. The task fails when a moved key in the same bucket would still match `prefix` and `regexp`. `moveToBucket` defaults to `bucket`.
- Outputs: `objects` with `key`, `size`, `etag`, `lastModified`, `uri` (the downloaded file in internal storage) and `actionFailed`.

### `io.kestra.plugin.alibaba.oss.CreateBucket`

Creates a bucket in the region of the connection with the default settings (private, Standard storage). Bucket names are unique across Alibaba Cloud, so the task fails when the name is taken.

- Required: `bucket`.
- Outputs: `bucket`.

### `io.kestra.plugin.alibaba.oss.DeleteBucket`

Deletes a bucket. OSS refuses to delete a bucket that still contains objects or incomplete multipart uploads.

- Required: `bucket`.
- Outputs: `bucket`.

### `io.kestra.plugin.alibaba.oss.Trigger`

Polls a bucket every `interval` (default 60 seconds) and starts one execution with the objects it downloaded. It runs `Downloads` on each poll, so it takes the same properties and has the same output, but `action` is required and must be `DELETE` or `MOVE`, otherwise the same objects would start an execution on every poll. The execution starts even if the delete or move of some objects fails, and those objects are reported again by the next poll.

- Required: `bucket`, `action` (`DELETE` or `MOVE`).
- Required for `MOVE`: `moveToPrefix`. `moveToBucket` defaults to `bucket`.
- Optional: `prefix`, `regexp`, `maxFiles`, `interval`, `pathStyleAccess`.
- Outputs: `objects` with `key`, `size`, `etag`, `lastModified`, `uri` and `actionFailed` (true when the delete or move failed and the object is still in the bucket).

### `io.kestra.plugin.alibaba.maxcompute.Query`

Runs SQL and waits for success. Cancellation stops the remote instance, including cancellation during submission.

- Required: `project`, `sql`, credentials, and either `region` or `endpointOverride`.
- `fetchType`: `NONE` (default), `FETCH`, `FETCH_ONE`, or `STORE`.
- `tunnelEndpoint`: optional instance result tunnel URL; applies to result downloads.
- Outputs: `instanceId`, `size`, and `rows`, `row`, or `uri`. `FETCH_ONE` reads at most one row, so its size is 0 or 1.
- `STORE` writes incrementally to Ion using the SDK's bounded result iterator. The RAM principal needs result tunnel download permissions.

```yaml
id: maxcompute_query
namespace: company.team

tasks:
  - id: query
    type: io.kestra.plugin.alibaba.maxcompute.Query
    accessKeyId: "{{ secret('ALIBABA_ACCESS_KEY_ID') }}"
    accessKeySecret: "{{ secret('ALIBABA_ACCESS_KEY_SECRET') }}"
    region: cn-shanghai
    project: analytics
    sql: SELECT id, amount FROM orders
    fetchType: STORE
```

### `io.kestra.plugin.alibaba.maxcompute.Trigger`

Polls SQL and produces one execution per non-empty batch. Required `watermarkField` must be a monotonically increasing, non-null column included in every row. `initialWatermark` defaults to empty; use a lower bound such as `0` for numeric IDs. Numeric values compare numerically, ISO instants chronologically, and other strings lexicographically. Type and value are persisted together in namespace KV.

Use a strict greater-than filter and ascending order. Do not split rows sharing a watermark across batches: a subsequent strict filter skips the remaining ties. Prefer a unique increasing column when timestamps are not unique. Late inserts below the committed watermark are outside this trigger's contract.

`trigger.watermark` is text interpolated into SQL, escaped for a single-quoted literal. Surround it with quotes in SQL. `FETCH` and `STORE` both advance from delivered rows. KV read and write failures fail the poll.

```yaml
id: maxcompute_new_orders
namespace: company.team

tasks:
  - id: report
    type: io.kestra.plugin.core.log.Log
    message: "{{ trigger.size }} new orders"

triggers:
  - id: orders
    type: io.kestra.plugin.alibaba.maxcompute.Trigger
    accessKeyId: "{{ secret('ALIBABA_ACCESS_KEY_ID') }}"
    accessKeySecret: "{{ secret('ALIBABA_ACCESS_KEY_SECRET') }}"
    region: cn-shanghai
    project: analytics
    sql: SELECT id, amount FROM orders WHERE id > '{{ trigger.watermark }}' ORDER BY id ASC LIMIT 50
    watermarkField: id
    initialWatermark: "0"
    fetchType: STORE
    interval: PT1M
```

### `io.kestra.plugin.alibaba.sls.Query`

Queries one page of logs by search filter or SQL analysis. Set `project` and `logstore`; `query` and `topic` default to empty. `from` and `to` accept ISO instants or epoch seconds, defaulting to the past 15 minutes through now. Invalid times fail instead of silently changing the window.

`lines` is 1–100 (default 100); `offset` is non-negative (default 0). Use offsets for additional search pages. Incomplete responses fail. `FETCH` (default), `FETCH_ONE`, `STORE`, and `NONE` return `count` and applicable `logs`, `log`, or `uri`.

### `io.kestra.plugin.alibaba.sls.Push`

Ingests logs into `project` / `logstore`. `from` uses Kestra's `Data.From` contract: inline maps, lists, JSON strings, or supported data URIs. Records are consumed with `Data.from(from).read(runContext)` and sent in batches of at most 4,096. Internal storage reads follow the runtime's Ion format, including binary Ion on Kestra 2.0.

`__time__` accepts epoch seconds; `timestamp` accepts an ISO instant. Absent timestamps use current time. Invalid values fail with the record index and field name. SLS's unsigned 32-bit epoch range is enforced, including dates after 2038.

```yaml
id: sls_push
namespace: company.team

tasks:
  - id: push
    type: io.kestra.plugin.alibaba.sls.Push
    accessKeyId: "{{ secret('ALIBABA_ACCESS_KEY_ID') }}"
    accessKeySecret: "{{ secret('ALIBABA_ACCESS_KEY_SECRET') }}"
    region: cn-hangzhou
    project: ops-logs
    logstore: app-events
    from:
      - level: INFO
        message: Flow finished
```

### `io.kestra.plugin.alibaba.sls.Trigger`

Consumes log groups by shard ingestion position, persisting a map of shard IDs to opaque cursors in namespace KV. Each poll snapshots shard end cursors and consumes all pages up to them. Newly ingested logs with older event timestamps are included. New shards start at `lookback` (default `PT5M`); readonly shards returned by SLS after splits are also consumed.

`query` is an SLS SPL consumption filter, such as `* | where level == 'ERROR'`, rather than index search or SQL analysis. `topic` optionally filters groups. `FETCH` and `STORE` return `count` and `logs` or `uri`; STORE writes incrementally. Clients shut down after every poll. A failed shard page, output upload, execution construction, or KV operation fails the poll. Cursors commit together only after all pages succeed.

Use `fetchType: STORE` for high-volume logstores, long lookback windows, or catch-up after downtime. The default `FETCH` mode accumulates the complete matching backlog across all shard pages in worker memory and execution variables. It is suitable for small log batches. `STORE` writes results incrementally to internal storage and returns their URI.

```yaml
id: sls_on_errors
namespace: company.team

tasks:
  - id: alert
    type: io.kestra.plugin.core.log.Log
    message: "{{ trigger.count }} error logs received"

triggers:
  - id: errors
    type: io.kestra.plugin.alibaba.sls.Trigger
    accessKeyId: "{{ secret('ALIBABA_ACCESS_KEY_ID') }}"
    accessKeySecret: "{{ secret('ALIBABA_ACCESS_KEY_SECRET') }}"
    region: cn-hangzhou
    project: ops-logs
    logstore: app-events
    query: "* | where level == 'ERROR'"
    fetchType: STORE
    interval: PT1M
```

Both triggers use length-prefixed state keys. State commits and scheduler execution persistence are separate operations, so downstream processing should be idempotent across scheduler crashes; these triggers do not claim transactional exactly-once delivery. Cursor expiry surfaces as an error rather than resetting state and replaying logs.

### `io.kestra.plugin.alibaba.fc.Invoke`

Invokes a [Function Compute 3.0](https://www.alibabacloud.com/help/en/functioncompute/fc-3-0/developer-reference/sdk-reference-20230330) function. The task fails on a non-2xx response, and also when the function itself throws, which Function Compute reports with status 200 and an `X-Fc-Error-Type` header.

- Required: `functionName`, and `accountId` unless `endpointOverride` is set.
- Optional: `payload` (a map, list, number or boolean sent as JSON, or a string sent as is), `invocationType` (`SYNC` by default, or `ASYNC` to queue the event and return immediately), `qualifier` (version or alias, `LATEST` by default).
- Timeout: a call waits for the response up to 90% of the task `timeout` (so the plugin error, not the generic Kestra timeout, is shown), or 10 minutes when it is not set. For longer functions, raise `timeout` or use `ASYNC`.
- Outputs: `statusCode`, `requestId`, `uri` (the response body in internal storage), and `body` (the response as text, only when it is at most 512 KB; empty for `ASYNC`).

### `io.kestra.plugin.alibaba.ecs.List`

Lists the instances of a region with the [DescribeInstances](https://www.alibabacloud.com/help/en/ecs/developer-reference/api-ecs-2014-05-26-describeinstances) API, following pagination. Each instance has the API fields, for example `InstanceId`, `InstanceName` and `Status`.

- Required: `region`.
- Optional: `instanceIds` (up to 100), `status` (`PENDING`, `RUNNING`, `STARTING`, `STOPPING`, `STOPPED`), `instanceName` (supports `*`), `fetchType` (`FETCH` by default, `FETCH_ONE`, `STORE`, `NONE`).
- Outputs: `rows`, `row`, `uri` or `size` depending on `fetchType`. With `STORE`, each page is written to the file as it arrives.

Each ECS API call waits up to 90% of the task `timeout` (so the plugin error, not the generic Kestra timeout, is shown), or 30 seconds when it is not set. When `Start`, `Stop` or `Reboot` gets no response in time, the request may already have been accepted, so check the instance status before retrying.

### `io.kestra.plugin.alibaba.ecs.Start`

Starts stopped instances. The task returns once the request is accepted, while instances are still `Starting`.

- Required: `region`, `instanceIds` (up to 100).
- Outputs: `requestId`, `instances` (`instanceId`, `previousStatus`, `currentStatus`).

### `io.kestra.plugin.alibaba.ecs.Stop`

Stops running instances. The task returns once the request is accepted, while instances are still `Stopping`.

- Required: `region`, `instanceIds` (up to 100).
- Optional: `forceStop` (default `false`), `stoppedMode` (`KEEP_CHARGING` or `STOP_CHARGING`).
- Outputs: `requestId`, `instances`.

### `io.kestra.plugin.alibaba.ecs.Reboot`

Reboots running instances.

- Required: `region`, `instanceIds` (up to 100).
- Optional: `forceReboot` (default `false`).
- Outputs: `requestId`, `instances`.

If one instance of a `Start`, `Stop` or `Reboot` batch is rejected, the task fails and logs which instances were accepted, since the API has already acted on them.

### EMR Serverless Spark

Use the `io.kestra.plugin.alibaba.emr` tasks with an existing workspace. Set `region`, `workspaceId`, `accessKeyId`, `accessKeySecret` and, for temporary credentials, `securityToken`. The default endpoint is `https://emr-serverless-spark.<region>.aliyuncs.com`. With `endpointOverride`, supply a trusted HTTPS origin without a path, credentials or query string. Plain HTTP is accepted only on loopback for testing.

The [EMR Serverless Spark API reference](https://www.alibabacloud.com/help/en/emr/emr-serverless-spark/developer-reference/api-emr-serverless-spark-2023-08-08-overview) lists available operations. Grant only the operations used by the flow and ensure the caller has access to the workspace and queue.

| Task | What it does | EMR operations |
| --- | --- | --- |
| `SubmitJobRun` | Preview the effective settings or run a Spark job | StartJobRun, optionally GetTemplate, ListTemplate, ListWorkspaceQueues, GetJobRun and CancelJobRun |
| `GetJobRun` | Fetch the current state and refresh optional UI links | GetJobRun |
| `WaitForJobRun` | Wait for an existing job without submitting it again | GetJobRun, optionally CancelJobRun |
| `CancelJobRun` | Check the state and request cancellation once | GetJobRun and CancelJobRun |
| `ListJobRuns` | List jobs by name, queue, state or tag | ListJobRuns |
| `ListJobExecutors` | List driver and executor metrics and get executor IDs | ListJobExecutors |
| `GetJobLogs` | Retrieve a single driver or executor log stream | ListExecutorLogs and ListLogContents |
| `CollectJobLogs` | Collect multiple streams into separate files | ListExecutorLogs, ListLogContents and optionally ListJobExecutors |

#### Preview, submit and monitor

Start with a read-only preview. To run the SQL, set `dryRun` to `false`. A submitted job consumes compute resources.

```yaml
id: preview_serverless_spark
namespace: company.team

tasks:
  - id: submit
    type: io.kestra.plugin.alibaba.emr.SubmitJobRun
    region: cn-hangzhou
    workspaceId: w-example
    accessKeyId: "{{ secret('ALIBABA_ACCESS_KEY_ID') }}"
    accessKeySecret: "{{ secret('ALIBABA_ACCESS_KEY_SECRET') }}"
    sql: SELECT 1
    dryRun: true
    executionTimeoutSeconds: 600
    timeout: PT12M
```

- The preview returns `state: Preview`, the resolved queue, template, engine version and resource settings. It does not create a job or validate the SQL against Spark.
- Set either `templateBizId` or `templateName` to select a template. Otherwise, the task looks up the workspace default unless `enableTemplate: false`. A missing default is allowed. An explicit missing or ambiguous template fails the task. Set `resourceQueueId` to choose a queue. Otherwise the task looks up the first named development queue, falling back to `dev_queue` on an empty list.
- Dedicated properties such as `driverMemory` override `sparkConf`, followed by `sparkSubmitParameters`, template values and built-in defaults. Driver and executor sizes default to one core and 4 GiB each. The parser handles Spark options such as `--class`, `--conf`, `--executor-memory`, `--num-executors` and `--py-files` without a shell. Pass application arguments in `entryPointArguments`.
- For a file, replace `sql` with an `entryPoint` in OSS ending in `.sql`, `.py` or `.jar`. A JAR can specify `mainClass`. Prepare the file in OSS first. The running Spark job must be able to read it. For inline SQL, `sqlDefines` substitutes strings into `${name}` placeholders. Use only trusted values. For SQL files the values are passed as Hive variables.
- Submission waits by default. For asynchronous execution set `waitForCompletion: false` and pass `{{ outputs.submit.jobRunId }}` to another task. A waiter fails on Failed, Cancelled or CancelFailed. Use `GetJobRun` to inspect any state without failing the flow. Set `executionTimeoutSeconds` to cap remote runtime and a longer Kestra `timeout` for a synchronous task.
- On kill or timeout the submitter requests cancellation by default while it owns the job. A separate waiter leaves the job running unless `cancelOnKill: true`. After an asynchronous submission, stopping the flow between tasks does not automatically cancel the remote job. A state of Cancelling means the request is pending. Check again until Cancelled.
- Use Kestra's task retry policy for transient failures. For a task run with execution and task run IDs, the default `clientToken` stays the same across attempts. A new execution uses a new token. Check the previous job before starting a new execution if submission was interrupted.
- Both list tasks return one page with up to 100 results (20 by default). Pass `nextToken` to continue. `FETCH` returns `jobRuns` or `executors`, `FETCH_ONE` returns `row`, `STORE` returns an ION file `uri`, and `NONE` returns page metadata. The executor list also returns `executorIds` for FETCH, excluding the driver.

#### Spark UI and log files

Use the following read-only flow to inspect an existing job. By default, `GetJobRun`, `WaitForJobRun` and synchronous `SubmitJobRun` return a temporary Spark UI or History Server link when EMR provides one. Anyone who can read the execution outputs can copy the token. Set `includeWebUI: false` on each relevant task to omit this link and remove any positive `waitForWebUI` duration.

```yaml
id: inspect_serverless_spark
namespace: company.team
inputs:
  - id: job
    type: STRING

tasks:
  - id: inspect
    type: io.kestra.plugin.alibaba.emr.GetJobRun
    region: cn-hangzhou
    workspaceId: w-example
    accessKeyId: "{{ secret('ALIBABA_ACCESS_KEY_ID') }}"
    accessKeySecret: "{{ secret('ALIBABA_ACCESS_KEY_SECRET') }}"
    jobRunId: "{{ inputs.job }}"
    waitForWebUI: PT30S

  - id: logs
    type: io.kestra.plugin.alibaba.emr.CollectJobLogs
    region: cn-hangzhou
    workspaceId: w-example
    accessKeyId: "{{ secret('ALIBABA_ACCESS_KEY_ID') }}"
    accessKeySecret: "{{ secret('ALIBABA_ACCESS_KEY_SECRET') }}"
    jobRunId: "{{ inputs.job }}"
    maxExecutors: 1
    maxBytes: 1048576
```

Open **Outputs** in Kestra and select `webUI`. For asynchronous submissions, use `GetJobRun` with the returned job run ID to get the live link or refresh an expired link. A preview or an asynchronous submission does not poll for a UI.

- Set `includeSignedLogUrls: true` to receive temporary live driver log URLs. They are off by default. Unsigned OSS log paths, console links and files collected by log tasks are independent of this setting.
- The legacy `includeSignedUrls` property sets both options when supplied. Each explicit new property overrides its own part of that setting.
- The plugin keeps temporary links out of its log messages. Built-in console links require a separate Alibaba Cloud login and are omitted on custom endpoints.

`GetJobLogs` returns a file `uri`. `CollectJobLogs` exposes nonempty files under `files`. Reference driver output with `{{ outputs.logs.files['driver-stdout.log'] }}`. It collects only the driver by default. Select up to 20 executors with `executorIds` or `maxExecutors`. Supported streams are `stdout`, `stderr`, `log4j` (alias `syslog`) and `startup`. The default per-stream limit is 1 MiB, with a maximum of 16 MiB per stream and 64 MiB per collection. Check `missing`, `empty`, `truncated` and `skipped` before treating a snapshot as complete.

EMR may take time to publish archived files. Set `requireLogs: true` and configure retries on the log task to wait for at least one nonempty file. Place collection in a guarded `finally` block to collect logs after a job fails. Raw logs can contain sensitive data. Restrict access to internal storage and apply the appropriate execution and file retention policy.

### MNS message bodies and delivery

MNS tasks and triggers use the [MNS SDK](https://www.alibabacloud.com/help/en/mns/developer-reference/foreword), which calls the endpoint with its own HTTP client, so Kestra's HTTP client allow and deny lists do not apply to `endpointOverride`.

Message bodies are sent and read as raw strings, which is what the MNS console and HTTP API use. The Java SDK's default `setMessageBody(String)` Base64-encodes bodies: decode such messages in your flow with the `base64decode` Pebble filter.

`Consume` stores the received messages first and only then deletes them, so the stored file always holds every deleted message. Keep `maxDuration` below the queue's visibility timeout (30 seconds by default): a message whose receipt handle expired before the deletion is delivered again, and the failed deletion is logged as a warning. `Trigger` deletes the messages once the file is stored, before the scheduler saves the execution, so a failure in between loses them; set `autoDelete: false` to keep them in the queue until their visibility timeout ends. `RealtimeTrigger` deletes the messages of a poll once Kestra has taken them and requests more, so a stop or kill never deletes a message that was not handed over, although a crash right after the hand-over can still lose it.

MNS requests use a 10 second connect timeout and a 45 second socket timeout, above the 30 second maximum long-poll wait, with up to 3 retries.

### `io.kestra.plugin.alibaba.mns.Publish`

Sends messages to a queue in batches of 16.

- Required: `queue`, `from` (a message, a list of messages, or a `kestra://` ION file with one message per row). Each message has a `data` field (a string, or a map or list sent as JSON) and optional `delaySeconds` (0 to 604800) and `priority` (1 to 16).
- Inline messages are rendered once by Kestra. Rows read from a `kestra://` file are sent as is, so file content is never evaluated as a template.
- If a batch fails, the error says how many messages were already published: a retry publishes them again.
- Outputs: `messagesCount`.

### `io.kestra.plugin.alibaba.mns.Consume`

Receives messages until the queue is empty, `maxRecords` is reached or `maxDuration` elapses, and stores them in an ION file.

- Required: `queue`.
- Optional: `maxDuration` (20 seconds by default), `maxRecords` (1000 by default, at least 1), `serdeType` (`STRING` by default, or `JSON`; a body that is not valid JSON is kept as a string and logged), `autoDelete` (`true` by default).
- Outputs: `count`, and `uri` when at least one message was received.

### `io.kestra.plugin.alibaba.mns.Trigger`

Polls a queue every `interval` (60 seconds by default) and starts one execution per poll that received messages, with the same options as `Consume`.

- Required: `queue`.
- Outputs: `trigger.count`, `trigger.uri`.

### `io.kestra.plugin.alibaba.mns.RealtimeTrigger`

Long-polls a queue and starts one execution per message. It only polls when executions are requested, so messages are never buffered without bound.

- Required: `queue`.
- Optional: `serdeType`, `autoDelete`, `waitTime` (20 seconds by default, from 1 to 30), `batchSize` (16 by default, from 1 to 16).
- Outputs: `trigger.data`, `trigger.messageId`.
