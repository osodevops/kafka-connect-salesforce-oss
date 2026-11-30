package sh.oso.salesforce.source;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.SourceRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import sh.oso.salesforce.bulk.BulkQueryClient;
import sh.oso.salesforce.limits.RateGovernor;
import sh.oso.salesforce.pubsub.ChangeEventUtils;
import sh.oso.salesforce.pubsub.DecodedEvent;
import sh.oso.salesforce.pubsub.PubSubClient;
import sh.oso.salesforce.pubsub.PubSubStreamException;
import sh.oso.salesforce.pubsub.SubscribeOptions;
import sh.oso.salesforce.rest.RestClient;
import sh.oso.salesforce.schema.CsvValueConverter;
import sh.oso.salesforce.schema.DescribeToConnect;

import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;

/**
 * Per-SObject ingestion state machine: optional Bulk 2.0 snapshot, then event-driven sync
 * (Pub/Sub CDC) or periodic Bulk polling, with seamless snapshot→stream handoff and
 * gap/overflow recovery. Failures in one pipeline do not affect other SObjects.
 */
final class SObjectPipeline implements SourcePipeline {

    private static final Logger LOG = LoggerFactory.getLogger(SObjectPipeline.class);
    private static final DateTimeFormatter SOQL_DATETIME =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(java.time.ZoneOffset.UTC);

    private final SourceConfig config;
    private final String sobject;          // as configured: names the Kafka topic and offset partition
    private final String apiName;          // REST and SOQL name (My_Object__c)
    private final String cdcTopicName;
    private final RestClient rest;
    private final BulkQueryClient bulkQuery;
    private final RateGovernor governor;
    private final SourceRecordFactory records;
    private final SObjectOffset offset;
    private final ResilientSubscription stream; // null in polling mode
    private final Heartbeat heartbeat;
    /** Events taken from the stream and not yet emitted; one that fails is retried from here. */
    private final Deque<DecodedEvent> pendingEvents = new ArrayDeque<>();
    private byte[] recoveryProbe;          // position recorded for a resync that has yet to finish

    private boolean recoveryPending;       // replay position lost; apply sf.gap.recovery
    private PubSubStreamException lostReplay;
    private boolean forceLatest;           // sf.gap.recovery=latest: resume from newest once
    private String snapshotJobId;
    private String snapshotLocator;
    private boolean snapshotJobExhausted;
    private String pendingCursor;          // polling: cursor to store once the job completes
    private String activePollJobId;
    private String activePollLocator;
    private long lastPollStartedAt;
    private Schema describeSchema;

    SObjectPipeline(SourceConfig config, String sobject, RestClient rest, BulkQueryClient bulkQuery,
                    PubSubClient pubsub, RateGovernor governor, Map<String, Object> storedOffset) {
        this.config = config;
        this.sobject = sobject;
        this.apiName = SObjectNames.apiName(sobject);
        this.cdcTopicName = SObjectNames.cdcChannel(sobject);
        this.rest = rest;
        this.bulkQuery = bulkQuery;
        this.governor = governor;
        this.stream = pubsub == null ? null : new ResilientSubscription(pubsub, cdcTopicName,
                "CDC stream for " + sobject,
                "Enable Change Data Capture for " + apiName + " (Setup > Change Data Capture)",
                config.getInt(SourceConfig.PUBSUB_BATCH_SIZE));
        this.records = new SourceRecordFactory(sobject, config.topicFor(sobject));
        this.offset = SObjectOffset.fromMap(storedOffset);
        this.heartbeat = new Heartbeat(config, sobject, cdcTopicName, SObjectOffset.partition(sobject));
        heartbeat.persisted(offset.replayId());
        if (offset.mode() == SObjectOffset.Mode.SNAPSHOT
                && (storedOffset == null || storedOffset.isEmpty())) {
            if (!config.getBoolean(SourceConfig.SNAPSHOT_ENABLED)) {
                offset.setMode(realtimeMode());
            }
        }
        LOG.info("Pipeline for {} starting in mode {}", sobject, offset.mode());
    }

    @Override
    public String name() {
        return sobject;
    }

    @Override
    public List<SourceRecord> poll() throws InterruptedException {
        return switch (offset.mode()) {
            case SNAPSHOT -> snapshotStep();
            case EVENT_DRIVEN -> eventStep();
            case POLLING -> pollingStep();
        };
    }

    // ---------------------------------------------------------------- snapshot

    private List<SourceRecord> snapshotStep() throws InterruptedException {
        if (snapshotJobId == null) {
            startSnapshot();
            return List.of();
        }
        BulkQueryClient.JobStatus status = bulkQuery.getStatus(snapshotJobId);
        if (status.isFailed()) {
            throw new ConnectException("Snapshot Bulk job " + snapshotJobId + " for " + sobject
                    + " failed: " + status.errorMessage());
        }
        if (!status.isComplete()) {
            return List.of();
        }
        governor.acquire(RateGovernor.DAILY_API_REQUESTS);
        BulkQueryClient.ResultPage page = bulkQuery.fetchResults(snapshotJobId, snapshotLocator,
                config.getInt(SourceConfig.RESULT_MAX_ROWS));
        snapshotLocator = page.nextLocator();
        List<SourceRecord> out = new ArrayList<>();
        for (Map<String, String> row : page.records()) {
            out.add(records.fromBulkRow(describeSchema(), row, "created", offset.toMap()));
        }
        if (snapshotLocator == null) {
            completeSnapshot();
        }
        return out;
    }

    private void startSnapshot() throws InterruptedException {
        if (realtimeMode() == SObjectOffset.Mode.EVENT_DRIVEN && offset.probeReplayId() == null) {
            // Probe the CDC stream's current position before snapshotting; the handoff
            // subscription replays from here so nothing between probe and completion is lost.
            byte[] probe = stream.probeLatestReplayId();
            if (probe == null) {
                return; // transient failure; retried on a later poll
            }
            offset.setProbeReplayId(probe);
            LOG.info("Recorded CDC probe replayId for {} before snapshot", sobject);
        }
        governor.acquire(RateGovernor.DAILY_BULK_V2_QUERY_JOBS);
        String since = config.getString(SourceConfig.SNAPSHOT_SINCE);
        String soql = SoqlBuilder.snapshotQuery(apiName, describe(), since);
        BulkQueryClient.validateSoql(soql);
        pendingCursor = SOQL_DATETIME.format(Instant.now());
        snapshotJobId = bulkQuery.createJob(soql, false);
        LOG.info("Snapshot for {} started (job {})", sobject, snapshotJobId);
    }

    private void completeSnapshot() {
        offset.setSnapshotCompletionTimestamp(Instant.now().toEpochMilli());
        offset.setLastSystemModstamp(pendingCursor);
        offset.setMode(realtimeMode());
        snapshotJobId = null;
        snapshotLocator = null;
        LOG.info("Snapshot for {} complete; transitioning to {}", sobject, offset.mode());
    }

    // ---------------------------------------------------------------- event-driven

    private List<SourceRecord> eventStep() throws InterruptedException {
        if (recoveryPending) {
            return recoverLostReplay();
        }
        if (pendingEvents.isEmpty()) {
            try {
                pendingEvents.addAll(stream.poll(this::resumeOptions));
            } catch (PubSubStreamException e) {
                LOG.warn("CDC stream for {} lost its replay position ({}); applying sf.gap.recovery={}",
                        sobject, e.getMessage(), config.gapRecovery());
                lostReplay = e;
                recoveryPending = true;
                return recoverLostReplay();
            }
            if (pendingEvents.isEmpty()) {
                return followIdlePosition();
            }
        }
        List<SourceRecord> out = new ArrayList<>();
        while (!pendingEvents.isEmpty()) {
            DecodedEvent event = pendingEvents.peek();
            byte[] replayIdBefore = offset.replayId();
            Long commitTimestampBefore = offset.commitTimestamp();
            List<SourceRecord> produced = new ArrayList<>();
            try {
                processEvent(event, produced);
            } catch (RuntimeException e) {
                // Processing this event failed (typically a REST or Bulk call). Keep the event
                // and put the offset back, so it is retried in order and nothing overtakes it.
                offset.setReplayId(replayIdBefore);
                offset.setCommitTimestamp(commitTimestampBefore);
                if (out.isEmpty()) {
                    throw e;
                }
                LOG.warn("Processing a change event for {} failed ({}); delivering the {} records before "
                        + "it and retrying", sobject, e.getMessage(), out.size());
                break;
            }
            pendingEvents.remove();
            out.addAll(produced);
        }
        if (!out.isEmpty()) {
            heartbeat.persisted(offset.replayId());
        }
        return out;
    }

    /**
     * Nothing to deliver: adopt the position from Salesforce's keepalive, so a reconnect does
     * not resume from an event whose position has aged out, and persist it if heartbeats are on.
     */
    private List<SourceRecord> followIdlePosition() {
        byte[] idle = stream.idlePosition();
        if (idle == null) {
            return List.of();
        }
        offset.setReplayId(idle);
        return heartbeat.maybeEmit(idle, offset.toMap());
    }

    private void processEvent(DecodedEvent event, List<SourceRecord> out) throws InterruptedException {
        GenericRecord header = ChangeEventUtils.changeEventHeader(event.payload())
                .orElseThrow(() -> new ConnectException("Event on " + cdcTopicName + " has no ChangeEventHeader"));
        String changeType = header.get("changeType").toString();
        long commitTimestamp = (Long) header.get("commitTimestamp");
        offset.setReplayId(event.replayId());
        offset.setCommitTimestamp(commitTimestamp);

        // Snapshot-handoff dedup: drop changes committed before the snapshot finished —
        // the snapshot already delivered their post-image.
        if (offset.snapshotCompletionTimestamp() != null
                && commitTimestamp < offset.snapshotCompletionTimestamp()) {
            LOG.debug("Dropping {} event for {} committed before snapshot completion", changeType, sobject);
            return;
        }
        if (changeType.startsWith("GAP_")) {
            recoverFromGap(changeType, header, out);
            return;
        }
        @SuppressWarnings("unchecked")
        List<Object> recordIds = (List<Object>) header.get("recordIds");
        for (Object idObj : recordIds) {
            String recordId = idObj.toString();
            DecodedEvent enriched = maybeFetchFullRecord(event, changeType);
            out.add(records.fromChangeEvent(enriched, header, changeType, recordId, offset.toMap()));
            if ("DELETE".equals(changeType) && config.getBoolean(SourceConfig.EMIT_TOMBSTONE_ON_DELETE)) {
                out.add(records.tombstone(recordId, offset.toMap()));
            }
        }
    }

    private DecodedEvent maybeFetchFullRecord(DecodedEvent event, String changeType) {
        if (!"UPDATE".equals(changeType) || !config.getBoolean(SourceConfig.FULL_RECORD_ON_UPDATE)) {
            return event;
        }
        GenericRecord header = ChangeEventUtils.changeEventHeader(event.payload()).orElseThrow();
        @SuppressWarnings("unchecked")
        List<Object> recordIds = (List<Object>) header.get("recordIds");
        if (recordIds.size() != 1) {
            return event;
        }
        governor.acquire(RateGovernor.DAILY_API_REQUESTS);
        String recordId = recordIds.get(0).toString();
        return rest.retrieve(apiName, recordId, null)
                .map(json -> mergePostImage(event, recordId, json))
                .orElse(event);
    }

    /**
     * Fills event fields that are null (and not explicitly nulled) from the REST post-image.
     *
     * <p>Change events carry date, datetime and time fields as Avro {@code long}, while REST
     * returns them as ISO-8601 text ({@code 2024-01-31}, {@code 2024-01-31T09:30:00.000+0000},
     * {@code 09:30:00.000Z}). They are converted the same way as snapshot and gap-recovery rows
     * ({@link CsvValueConverter}): epoch millis, dates at midnight UTC, time-only fields as millis
     * since midnight. A value that cannot be converted leaves that one field as the change event
     * had it, so a single field can never fail the task. The warning names the field and the
     * record Id so the record can be found, but never the value, which is record data.</p>
     */
    private DecodedEvent mergePostImage(DecodedEvent event, String recordId, JsonNode json) {
        GenericRecord payload = event.payload();
        for (org.apache.avro.Schema.Field field : payload.getSchema().getFields()) {
            if (ChangeEventUtils.HEADER_FIELD.equals(field.name()) || payload.get(field.name()) != null) {
                continue;
            }
            JsonNode value = json.path(field.name());
            if (value.isMissingNode() || value.isNull()) {
                continue;
            }
            org.apache.avro.Schema fieldSchema = ChangeEventUtils.unwrapNullable(field.schema());
            try {
                switch (fieldSchema.getType()) {
                    case STRING, ENUM -> payload.put(field.name(), value.asText());
                    case LONG -> payload.put(field.name(), value.isNumber() ? value.asLong()
                            : CsvValueConverter.convert(Schema.OPTIONAL_INT64_SCHEMA, field.name(), value.asText()));
                    case INT -> payload.put(field.name(), value.asInt());
                    case DOUBLE -> payload.put(field.name(), value.asDouble());
                    case FLOAT -> payload.put(field.name(), (float) value.asDouble());
                    case BOOLEAN -> payload.put(field.name(), value.asBoolean());
                    default -> {
                        // leave complex types absent
                    }
                }
            } catch (RuntimeException e) {
                // Never log the value: it is record data.
                LOG.warn("Could not convert field {} of {} record {} from the full record ({}); keeping the "
                        + "change event's value for that field", field.name(), sobject, recordId,
                        e.getClass().getSimpleName());
            }
        }
        return event;
    }

    private void recoverFromGap(String changeType, GenericRecord header, List<SourceRecord> out)
            throws InterruptedException {
        LOG.warn("Gap event {} on {}; sf.gap.recovery={}", changeType, sobject, config.gapRecovery());
        if (config.gapRecovery() == SourceConfig.GapRecovery.FAIL) {
            throw new ConnectException("Gap event " + changeType + " on " + sobject
                    + " and sf.gap.recovery=fail");
        }
        if ("GAP_OVERFLOW".equals(changeType)) {
            // Overflow doesn't identify affected records; recover per strategy.
            if (config.gapRecovery() == SourceConfig.GapRecovery.RESYNC) {
                resync(out);
            } else {
                LOG.warn("Skipping overflow gap on {} (sf.gap.recovery=latest); data loss accepted", sobject);
            }
            return;
        }
        // Targeted gap (specific records): reconstruct each by REST re-query.
        @SuppressWarnings("unchecked")
        List<Object> recordIds = (List<Object>) header.get("recordIds");
        String eventType = SourceRecordFactory.eventTypeFor(changeType.substring("GAP_".length()));
        for (Object idObj : recordIds) {
            String recordId = idObj.toString();
            governor.acquire(RateGovernor.DAILY_API_REQUESTS);
            rest.retrieve(apiName, recordId, null).ifPresentOrElse(json -> {
                Map<String, String> row = new java.util.LinkedHashMap<>();
                json.fields().forEachRemaining(e -> {
                    if (!e.getValue().isContainerNode() && !e.getValue().isNull()) {
                        row.put(e.getKey(), e.getValue().asText());
                    }
                });
                row.put("Id", recordId);
                out.add(records.fromBulkRow(describeSchema(), row, eventType, offset.toMap()));
            }, () -> LOG.warn("Gap record {} on {} no longer retrievable", recordId, sobject));
        }
    }

    /** Incremental Bulk resync from the watermark (minus a safety buffer). */
    private void resync(List<SourceRecord> out) throws InterruptedException {
        long watermark = offset.commitTimestamp() != null ? offset.commitTimestamp()
                : offset.snapshotCompletionTimestamp() != null ? offset.snapshotCompletionTimestamp()
                : 0L;
        String from = SOQL_DATETIME.format(Instant.ofEpochMilli(
                Math.max(0, watermark - config.getLong(SourceConfig.GAP_RESYNC_BUFFER_MS))));
        governor.acquire(RateGovernor.DAILY_BULK_V2_QUERY_JOBS);
        String jobId = bulkQuery.createJob(SoqlBuilder.resyncQuery(apiName, describe(), from), false);
        LOG.info("Gap resync for {} from {} (job {})", sobject, from, jobId);
        String locator = null;
        while (true) {
            BulkQueryClient.JobStatus status = bulkQuery.getStatus(jobId);
            if (status.isFailed()) {
                throw new ConnectException("Gap resync job " + jobId + " failed: " + status.errorMessage());
            }
            if (status.isComplete()) {
                break;
            }
            Thread.sleep(200);
        }
        do {
            BulkQueryClient.ResultPage page = bulkQuery.fetchResults(jobId, locator,
                    config.getInt(SourceConfig.RESULT_MAX_ROWS));
            for (Map<String, String> row : page.records()) {
                out.add(records.fromBulkRow(describeSchema(), row, "updated", offset.toMap()));
            }
            locator = page.nextLocator();
        } while (locator != null);
    }

    /** Where a new subscription starts: the stored position, else the configured start point. */
    private SubscribeOptions resumeOptions() {
        int batchSize = config.getInt(SourceConfig.PUBSUB_BATCH_SIZE);
        if (offset.replayId() != null) {
            return SubscribeOptions.custom(cdcTopicName, offset.replayId(), batchSize);
        }
        if (offset.probeReplayId() != null) {
            return SubscribeOptions.custom(cdcTopicName, offset.probeReplayId(), batchSize);
        }
        if (!forceLatest && config.eventStart() == SourceConfig.EventStart.ALL) {
            return SubscribeOptions.earliest(cdcTopicName, batchSize);
        }
        return SubscribeOptions.latest(cdcTopicName, batchSize);
    }

    /**
     * Applies {@code sf.gap.recovery} after the stored replay position was rejected (typically
     * a task stopped for longer than the 72-hour retention window).
     */
    private List<SourceRecord> recoverLostReplay() throws InterruptedException {
        SourceConfig.GapRecovery strategy = config.gapRecovery();
        if (strategy == SourceConfig.GapRecovery.FAIL) {
            // Keep the stored offset: a restarted task fails the same way until an operator acts.
            throw new FatalPipelineException("CDC replay position lost for " + sobject
                    + " and sf.gap.recovery=fail", lostReplay);
        }
        stream.reset();
        if (strategy == SourceConfig.GapRecovery.LATEST) {
            offset.setReplayId(null);
            offset.setProbeReplayId(null);
            forceLatest = true;
            recoveryPending = false;
            LOG.warn("Resubscribing {} from LATEST; events during downtime lost", sobject);
            return List.of();
        }
        // RESYNC: record the stream's current position first, then re-read everything changed
        // since the watermark; resuming from the probe leaves no gap between the two.
        if (recoveryProbe == null) {
            recoveryProbe = stream.probeLatestReplayId();
            if (recoveryProbe == null) {
                return List.of(); // transient failure; retried on a later poll
            }
        }
        // A resync that fails is retried from the same probe: it predates every attempt, so
        // nothing published while the resync was failing is skipped.
        offset.setReplayId(null);
        offset.setProbeReplayId(recoveryProbe);
        List<SourceRecord> out = new ArrayList<>();
        resync(out);
        recoveryProbe = null;
        recoveryPending = false;
        return out;
    }

    // ---------------------------------------------------------------- polling

    private List<SourceRecord> pollingStep() throws InterruptedException {
        if (activePollJobId == null) {
            long interval = config.getInt(SourceConfig.POLL_INTERVAL_MS);
            if (System.currentTimeMillis() - lastPollStartedAt < interval) {
                return List.of();
            }
            lastPollStartedAt = System.currentTimeMillis();
            governor.acquire(RateGovernor.DAILY_BULK_V2_QUERY_JOBS);
            String soql = SoqlBuilder.pollingQuery(apiName, describe(), offset.lastSystemModstamp());
            BulkQueryClient.validateSoql(soql);
            pendingCursor = SOQL_DATETIME.format(Instant.now());
            activePollJobId = bulkQuery.createJob(soql, config.getBoolean(SourceConfig.INCLUDE_DELETED));
            return List.of();
        }
        BulkQueryClient.JobStatus status = bulkQuery.getStatus(activePollJobId);
        if (status.isFailed()) {
            String jobId = activePollJobId;
            activePollJobId = null;
            throw new ConnectException("Polling Bulk job " + jobId + " for " + sobject
                    + " failed: " + status.errorMessage());
        }
        if (!status.isComplete()) {
            return List.of();
        }
        BulkQueryClient.ResultPage page = bulkQuery.fetchResults(activePollJobId, activePollLocator,
                config.getInt(SourceConfig.RESULT_MAX_ROWS));
        activePollLocator = page.nextLocator();
        boolean jobDone = activePollLocator == null;
        if (jobDone) {
            activePollJobId = null;
            // Advance the cursor only once the whole window has been emitted (at-least-once).
            offset.setLastSystemModstamp(pendingCursor);
        }
        List<SourceRecord> out = new ArrayList<>();
        for (Map<String, String> row : page.records()) {
            out.add(records.fromBulkRow(describeSchema(), row, pollEventType(row), offset.toMap()));
        }
        return out;
    }

    private static String pollEventType(Map<String, String> row) {
        if (Boolean.parseBoolean(row.get("IsDeleted"))) {
            return "deleted";
        }
        String created = row.get("CreatedDate");
        String modstamp = row.get("SystemModstamp");
        return created != null && created.equals(modstamp) ? "created" : "updated";
    }

    // ---------------------------------------------------------------- shared

    private SObjectOffset.Mode realtimeMode() {
        return config.realtimeMode() == SourceConfig.RealtimeMode.EVENT_DRIVEN
                ? SObjectOffset.Mode.EVENT_DRIVEN
                : SObjectOffset.Mode.POLLING;
    }

    private JsonNode describe() {
        governor.acquire(RateGovernor.DAILY_API_REQUESTS);
        return rest.describe(apiName);
    }

    private Schema describeSchema() {
        if (describeSchema == null) {
            describeSchema = DescribeToConnect.toConnectSchema(describe(),
                    config.skipEpochConversionFields());
        }
        return describeSchema;
    }

    @Override
    public void close() {
        if (stream != null) {
            stream.close();
        }
    }
}
