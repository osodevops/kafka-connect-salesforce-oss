package sh.oso.salesforce.source;

import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Importance;
import org.apache.kafka.common.config.ConfigDef.Type;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.config.types.Password;
import sh.oso.salesforce.auth.AuthConfig;
import sh.oso.salesforce.pubsub.PlatformEvents;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/** Configuration for the unified Salesforce source connector ({@code sf.*} namespace). */
public class SourceConfig extends AbstractConfig {

    public static final String AUTH_GRANT_TYPE = "sf.auth.grant.type";
    public static final String INSTANCE_URL = "sf.instance.url";
    public static final String CONSUMER_KEY = "sf.consumer.key";
    public static final String CONSUMER_SECRET = "sf.consumer.secret";
    public static final String USERNAME = "sf.username";
    public static final String PASSWORD = "sf.password";
    public static final String PASSWORD_TOKEN = "sf.password.token";
    public static final String JWT_KEYSTORE_PATH = "sf.jwt.keystore.path";
    public static final String JWT_KEYSTORE_PASSWORD = "sf.jwt.keystore.password";
    public static final String JWT_AUDIENCE = "sf.jwt.audience";
    public static final String API_VERSION = "sf.api.version";
    public static final String SOBJECTS = "sf.sobjects";
    public static final String SOBJECTS_MAX = "sf.sobjects.max";
    public static final String PLATFORM_EVENTS = "sf.platform.events";
    public static final String TOPIC_PREFIX = "sf.topic.prefix";
    public static final String SNAPSHOT_ENABLED = "sf.snapshot.enabled";
    public static final String SNAPSHOT_SINCE = "sf.snapshot.since";
    public static final String REALTIME_MODE = "sf.realtime.mode";
    public static final String EVENT_START = "sf.event.start";
    public static final String GAP_RECOVERY = "sf.gap.recovery";
    public static final String GAP_RESYNC_BUFFER_MS = "sf.gap.resync.buffer.ms";
    public static final String FULL_RECORD_ON_UPDATE = "sf.full.record.on.update";
    public static final String EMIT_TOMBSTONE_ON_DELETE = "sf.emit.tombstone.on.delete";
    public static final String INCLUDE_DELETED = "sf.include.deleted";
    public static final String POLL_INTERVAL_MS = "sf.poll.interval.ms";
    public static final String RESULT_MAX_ROWS = "sf.result.max.rows";
    public static final String SKIP_EPOCH_CONVERSION_FIELDS = "sf.skip.epoch.conversion.fields";
    public static final String PLATFORM_EVENT_PRESERVE_REQUIRED = "sf.platform.event.preserve.required";
    public static final String PLATFORM_EVENT_PRESERVE_NAMESPACE = "sf.platform.event.preserve.namespace";
    public static final String RETRY_BUDGET_MS = "sf.request.max.retries.time.ms";
    public static final String PUBSUB_BATCH_SIZE = "sf.pubsub.batch.size";

    // Endpoint overrides — primarily for testing against a local fake; also useful for proxies.
    public static final String PUBSUB_ENDPOINT = "sf.pubsub.endpoint";
    public static final String PUBSUB_PLAINTEXT = "sf.pubsub.plaintext";
    public static final String TOKEN_ENDPOINT = "sf.token.endpoint";

    // Internal: SObjects and platform events assigned to one task (set by the connector, not users).
    public static final String HEARTBEAT_INTERVAL_MS = "sf.heartbeat.interval.ms";
    public static final String HEARTBEAT_TOPIC = "sf.heartbeat.topic";
    public static final String TASK_SOBJECTS = "sf.task.sobjects";
    public static final String TASK_PLATFORM_EVENTS = "sf.task.platform.events";

    public enum RealtimeMode {EVENT_DRIVEN, POLLING}

    public enum EventStart {LATEST, ALL}

    public enum GapRecovery {RESYNC, LATEST, FAIL}

    public SourceConfig(Map<String, String> originals) {
        super(configDef(), originals);
        validateCombinations();
    }

    public static ConfigDef configDef() {
        return new ConfigDef()
                .define(AUTH_GRANT_TYPE, Type.STRING, "client_credentials",
                        ConfigDef.ValidString.in("client_credentials", "jwt_bearer", "password"),
                        Importance.HIGH, "OAuth flow: client_credentials, jwt_bearer, or password (legacy).")
                .define(INSTANCE_URL, Type.STRING, null, Importance.HIGH,
                        "The org's My Domain URL, e.g. https://acme.my.salesforce.com.")
                .define(CONSUMER_KEY, Type.PASSWORD, null, Importance.HIGH, "Connected app consumer key.")
                .define(CONSUMER_SECRET, Type.PASSWORD, null, Importance.HIGH, "Connected app consumer secret.")
                .define(USERNAME, Type.STRING, null, Importance.MEDIUM, "Username (jwt_bearer/password flows).")
                .define(PASSWORD, Type.PASSWORD, null, Importance.LOW, "Password (legacy password flow).")
                .define(PASSWORD_TOKEN, Type.PASSWORD, null, Importance.LOW,
                        "Security token appended to the password (legacy password flow).")
                .define(JWT_KEYSTORE_PATH, Type.STRING, null, Importance.MEDIUM,
                        "Path to the RS256 signing key: PEM (PKCS#8), JKS, or PKCS12.")
                .define(JWT_KEYSTORE_PASSWORD, Type.PASSWORD, null, Importance.MEDIUM, "Keystore password.")
                .define(JWT_AUDIENCE, Type.STRING, null, Importance.LOW,
                        "JWT aud claim; defaults to https://login.salesforce.com.")
                .define(API_VERSION, Type.STRING, "60.0", Importance.MEDIUM, "Salesforce API version.")
                .define(SOBJECTS, Type.LIST, "", Importance.HIGH,
                        "SObject API names to source (exact casing). Required unless "
                                + PLATFORM_EVENTS + " is set. Custom objects may be listed by API name "
                                + "(My_Object__c) or change event entity name (My_Object__); either way the "
                                + "connector subscribes to /data/My_Object__ChangeEvent and queries My_Object__c. "
                                + "The value as written names the Kafka topic and offset.")
                .define(PLATFORM_EVENTS, Type.LIST, "", Importance.HIGH,
                        "Platform event API names to stream over the Pub/Sub API (each ending in __e), "
                                + "one subscription per event. Each record carries every field of the event; "
                                + "records go to {prefix}.{EventName} with a null key.")
                .define(SOBJECTS_MAX, Type.INT, 5, ConfigDef.Range.atLeast(1), Importance.LOW,
                        "Maximum SObjects per connector instance (platform events are not counted).")
                .define(TOPIC_PREFIX, Type.STRING, ConfigDef.NO_DEFAULT_VALUE, Importance.HIGH,
                        "Kafka topics are {prefix}.{SObject} and {prefix}.{EventName}.")
                .define(SNAPSHOT_ENABLED, Type.BOOLEAN, true, Importance.MEDIUM,
                        "Run a historical Bulk 2.0 snapshot before the real-time mode.")
                .define(SNAPSHOT_SINCE, Type.STRING, null, Importance.MEDIUM,
                        "Snapshot lower bound on CreatedDate (ISO-8601 date or datetime). Default: all records.")
                .define(REALTIME_MODE, Type.STRING, "event_driven",
                        ConfigDef.ValidString.in("event_driven", "polling"), Importance.HIGH,
                        "Continuous ingestion mode after the snapshot.")
                .define(EVENT_START, Type.STRING, "latest",
                        ConfigDef.ValidString.in("latest", "all"), Importance.MEDIUM,
                        "Cold-start replay position for CDC (event_driven mode) and platform event "
                                + "streams: latest (new events only) or all (everything Salesforce retains, 72 hours).")
                .define(GAP_RECOVERY, Type.STRING, "resync",
                        ConfigDef.ValidString.in("resync", "latest", "fail"), Importance.MEDIUM,
                        "Behaviour on CDC gap/overflow events or when a stored replay position has expired. "
                                + "For platform events, which cannot be re-queried, resync resubscribes from the "
                                + "earliest retained event.")
                .define(GAP_RESYNC_BUFFER_MS, Type.LONG, 60_000L, Importance.LOW,
                        "Safety buffer subtracted from the watermark on gap resync.")
                .define(FULL_RECORD_ON_UPDATE, Type.BOOLEAN, false, Importance.LOW,
                        "Fetch the full post-image via REST on every UPDATE (one extra API call per update).")
                .define(EMIT_TOMBSTONE_ON_DELETE, Type.BOOLEAN, false, Importance.MEDIUM,
                        "Emit a tombstone (null value) record on DELETE in event_driven mode.")
                .define(INCLUDE_DELETED, Type.BOOLEAN, false, Importance.LOW,
                        "Polling mode: include soft-deleted records via queryAll.")
                .define(POLL_INTERVAL_MS, Type.INT, 30_000, ConfigDef.Range.atLeast(8_700), Importance.MEDIUM,
                        "Polling-mode interval in milliseconds.")
                .define(RESULT_MAX_ROWS, Type.INT, 1_000, ConfigDef.Range.atLeast(1), Importance.LOW,
                        "Maximum Bulk result rows fetched per request.")
                .define(SKIP_EPOCH_CONVERSION_FIELDS, Type.LIST, "", Importance.LOW,
                        "Date/datetime fields to keep as ISO-8601 strings instead of epoch millis.")
                .define(PLATFORM_EVENT_PRESERVE_REQUIRED, Type.BOOLEAN, false, Importance.LOW,
                        "Platform events: keep fields that the event's Avro schema declares as non-null "
                                + "(such as CreatedDate and CreatedById) required in the Connect value schema. "
                                + "Default false makes every field optional. Enabling it on an existing "
                                + "topic changes the registered schema and may fail Schema Registry "
                                + "compatibility checks.")
                .define(PLATFORM_EVENT_PRESERVE_NAMESPACE, Type.BOOLEAN, false, Importance.LOW,
                        "Platform events: name the Connect value schema with Salesforce's original Avro "
                                + "namespace (for example com.sforce.eventbus.Order_Shipped__e) instead of the "
                                + "bare event API name. Enabling it on an existing topic changes the "
                                + "registered schema name and may fail Schema Registry compatibility checks.")
                .define(RETRY_BUDGET_MS, Type.LONG, 30_000L, Importance.MEDIUM,
                        "Total time budget for retrying transient Salesforce failures.")
                .define(PUBSUB_BATCH_SIZE, Type.INT, 100, ConfigDef.Range.between(1, 100), Importance.LOW,
                        "Pub/Sub Subscribe flow-control batch size (num_requested).")
                .define(PUBSUB_ENDPOINT, Type.STRING, "api.pubsub.salesforce.com:443", Importance.LOW,
                        "Pub/Sub API endpoint host:port.")
                .define(PUBSUB_PLAINTEXT, Type.BOOLEAN, false, Importance.LOW,
                        "Use plaintext gRPC (testing only).")
                .define(TOKEN_ENDPOINT, Type.STRING, null, Importance.LOW,
                        "OAuth token endpoint override (testing only).")
                .define(HEARTBEAT_INTERVAL_MS, Type.LONG, 0L, ConfigDef.Range.atLeast(0), Importance.MEDIUM,
                        "How often, in milliseconds, to write a heartbeat record that stores the newest "
                                + "replay position of an idle CDC or platform event stream, so a restart "
                                + "resumes from it. Salesforce moves the position on while a quiet object "
                                + "receives nothing, and the position of its last event expires after 72 "
                                + "hours. 0 (the default) writes no heartbeat records; the task still follows "
                                + "the position in memory when it reconnects.")
                .define(HEARTBEAT_TOPIC, Type.STRING, "", Importance.LOW,
                        "Kafka topic for heartbeat records. Default: {prefix}.heartbeat.")
                .define(TASK_SOBJECTS, Type.LIST, "", Importance.LOW,
                        "Internal: SObjects assigned to this task.")
                .define(TASK_PLATFORM_EVENTS, Type.LIST, "", Importance.LOW,
                        "Internal: platform events assigned to this task.");
    }

    private void validateCombinations() {
        List<String> sobjects = getList(SOBJECTS);
        List<String> events = getList(PLATFORM_EVENTS);
        if (sobjects.isEmpty() && events.isEmpty()) {
            throw new ConfigException(SOBJECTS, sobjects,
                    "At least one SObject (" + SOBJECTS + ") or platform event (" + PLATFORM_EVENTS + ") is required");
        }
        if (sobjects.size() > getInt(SOBJECTS_MAX)) {
            throw new ConfigException(SOBJECTS, sobjects,
                    "More SObjects than " + SOBJECTS_MAX + "=" + getInt(SOBJECTS_MAX));
        }
        for (String sobject : sobjects) {
            if (PlatformEvents.isValidName(sobject)) {
                throw new ConfigException(SOBJECTS, sobject,
                        sobject + " is a platform event; list it in " + PLATFORM_EVENTS);
            }
        }
        for (String event : events) {
            if (!PlatformEvents.isValidName(event)) {
                throw new ConfigException(PLATFORM_EVENTS, event, PlatformEvents.NAME_RULE);
            }
        }
        rejectDuplicates(SOBJECTS, sobjects);
        rejectSameApiName(sobjects);
        rejectDuplicates(PLATFORM_EVENTS, events);
        if (heartbeatIntervalMs() > 0) {
            for (String name : java.util.stream.Stream.concat(sobjects.stream(), events.stream()).toList()) {
                if (topicFor(name).equals(heartbeatTopic())) {
                    throw new ConfigException(HEARTBEAT_TOPIC, heartbeatTopic(),
                            heartbeatTopic() + " is the data topic for " + name
                                    + "; heartbeat records need a topic of their own");
                }
            }
        }
        authConfig(); // validates flow-specific requirements
    }

    private static void rejectDuplicates(String key, List<String> names) {
        Set<String> seen = new HashSet<>();
        for (String name : names) {
            if (!seen.add(name)) {
                throw new ConfigException(key, name, "Listed more than once");
            }
        }
    }

    /** My_Object__ and My_Object__c are the same object; listing both would duplicate its stream. */
    private static void rejectSameApiName(List<String> sobjects) {
        Map<String, String> byApiName = new HashMap<>();
        for (String sobject : sobjects) {
            String previous = byApiName.putIfAbsent(SObjectNames.apiName(sobject), sobject);
            if (previous != null && !previous.equals(sobject)) {
                throw new ConfigException(SOBJECTS, sobject,
                        "Same SObject as " + previous + "; list it once");
            }
        }
    }

    public AuthConfig authConfig() {
        return AuthConfig.builder()
                .grantType(AuthConfig.GrantType.fromConfig(getString(AUTH_GRANT_TYPE)))
                .instanceUrl(getString(INSTANCE_URL))
                .consumerKey(password(CONSUMER_KEY))
                .consumerSecret(password(CONSUMER_SECRET))
                .username(getString(USERNAME))
                .password(password(PASSWORD))
                .securityToken(password(PASSWORD_TOKEN))
                .jwtKeyPath(getString(JWT_KEYSTORE_PATH))
                .jwtKeyPassword(password(JWT_KEYSTORE_PASSWORD))
                .jwtAudience(getString(JWT_AUDIENCE))
                .build();
    }

    private String password(String key) {
        Password value = getPassword(key);
        return value != null ? value.value() : null;
    }

    public List<String> sobjects() {
        return getList(SOBJECTS);
    }

    public List<String> platformEvents() {
        return getList(PLATFORM_EVENTS);
    }

    /** SObjects this task streams: its assignment, or every SObject when run without a connector. */
    public List<String> taskSobjects() {
        return assignedByConnector() ? getList(TASK_SOBJECTS) : sobjects();
    }

    /** Platform events this task streams: its assignment, or every event when run without a connector. */
    public List<String> taskPlatformEvents() {
        return assignedByConnector() ? getList(TASK_PLATFORM_EVENTS) : platformEvents();
    }

    // A task given only platform events has an empty SObject list, which must not mean "all".
    private boolean assignedByConnector() {
        return originals().containsKey(TASK_SOBJECTS) || originals().containsKey(TASK_PLATFORM_EVENTS);
    }

    public long heartbeatIntervalMs() {
        return getLong(HEARTBEAT_INTERVAL_MS);
    }

    public String heartbeatTopic() {
        String topic = getString(HEARTBEAT_TOPIC);
        return topic == null || topic.isBlank() ? getString(TOPIC_PREFIX) + ".heartbeat" : topic.trim();
    }

    public String topicFor(String sobject) {
        return getString(TOPIC_PREFIX) + "." + sobject;
    }

    public RealtimeMode realtimeMode() {
        return RealtimeMode.valueOf(getString(REALTIME_MODE).toUpperCase(Locale.ROOT));
    }

    public EventStart eventStart() {
        return EventStart.valueOf(getString(EVENT_START).toUpperCase(Locale.ROOT));
    }

    public GapRecovery gapRecovery() {
        return GapRecovery.valueOf(getString(GAP_RECOVERY).toUpperCase(Locale.ROOT));
    }

    public Set<String> skipEpochConversionFields() {
        return new HashSet<>(getList(SKIP_EPOCH_CONVERSION_FIELDS));
    }

    public boolean platformEventPreserveRequired() {
        return getBoolean(PLATFORM_EVENT_PRESERVE_REQUIRED);
    }

    public boolean platformEventPreserveNamespace() {
        return getBoolean(PLATFORM_EVENT_PRESERVE_NAMESPACE);
    }

    public String apiVersion() {
        return getString(API_VERSION);
    }
}
