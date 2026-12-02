package sh.oso.salesforce.source;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.connect.header.Header;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.Test;
import sh.oso.salesforce.pubsub.DecodedEvent;
import sh.oso.salesforce.schema.DescribeToConnect;
import sh.oso.salesforce.testing.TestSchemas;

import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * CDC records carry the ChangeEventHeader as {@code sf.*} record headers, including who committed
 * the change ({@code sf.commit.user}) and where it came from ({@code sf.change.origin}). Records
 * built without a change event (snapshot, polling, resync, gap recovery) carry no headers.
 */
class SourceRecordFactoryTest {

    final SourceRecordFactory factory = new SourceRecordFactory("Account", "salesforce.Account");
    final Schema schema = TestSchemas.accountChangeEventSchema();

    private SourceRecord changeEventRecord(GenericRecord payload) {
        GenericRecord header = (GenericRecord) payload.get("ChangeEventHeader");
        DecodedEvent event = new DecodedEvent("/data/AccountChangeEvent", "e1", "s1", payload, new byte[]{1});
        return factory.fromChangeEvent(event, header, "UPDATE", "001A", Map.of());
    }

    private static Object header(SourceRecord record, String name) {
        Header header = record.headers().lastWithName(name);
        assertThat(header).as("header %s", name).isNotNull();
        return header.value();
    }

    @Test
    void changeEventCarriesCommitUserAndChangeOrigin() {
        GenericRecord payload = TestSchemas.accountChangeEvent(schema, "UPDATE", "001A", 5000, "Acme");
        GenericRecord header = (GenericRecord) payload.get("ChangeEventHeader");
        header.put("commitUser", "005xx000002ABCDAAA");
        header.put("changeOrigin", "com/salesforce/api/rest/62.0;client=example-sync");

        SourceRecord record = changeEventRecord(payload);

        assertThat(header(record, "sf.commit.user")).isEqualTo("005xx000002ABCDAAA");
        assertThat(header(record, "sf.change.origin")).isEqualTo("com/salesforce/api/rest/62.0;client=example-sync");
        // Existing headers keep their names and order; the new ones are appended.
        assertThat(record.headers()).extracting(Header::key).containsExactly(
                "sf.change.type", "sf.entity", "sf.commit.timestamp", "sf.commit.number",
                "sf.transaction.key", "sf.changed.fields", "sf.nulled.fields",
                "sf.commit.user", "sf.change.origin");
    }

    @Test
    void emptyChangeOriginIsKeptAsIsLikeOtherStringHeaders() {
        GenericRecord payload = TestSchemas.accountChangeEvent(schema, "UPDATE", "001A", 5000, "Acme");
        GenericRecord header = (GenericRecord) payload.get("ChangeEventHeader");
        header.put("changeOrigin", "");
        header.put("transactionKey", "");

        SourceRecord record = changeEventRecord(payload);

        assertThat(header(record, "sf.change.origin")).isEqualTo(header(record, "sf.transaction.key")).isEqualTo("");
    }

    @Test
    void nullChangeOriginAndCommitUserBecomeNullHeadersLikeOtherStringHeaders() {
        GenericRecord payload = TestSchemas.accountChangeEvent(schema, "UPDATE", "001A", 5000, "Acme");
        GenericRecord header = (GenericRecord) payload.get("ChangeEventHeader");
        header.put("changeOrigin", null);
        header.put("commitUser", null);
        header.put("transactionKey", null);

        SourceRecord record = changeEventRecord(payload);

        assertThat(header(record, "sf.transaction.key")).isNull();
        assertThat(header(record, "sf.change.origin")).isNull();
        assertThat(header(record, "sf.commit.user")).isNull();
    }

    @Test
    void recordsWithoutAChangeEventCarryNoHeaders() throws Exception {
        org.apache.kafka.connect.data.Schema describeSchema = DescribeToConnect.toConnectSchema(
                new ObjectMapper().readTree(TestSchemas.accountDescribeJson()), Set.of());

        // Snapshot, polling, resync and GAP_* recovery all build records from a row.
        SourceRecord row = factory.fromBulkRow(describeSchema, Map.of("Id", "001A", "Name", "Acme"),
                "updated", Map.of());
        SourceRecord tombstone = factory.tombstone("001A", Map.of());

        assertThat(row.headers()).isEmpty();
        assertThat(tombstone.headers()).isEmpty();
    }
}
