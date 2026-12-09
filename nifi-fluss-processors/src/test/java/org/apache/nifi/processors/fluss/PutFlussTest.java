package org.apache.nifi.processors.fluss;

import org.apache.nifi.json.JsonTreeReader;
import org.apache.nifi.util.MockFlowFile;
import org.apache.nifi.util.TestRunner;
import org.apache.nifi.util.TestRunners;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class PutFlussTest {

    @Test
    void testPutFlussUpsertJsonRecords() throws Exception {
        final TestRunner runner = TestRunners.newTestRunner(PutFluss.class);

        // 1. Register and enable NiFi's JsonTreeReader controller service
        final JsonTreeReader jsonReader = new JsonTreeReader();
        runner.addControllerService("json-reader", jsonReader);
        runner.enableControllerService(jsonReader);

        // 2. Configure PutFluss properties pointing to your Linux 9 VM
        runner.setProperty(PutFluss.BOOTSTRAP_SERVERS, "node1.linux9-gtorres.coelab.cloudera.com:9123");
        runner.setProperty(PutFluss.DATABASE_NAME, "fluss");
        runner.setProperty(PutFluss.TABLE_NAME, "pk_table");
        runner.setProperty(PutFluss.RECORD_READER, "json-reader");

        // 3. Enqueue a FlowFile with 2 JSON records matching pk_table's schema
        final String jsonPayload = """
                [
                  {"shop_id": 10, "user_id": 5001, "num_orders": 3, "total_amount": 150},
                  {"shop_id": 10, "user_id": 5002, "num_orders": 7, "total_amount": 420}
                ]
                """;
        runner.enqueue(jsonPayload);

        // 4. Trigger the processor (runs @OnScheduled -> onTrigger -> @OnStopped)
        runner.run(1);

        // 5. Verify routing and attributes
        runner.assertAllFlowFilesTransferred(PutFluss.REL_SUCCESS, 1);
        final List<MockFlowFile> successFiles = runner.getFlowFilesForRelationship(PutFluss.REL_SUCCESS);
        final MockFlowFile out = successFiles.getFirst();

        out.assertAttributeEquals("fluss.record.count", "2");
        out.assertAttributeEquals("fluss.table", "fluss.pk_table");
        assertEquals("2", out.getAttribute("fluss.record.count"));
    }
}
