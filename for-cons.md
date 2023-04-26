import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;

import java.util.ArrayList;
import java.util.List;

import org.junit.Before;
import org.junit.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.batch.core.ExitStatus;
import org.springframework.batch.core.StepExecution;
import org.springframework.batch.item.ItemWriter;

import com.aexp.crmd.couchbaseingest.batchwriter.CrmdBatchWriter;
import com.aexp.crmd.couchbaseingest.utils.JsonDocument;
import com.aexp.crmd.couchbaseingest.utils.VaultReader;
import com.couchbase.client.java.Bucket;
import com.couchbase.client.java.Cluster;
import com.couchbase.client.java.ClusterOptions;

public class CrmdBatchWriterTest {

    @Mock
    private VaultReader mockVaultReader;

    @Mock
    private Bucket mockBucket;

    @Mock
    private Cluster mockCluster;

    private CrmdBatchWriter writer;

    @Before
    public void setUp() {
        MockitoAnnotations.initMocks(this);
        writer = new CrmdBatchWriter(getMockCouchBaseNodesList(), "clusterName", false,
                getMockCouchBaseNodesList(), "failoverClusterName", "crmdBucketName", mockVaultReader);
        writer.setCluster(mockCluster);
        writer.setBucket(mockBucket);
    }

    @Test
    public void testWrite() throws Exception {
        List<JsonDocument> documents = new ArrayList<>();
        documents.add(new JsonDocument());
        documents.add(new JsonDocument());
        writer.write(documents);
        assertNotNull(writer.getBucket());
        assertEquals(2, writer.getRejectedUpdates().size());
    }

    @Test
    public void testBeforeStep() throws Exception {
        StepExecution mockStepExecution = new StepExecution("testStep", null);
        writer.beforeStep(mockStepExecution);
        assertNotNull(writer.getStepExecution());
    }

    @Test
    public void testAfterStep() throws Exception {
        StepExecution mockStepExecution = new StepExecution("testStep", null);
        writer.beforeStep(mockStepExecution);
        writer.afterStep(mockStepExecution);
        assertEquals(ExitStatus.COMPLETED, mockStepExecution.getExitStatus());
    }

    private List<String> getMockCouchBaseNodesList() {
        List<String> couchBaseNodesList = new ArrayList<>();
        couchBaseNodesList.add("localhost");
        return couchBaseNodesList;
    }
}
