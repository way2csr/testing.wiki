package com.aexp.crmd.couchbaseingest.batchwriter;

import java.lang.reflect.Array;
import java.time.Duration;
import java.util.*;
import java.util.stream.Collectors;

import com.aexp.crmd.couchbaseingest.utils.VaultReader;
import com.aexp.crmd.couchbaseingest.utils.JsonDocument;
import com.couchbase.client.core.env.IoConfig;
import com.couchbase.client.core.env.TimeoutConfig;
import com.couchbase.client.core.retry.BestEffortRetryStrategy;
import com.couchbase.client.java.ClusterOptions;
import com.couchbase.client.java.ReactiveCollection;
import com.couchbase.client.java.env.ClusterEnvironment;
import com.couchbase.client.java.kv.GetResult;
import com.couchbase.client.java.kv.MutationResult;
import org.reactivestreams.Subscriber;
import org.reactivestreams.Subscription;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.ExitStatus;
import org.springframework.batch.core.StepExecution;
import org.springframework.batch.core.StepExecutionListener;
import org.springframework.batch.item.ItemWriter;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;


import com.couchbase.client.java.Bucket;
import com.couchbase.client.java.Cluster;
import com.ulisesbocchio.jasyptspringboot.EncryptablePropertyResolver;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 *
 * @author csekhark
 *
 *         This class is to write into CRMD bucket
 */

@Component
public class CrmdBatchWriter implements ItemWriter<JsonDocument>, StepExecutionListener {

    private static Logger logger = LoggerFactory.getLogger(CrmdBatchWriter.class);

    private Bucket bucket;

    private Bucket failoverBucket;

    private Cluster cluster = null;

    private Cluster failoverCluster = null;

    private boolean isFailoverEnabled = false;

    private boolean isFailedOver = false;

    private String bucketName;
    private String clusterName;
    private String clusterPassword;
    private String failoverClusterName;
    private String failoverClusterPassword;

    private StepExecution stepExecution;

    private List<String> rejectedUpdates = new ArrayList<>();

    private VaultReader vaultReader;

    /*@Autowired
        public CrmdBatchWriter(@Value("#{'${primary.couchBaseNodesList}'.split(',')}") List<String> couchBaseNodesList,
                @Value("${primary.clusterName}") String clusterName, @Value("${primary.clusterPassword}") String clusterPassword,@Value("${failoverEnabled}") boolean isFailoverEnabled,
                @Value("#{'${failover.couchBaseNodesList}'.split(',')}") List<String> failoverCouchBaseNodesList,
                @Value("${failover.clusterName}") String failoverClusterName, @Value("${failover.clusterPassword}") String failoverClusterPassword,
                @Value("${crmdBucketName}") String bucketName,EncryptablePropertyResolver encryptablePropertyResolver ) {
    */

    @Autowired
    public CrmdBatchWriter(@Value("#{'${primary.couchBaseNodesList}'.split(',')}") List<String> couchBaseNodesList,
                           @Value("${primary.clusterName}") String clusterName,@Value("${failoverEnabled}") boolean isFailoverEnabled,
                           @Value("#{'${failover.couchBaseNodesList}'.split(',')}") List<String> failoverCouchBaseNodesList,
                           @Value("${failover.clusterName}") String failoverClusterName,
                           @Value("${crmdBucketName}") String bucketName,VaultReader vaultReader) {
        this.vaultReader = vaultReader;
        this.bucketName = bucketName;
        this.clusterName = clusterName;
        this.clusterPassword = vaultReader.getClusterPassword();
        this.failoverClusterName = failoverClusterName;
        this.failoverClusterPassword = vaultReader.getFailoverClusterPassword();
        logger.info("<<<<<<<<<<<<<<<failoverClusterPassword >>>>>>>>>>> "+this.failoverClusterPassword);
        logger.info("PrimaryNodesList "+ couchBaseNodesList.get(0));
        logger.info("failoverCouchBaseNodesList "+failoverCouchBaseNodesList);
        logger.info("bucketName:: "+bucketName);
        logger.info("clusterName: "+clusterName);
        logger.info("PrimaryClusterPwd: "+clusterPassword);
        logger.info("failoverClusterName :: "+failoverClusterName);
        logger.info("couchBaseNodesList.get(0) :7: "+couchBaseNodesList.get(0));

        //Need to re-visit if we need to pass in custom ClusterEnv or use the default one.
        ClusterEnvironment env = ClusterEnvironment.builder()
                .timeoutConfig(TimeoutConfig.builder().connectTimeout(Duration.ofMillis(1000000)).queryTimeout(Duration.ofMillis(2000000)))
                .build();
        env = ClusterEnvironment.builder().
                timeoutConfig(TimeoutConfig.
                        queryTimeout(Duration.ofMillis(300000)).
                        kvTimeout(Duration.ofMillis(300000)).
                        connectTimeout(Duration.ofMillis(60000)).
                        disconnectTimeout(Duration.ofMillis(60000)).
                        viewTimeout(Duration.ofMillis(30000))).build();

        Cluster cluster = Cluster.connect(couchBaseNodesList.get(0), ClusterOptions.clusterOptions(this.clusterName, this.clusterPassword).environment(env));
        cluster.waitUntilReady(Duration.ofMillis(100000));

        Bucket bucket = cluster.bucket(this.bucketName);
        this.bucket=bucket;
        bucket.waitUntilReady(Duration.ofSeconds(10));
        logger.info("Connected to primary cluster");

        /**if (isFailoverEnabled) {
            failoverCluster = Cluster.connect(failoverCouchBaseNodesList.get(0), ClusterOptions.clusterOptions(failoverClusterName, failoverClusterPassword.trim()).environment(env));
            failoverCluster.waitUntilReady(Duration.ofMillis(100000));
            failoverBucket = cluster.bucket(bucketName);


        }**/



    }

    /**
     * couch base bulk inserting method using reactive
     */
    @Override
    public void write(List<? extends JsonDocument> docList) throws Exception {


		/*if(!bucket.isClosed()) {
			isFailedOver = false;
		}
		*/
        if(bucket!=null) {
            isFailedOver = false;
        }
        if(isFailoverEnabled && isFailedOver) {
            write(docList, false);
        } else {
            write(docList, true);
        }
    }

    private void write(List<? extends JsonDocument> docList, boolean isPrimary) {
        String primaryFailover = isPrimary? "primary" : "failover";
		/*if(!isPrimary) {
			String merIds = docList.stream().map(d->d.content().getString("merId")).collect(Collectors.joining(","));
			logger.info("Updating following merchants in failover cluster: "+ merIds);
		}
		Observable.from(docList).flatMap(getExistingDocument(isPrimary)).flatMap(m -> updateDocument(m, isPrimary)).last().toBlocking()
			.subscribe(subscribeChunkCompletion(docList,isPrimary));*/
        if(!isPrimary) {
            String merIds = docList.stream().map(d->d.getContent().getString("merId")).collect(Collectors.joining(","));
            logger.info("Updating following merchants in failover cluster: "+ merIds);
        }


        logger.info("bucket :: "+bucket);

        /**
         * BlockLast might not be required. Need to check once with and without if the behavior is same
         * Do On Complete should be called after the whole chunk is executed and not for each item on the list
         * Check for the error scenario (if it is getting executed in Failover)
         */

        Flux.fromIterable(docList).

                filter(e-> {

                    logger.info(" build :: 1 return value ::: "+(e.getId().length()<=10 )+"  doc key :: "+e.getId()+"-- data :: "+e.getContent());
                    return e.getId().length()<=10;
                })
                .map(m-> {
                    logger.info("after filter :: "+m.getId());
                    return m;
                })

                .flatMap(m-> getExistingDocument(m, isPrimary))
                .flatMap(m -> updateDocument(m, isPrimary))
                .doOnError(throwable -> {
                    logger.error("an error occured on " + primaryFailover + " cluster while processing chunk: "
                            + docList.stream().map(JsonDocument::getId).collect(Collectors.joining(","))
                            + " ,errorMessage: " + throwable.getMessage());

                    if (isPrimary && isFailoverEnabled) {
                        isFailedOver = true;
                        write(docList, false);}
                    else {
                        throw new RuntimeException(throwable.getMessage());
                    }
                })
                .doOnComplete(()-> logger.debug("Batch chunk execution is completed on " + primaryFailover + " cluster"))
                .blockLast();


    }

    private Subscriber<JsonDocument> subscribeChunkCompletion(List<? extends JsonDocument> docList, boolean isPrimary) {
        String primaryFailover = isPrimary? "primary" : "failover";
        return new Subscriber<JsonDocument>() {
            @Override
            public void onSubscribe(Subscription subscription) {

            }

            @Override
            public void onNext(JsonDocument jsonDocument) {

            }

            @Override
            public void onError(Throwable throwable) {

                logger.error("an error occured on " + primaryFailover + " cluster while processing chunk: "
                        + docList.stream().map(JsonDocument::getId).collect(Collectors.joining(","))
                        + " ,errorMessage: " + throwable.getMessage());

                if (isPrimary && isFailoverEnabled) {
                    isFailedOver = true;
                    write(docList, false);


/* TODO:Should we let failover cluster to be used till the end?
					cluster.authenticate(clusterName,clusterPassword);
					bucket = cluster.openBucket(bucketName);
					if(!bucket.isClosed()) {
						isFailedOver = false;
					}*/

                } else {
                    throw new RuntimeException(throwable.getMessage());
                }
            }

            @Override
            public void onComplete() {
                logger.debug("Batch chunk execution is completed on " + primaryFailover + " cluster");

            }
        };
    }

    private Mono<Map<JsonDocument, JsonDocument>> getExistingDocument(JsonDocument doc, boolean isPrimary) {

    logger.info("getExistingDocument method start :: "+doc.getId());

        Bucket bucket = isPrimary? this.bucket : failoverBucket;
        String primaryFailover = isPrimary? "primary" : "failover";
        
       if( bucket.defaultCollection().reactive().exists(doc.getId()).block().exists())
       {


           return bucket.defaultCollection().reactive().get(doc.getId())

                   .onErrorResume( e-> {
                       logger.error("Exception occurred while getting document from " + primaryFailover + " cluster, id: " + doc.getId() + " ,errorMessage: " + e.getMessage());
                       Map<JsonDocument, JsonDocument> mm = new HashMap<>();
                       mm.put(doc,null);
                       return Mono.empty();}).defaultIfEmpty(null)
                   .map(existingJsonDocument -> {

                       logger.info("inside Map : existingJsonDocument :"+existingJsonDocument);
                       Map<JsonDocument, JsonDocument> mm = new HashMap<>();
                       mm.put(doc, new JsonDocument(doc.getId(),existingJsonDocument.contentAsObject()));
                       logger.info("inside Map : mm :"+mm);
                       return mm;});
       }else
       {
           Map<JsonDocument, JsonDocument> mm = new HashMap<>();
           mm.put(doc, null);
           logger.info("Data inserted for new merchant: mm :"+mm);
           return Mono.just(mm);
       }

/*


        return bucket.defaultCollection().reactive().get(doc.getId())
                .onErrorResume( e-> {
                    logger.error("Exception occured while getting document from " + primaryFailover + " cluster, id: " + doc.getId() + " ,errorMessage: " + e.getMessage());
                    Map<JsonDocument, JsonDocument> mm = new HashMap<>();
                    mm.put(doc, new JsonDocument(doc.getId(),null));
                    //return Mono.just(mm);
                    //return Mono.from(mm);
                    return Mono.just(mm);
                    GetResult
                    //return (Mono<? extends GetResult>) mm;
                })
                .map(existingJsonDocument -> {
                    logger.info("inside Map : existingJsonDocument :"+existingJsonDocument);
                    Map<JsonDocument, JsonDocument> mm = new HashMap<>();
                    mm.put(doc, new JsonDocument(doc.getId(),existingJsonDocument.contentAsObject()));
                    logger.info("inside Map : mm :"+mm);
                    return mm;});
*/

    }

    private Mono<? extends MutationResult> updateDocument(Map<JsonDocument,JsonDocument> m,boolean isPrimary) {
        try {
            logger.info("updateDocument() :m: "+m);
            Bucket bucket = isPrimary ? this.bucket : failoverBucket;
            logger.info("bucket"+bucket);
            JsonDocument document = (JsonDocument)m.keySet().toArray()[0];
            logger.info("document :: "+document);
            JsonDocument existingJsonDocument = (JsonDocument)m.values().toArray()[0];
            logger.info("existingJsonDocument :: "+existingJsonDocument);
            logger.info("before if "+(document != null));
            if(document != null) {
                logger.info("document.getContent().getString(\"lastUpdatedTimestamp\") != null"+(document.getContent().getString("lastUpdatedTimestamp") != null));
                if(document.getContent().getString("lastUpdatedTimestamp") != null) {
                    logger.info("existingJsonDocument != null ::"+(existingJsonDocument != null));
                    if(existingJsonDocument != null) {
                        logger.info("existingJsonDocument.getContent().getString(\"lastUpdatedTimestamp\")"+(existingJsonDocument.getContent().getString("lastUpdatedTimestamp")));
                        logger.info("existingJsonDocument.getContent().getString(\"lastUpdatedTimestamp\")"+(existingJsonDocument.getContent().getString("lastUpdatedTimestamp")));
                        long existingDocTimestamp =  existingJsonDocument.getContent().getString("lastUpdatedTimestamp") != null ?
                                Long.valueOf(existingJsonDocument.getContent().getString("lastUpdatedTimestamp")):0;
                        logger.info("<<< :: existingDocTimestamp"+existingDocTimestamp);
                        logger.info("(Long.valueOf(document.getContent().getString(\"lastUpdatedTimestamp\"))+"+(Long.valueOf(document.getContent().getString("lastUpdatedTimestamp"))));
                        long batchDocTimestamp = Long.valueOf(document.getContent().getString("lastUpdatedTimestamp"));
                        logger.info("batchDocTimestamp :"+batchDocTimestamp);
                        logger.info("batchDocTimestamp >= existingDocTimestamp"+(batchDocTimestamp >= existingDocTimestamp));
                        if(batchDocTimestamp >= existingDocTimestamp) {
                            logger.info("before return");
                            return replaceDocument(bucket, document, existingJsonDocument);
                        }
                        logger.info(""+(!stepExecution.getExecutionContext().containsKey("rejectedUpdateCount")));
                        if(!stepExecution.getExecutionContext().containsKey("rejectedUpdateCount")) {
                            stepExecution.getExecutionContext().putLong("rejectedUpdateCount", 0);
                            stepExecution.getExecutionContext().put("rejectedUpdateIds", new ArrayList<String>());
                        }
                        logger.info("stepExecution.getExecutionContext().get(\"rejectedUpdateCount\") != null"+(stepExecution.getExecutionContext().get("rejectedUpdateCount") != null));
                        if(stepExecution.getExecutionContext().get("rejectedUpdateCount") != null) {
                            long rejectedUpdateCount = stepExecution.getExecutionContext().getLong("rejectedUpdateCount");
                            List<String> rejectedUpdateIds = (List<String>)stepExecution.getExecutionContext().get("rejectedUpdateIds");
                            rejectedUpdateIds.add(document.getId());
                            stepExecution.getExecutionContext().put("rejectedUpdateCount", rejectedUpdateCount + 1);
                            stepExecution.getExecutionContext().put("rejectedUpdateIds", rejectedUpdateIds);
                        }else {
                            logger.info("in else block");
                            stepExecution.getExecutionContext().putLong("rejectedUpdateCount", 0);
                            stepExecution.getExecutionContext().put("rejectedUpdateIds", new ArrayList<String>());
                        }
                        logger.info("before return empty");
						return Mono.justOrEmpty(null);// Need to double check.
                    }else {
                        logger.info("before return form upsertDocument "+bucket+"--doc"+document);
                        return upsertDocument(bucket, document);
                    }
                }
            }
            logger.info("efore");
            return Mono.error(new RuntimeException("Error while updating document: "+ document.getId()));
        }catch (Throwable e) {
            return Mono.error(e);
        }
    }
/*

	private Observable<? extends JsonDocument> updateDocument(Map<JsonDocument,JsonDocument> m,boolean isPrimary) {
		try {
			Bucket bucket = isPrimary ? this.bucket : failoverBucket;
			JsonDocument document = (JsonDocument)m.keySet().toArray()[0];
			JsonDocument existingJsonDocument = (JsonDocument)m.values().toArray()[0];
			if(document != null) {
				if(document.content().getString("lastUpdatedTimestamp") != null) {
					if(existingJsonDocument != null) {
						long existingDocTimestamp =  existingJsonDocument.content().getString("lastUpdatedTimestamp") != null ?
								Long.valueOf(existingJsonDocument.content().getString("lastUpdatedTimestamp")):0;
						long batchDocTimestamp = Long.valueOf(document.content().getString("lastUpdatedTimestamp"));

						if(batchDocTimestamp >= existingDocTimestamp) {
							return replaceDocument(bucket, document, existingJsonDocument);
						}
						if(!stepExecution.getExecutionContext().containsKey("rejectedUpdateCount")) {
							stepExecution.getExecutionContext().putLong("rejectedUpdateCount", 0);
							stepExecution.getExecutionContext().put("rejectedUpdateIds", new ArrayList<String>());
						}
						if(stepExecution.getExecutionContext().get("rejectedUpdateCount") != null) {
							long rejectedUpdateCount = stepExecution.getExecutionContext().getLong("rejectedUpdateCount");
							List<String> rejectedUpdateIds = (List<String>)stepExecution.getExecutionContext().get("rejectedUpdateIds");
							rejectedUpdateIds.add(document.id());
							stepExecution.getExecutionContext().put("rejectedUpdateCount", rejectedUpdateCount + 1);
							stepExecution.getExecutionContext().put("rejectedUpdateIds", rejectedUpdateIds);
						}else {
							stepExecution.getExecutionContext().putLong("rejectedUpdateCount", 0);
							stepExecution.getExecutionContext().put("rejectedUpdateIds", new ArrayList<String>());
						}

						return Observable.just(document);
					}else {
						return upsertDocument(bucket, document);
					}
				}
			}
			return Observable.error(new RuntimeException("Error while updating document: "+ document.id()));
		}catch (Throwable e) {
			return Observable.error(e);
		}
	}
*/

    private Mono<MutationResult> upsertDocument(Bucket bucket, JsonDocument document) {

        ReactiveCollection destCollection = bucket
                .defaultCollection()
                .reactive();

        return Mono.from(destCollection.upsert(document.getId(), document.getContent()));
    }
	/*private Mono<? extends JsonDocument> upsertDocument(Bucket bucket, JsonDocument document) {
		return bucket.async().upsert(document).retryWhen(RetryBuilder.anyOf(BackpressureException.class)
				.delay(Delay.exponential(TimeUnit.MICROSECONDS, 100)).max(10).build())
				.retryWhen(anyOf(TemporaryFailureException.class, RequestCancelledException.class)
		                .max(3)
		                .delay(Delay.fixed(100, TimeUnit.MILLISECONDS)).build());
	}*/

    private Mono<? extends MutationResult> replaceDocument(Bucket bucket, JsonDocument document,
                                                           JsonDocument existingJsonDocument) {
        logger.info("replaceDocument method:: "+bucket+"jsonDocument"+document+"existingJsonDocument:: "+existingJsonDocument);
        JsonDocument newDocument;
        newDocument = new JsonDocument(document.getId(), existingJsonDocument.getContent());
        return bucket.defaultCollection().reactive().replace(document.getId(), newDocument)
                .doOnError(throwable -> {
                    logger.error("an error occured " + throwable.getMessage());
                });

    }
/*
								.
				bucket.async().replace(newDocument).retryWhen(RetryBuilder.anyOf(BackpressureException.class)
				.delay(Delay.exponential(TimeUnit.MICROSECONDS, 100)).max(10).build())
				.retryWhen(anyOf(TemporaryFailureException.class, RequestCancelledException.class)
		                .max(3)
		                .delay(Delay.fixed(100, TimeUnit.MILLISECONDS)).build());*/


    @Override
    public void beforeStep(StepExecution stepExecution) {
        this.stepExecution = stepExecution;

    }

    @Override
    public ExitStatus afterStep(StepExecution stepExecution) {
        return stepExecution.getExitStatus();
    }


    public VaultReader getVaultReader() {
        return vaultReader;
    }
@Autowired
    public void setVaultReader(VaultReader vaultReader) {
        this.vaultReader = vaultReader;
    }
}






--------
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.batch.core.ExitStatus;
import org.springframework.batch.core.JobExecution;
import org.springframework.batch.core.StepExecution;
import org.springframework.batch.item.ExecutionContext;

import com.aexp.crmd.couchbaseingest.batchwriter.CrmdBatchWriter;
import com.aexp.crmd.couchbaseingest.utils.JsonDocument;
import com.aexp.crmd.couchbaseingest.utils.VaultReader;
import com.couchbase.client.java.Bucket;
import com.couchbase.client.java.Cluster;
import com.couchbase.client.java.ClusterOptions;
import com.couchbase.client.java.ReactiveCollection;
import com.couchbase.client.java.env.ClusterEnvironment;
import com.couchbase.client.java.kv.GetResult;
import com.couchbase.client.java.kv.MutationResult;

import reactor.core.publisher.Mono;

public class CrmdBatchWriterTest {

    @Mock
    private Bucket bucket;
    
    @Mock
    private Cluster cluster;

    @Mock
    private ReactiveCollection reactiveCollection;

    @Mock
    private GetResult getResult;

    @Mock
    private MutationResult mutationResult;

    @Mock
    private JsonDocument jsonDocument;

    @Mock
    private VaultReader vaultReader;

    @InjectMocks
    private CrmdBatchWriter crmdBatchWriter;

    private List<JsonDocument> documents;

    private List<String> couchBaseNodesList;
    private String clusterName;
    private String clusterPassword;
    private String failoverClusterName;
    private String failoverClusterPassword;
    private String bucketName;

    @BeforeEach
    public void setup() {
        MockitoAnnotations.initMocks(this);

        couchBaseNodesList = new ArrayList<>(Arrays.asList("localhost"));
        clusterName = "testCluster";
        clusterPassword = "testPassword";
        failoverClusterName = "testFailoverCluster";
        failoverClusterPassword = "testFailoverPassword";
        bucketName = "testBucket";

        documents = new ArrayList<>();
        documents.add(jsonDocument);

        when(vaultReader.getClusterPassword()).thenReturn(clusterPassword);
        when(vaultReader.getFailoverClusterPassword()).thenReturn(failoverClusterPassword);

        ClusterEnvironment env = ClusterEnvironment.builder()
                .timeoutConfig(TimeoutConfig.builder().connectTimeout(Duration.ofMillis(1000000)).queryTimeout(Duration.ofMillis(2000000)))
                .build();
        env = ClusterEnvironment.builder().
                timeoutConfig(TimeoutConfig.
                        queryTimeout(Duration.ofMillis(300000)).
                        kvTimeout(Duration.ofMillis(300000)).
                        connectTimeout(Duration.ofMillis(60000)).
                        disconnectTimeout(Duration.ofMillis(60000)).
                        viewTimeout(Duration.ofMillis(30000))).build();

        Cluster cluster = Cluster.connect(couchBaseNodesList.get(0), ClusterOptions.clusterOptions(clusterName, clusterPassword).environment(env));
        cluster.waitUntilReady(Duration.ofMillis(100000));
        Bucket bucket = cluster.bucket(bucketName);
        this.bucket = bucket;
        bucket.waitUntilReady(Duration.ofSeconds(10));
        crmdBatchWriter = new CrmdBatchWriter(couchBaseNodesList, clusterName, false, Arrays.asList("localhost"), failoverClusterName, bucketName, vaultReader);
    }

    @Test
    public void testWrite() throws Exception {
        when(bucket.reactive()).

