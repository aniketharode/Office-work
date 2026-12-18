package com.example.beam.application;

import com.example.beam.domain.Block;
import com.example.beam.domain.BlockAttribute;
import com.example.beam.domain.Cluster;
import com.example.beam.domain.DataIdentification;
import com.example.beam.domain.DataIdentificationColumns;
import com.example.beam.domain.Dataset;
import com.example.beam.domain.DatasetIdentityKey;
import com.example.beam.domain.EodDsBooksFeed;
import com.example.beam.domain.FeedDataset;
import com.example.beam.domain.Location;
import com.example.beam.domain.Partition;
import com.example.beam.domain.PublisherGateway;
import com.example.beam.domain.QueryOptimisationParams;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.values.PCollection;
import org.junit.Rule;
import org.junit.Test;

import java.net.URL;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertThrows;

/**
 * Exercises the same read (FileIO) + parse (Jackson) logic that the PALACE_PNL_BOOKS
 * pipeline composes, against a local copy of the real feed file
 * (src/test/resources/dm_pnl.json), so it runs without any GCS credentials or
 * network access.
 */
public class ReadDmPnlFromGcsTest {

    @Rule
    public final TestPipeline pipeline = TestPipeline.create();

    @Test
    public void readsAndParsesDmPnlFeedFromFile() {
        URL resource = getClass().getClassLoader().getResource("dm_pnl.json");
        assert resource != null : "test resource dm_pnl.json not found on classpath";

        PCollection<EodDsBooksFeed> feeds = pipeline.apply(new ReadDmPnlFromGcs(resource.toString()));

        PAssert.that(feeds).containsInAnyOrder(expectedFeed());

        pipeline.run().waitUntilFinish();
    }

    @Test
    public void throwsWhenFeedFileContainsMalformedJson() {
        URL resource = getClass().getClassLoader().getResource("malformed_dm_pnl.json");
        assert resource != null : "test resource malformed_dm_pnl.json not found on classpath";

        pipeline.apply(new ReadDmPnlFromGcs(resource.toString()));

        Pipeline.PipelineExecutionException exception = assertThrows(
                Pipeline.PipelineExecutionException.class,
                () -> pipeline.run().waitUntilFinish());
        assert exception.getCause() != null
                && exception.getCause().getClass().getSimpleName().contains("Json")
                : "expected a Jackson JSON parsing failure, got: " + exception.getCause();
    }

    @Test
    public void throwsWhenNoFileMatchesThePattern() throws Exception {
        java.nio.file.Path emptyDir = java.nio.file.Files.createTempDirectory("dm-pnl-empty");
        String noMatchPattern = emptyDir.toString() + java.io.File.separator + "does-not-exist-*.json";

        pipeline.apply(new ReadDmPnlFromGcs(noMatchPattern));

        Pipeline.PipelineExecutionException exception = assertThrows(
                Pipeline.PipelineExecutionException.class,
                () -> pipeline.run().waitUntilFinish());
        assert exception.getCause() instanceof java.io.FileNotFoundException
                : "expected a FileNotFoundException for an empty file match, got: " + exception.getCause();
    }

    private static EodDsBooksFeed expectedFeed() {
        DatasetIdentityKey datasetIdentityKey = new DatasetIdentityKey(
                "2026-09-30",
                "2026-09-30",
                "palace-pal-global-pnl-balancesheet-db-eod-v1");

        PublisherGateway publisherGateway = new PublisherGateway(
                null,
                "palace_gcp-uk-bq-publisher_balancesheet_all_v3",
                "https://uat.api.cco.intranet.db.com/publishergateway/palace/palace_gcp-uk-bq-publisher_balancesheet_all_v3%22",
                "palace",
                "palace_gcp-uk-bq-publisher_balancesheet_all_v3",
                "/gateway/gcp-uk-bq-publisher",
                "tabular",
                null,
                "LIVE");

        DataIdentification dataIdentification = new DataIdentification(
                new DataIdentificationColumns("snapshotContext", "NA", null),
                new QueryOptimisationParams(
                        List.of(new Partition("0", "snapshotContext", "2026-09-30")),
                        List.of(new Cluster("0", "blockId", "c0c61fbf-a3a9-4046-8ae1-6258d27c09c2"))));

        Location location = new Location(
                "https://uat.api.cco.intranet.db.com:443/dataset/palace/pal/pal.global/pal.pnl-balancesheet/snapshot/db.eod/v1/UNREADABLE_URI_SUFFIX/1%22",
                "https://uat.api.cco.intranet.db.com:443/dataset/palace/pal/pal.global/pal.pnl-balancesheet/snapshot/db.eod/v1/UNREADABLE_URI_SUFFIX/1%22",
                "gcp-uk-bq-publisher",
                "pnl_datasourcing.pnl_balancesheet_intermediate_output",
                Map.of("grc_txc_non_period_calc", "UNREADABLE_CHECKSUM"),
                null,
                "https://uat.api.cco.intranet.db.com:443/datavenue/pub/gcp-uk",
                "na",
                "bq",
                "non-relational",
                "db-dev-90hk-mp-palace-acc",
                dataIdentification);

        List<BlockAttribute> bookIdAttribute = List.of(new BlockAttribute("db", "bookId", List.of("2045162")));

        Block block = new Block(
                "https://uat.api.cco.intranet.db.com:443/dataset/palace/pal/pal.global/pal.pnl-balancesheet/snapshot/db.eod/v1/UNREADABLE_URI_SUFFIX",
                "40b6d098-757e-40d9-b5ef-16c348bc54eb",
                1,
                List.of(location),
                bookIdAttribute,
                null,
                "full");

        Dataset dataset = new Dataset(
                datasetIdentityKey,
                List.of(publisherGateway),
                List.of(block),
                bookIdAttribute,
                "2026-11-09T11:00:00.000Z",
                "8c8298e8-d301-4ea1-904e-d02110499593");

        FeedDataset feedDataset = new FeedDataset(
                "0S9KQ9E1GVN01",
                "2026-09-30",
                "2026-09-30",
                dataset,
                "palace-pal-global-pnl-balancesheet-db-eod-v1",
                "NEW",
                "0100");

        return new EodDsBooksFeed(
                "0S9KM52GWVMZC",
                "PALACE_PNL_BOOKS",
                "0100",
                List.of(feedDataset));
    }
}
