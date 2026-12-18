package com.example.beam.application;

import com.example.beam.domain.Block;
import com.example.beam.domain.BlockAttribute;
import com.example.beam.domain.Dataset;
import com.example.beam.domain.DatasetIdentityKey;
import com.example.beam.domain.EodDsBooksFeed;
import com.example.beam.domain.FeedDataset;
import com.example.beam.domain.Location;
import com.example.beam.domain.PublisherGateway;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.values.PCollection;
import org.junit.Rule;
import org.junit.Test;

import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertThrows;

/**
 * Exercises the same read (FileIO) + parse (Jackson) logic that
 * EodDsBooksPipeline composes, against a local copy of the real feed file
 * (src/test/resources/reconstructed_eod_ds_books.json), so it runs without
 * any GCS credentials or network access.
 */
public class ReadEodDsBooksFromGcsTest {

    @Rule
    public final TestPipeline pipeline = TestPipeline.create();

    @Test
    public void readsAndParsesEodDsBooksFeedFromFile() {
        URL resource = getClass().getClassLoader().getResource("reconstructed_eod_ds_books.json");
        assert resource != null : "test resource reconstructed_eod_ds_books.json not found on classpath";

        PCollection<EodDsBooksFeed> feeds = pipeline.apply(new ReadEodDsBooksFromGcs(resource.toString()));

        PAssert.that(feeds).containsInAnyOrder(expectedFeed());

        pipeline.run().waitUntilFinish();
    }

    @Test
    public void throwsWhenFeedFileContainsMalformedJson() {
        URL resource = getClass().getClassLoader().getResource("malformed_eod_ds_books.json");
        assert resource != null : "test resource malformed_eod_ds_books.json not found on classpath";

        pipeline.apply(new ReadEodDsBooksFromGcs(resource.toString()));

        Pipeline.PipelineExecutionException exception = assertThrows(
                Pipeline.PipelineExecutionException.class,
                () -> pipeline.run().waitUntilFinish());
        assert exception.getCause() != null
                && exception.getCause().getClass().getSimpleName().contains("Json")
                : "expected a Jackson JSON parsing failure, got: " + exception.getCause();
    }

    @Test
    public void throwsWhenNoFileMatchesThePattern() throws Exception {
        Path emptyDir = Files.createTempDirectory("eod-ds-books-empty");
        String noMatchPattern = emptyDir.toString() + java.io.File.separator + "does-not-exist-*.json";

        pipeline.apply(new ReadEodDsBooksFromGcs(noMatchPattern));

        Pipeline.PipelineExecutionException exception = assertThrows(
                Pipeline.PipelineExecutionException.class,
                () -> pipeline.run().waitUntilFinish());
        assert exception.getCause() instanceof java.io.FileNotFoundException
                : "expected a FileNotFoundException for an empty file match, got: " + exception.getCause();
    }

    private static EodDsBooksFeed expectedFeed() {
        DatasetIdentityKey datasetIdentityKey = new DatasetIdentityKey(
                "2026-06-17",
                "2026-06-17",
                "eod-conuat-eod-global-verified-tdpmeasures-dc-db-eod-v1");

        PublisherGateway publisherGateway = new PublisherGateway(
                null,
                "eod_db-uk-https-publisher_avro_dbentitlements_eod-read_[cropped in screenshot]",
                "https://uat.api.cco.intranet.db.com/publishergateway/eod/[cropped in screenshot]",
                "eod",
                "eod_db-uk-https-publisher_avro_dbentitlements_eod_[cropped in screenshot]",
                "/gateway/db-uk-https-publisher",
                "avro",
                null,
                "LIVE");

        Location location = new Location(
                "https://uat.api.cco.intranet.db.com:443/dataset/eod-conuat/eod/db.global/eod.[cropped in screenshot]/non-relational",
                "https://uat.api.cco.intranet.db.com:443/dataset/eod-conuat/eod/db.[cropped in screenshot]",
                "db-uk-https-publisher",
                "src/test/resources/dm_gcs/2c2da81a-0822-4514-9b4e-7f61153e89a5_[cropped in screenshot]",
                Map.of(),
                null,
                "https://uat.api.cco.intranet.db.com:443/datavenue/pub/db-uk",
                "na",
                "https",
                "non-relational",
                null,
                null);

        List<BlockAttribute> blockAttributes = List.of(
                new BlockAttribute("eod", "cobDate", List.of("2026-06-17")),
                new BlockAttribute("eod", "recordCount", List.of("11")),
                new BlockAttribute("eod", "book_Id", List.of("1255138")),
                new BlockAttribute("eod", "timestamp", List.of("2026-06-18T01:13:53.449509Z")),
                new BlockAttribute("eod", "internalRunId", List.of("c07da815-1816-42b7-9c78-cdac49cba13f")),
                new BlockAttribute("eod", "legal_Entity_Code", List.of("0100")));

        Block block = new Block(
                "https://uat.api.cco.intranet.db.com:443/dataset/eod-conuat/eod/db.global/eod.[cropped in screenshot]",
                "6a39b418-a080-4b08-9ee0-9bf9a3b56975",
                1,
                List.of(location),
                blockAttributes);

        Dataset dataset = new Dataset(
                datasetIdentityKey,
                List.of(publisherGateway),
                List.of(block),
                "2026-06-18T12:30:09.883Z",
                "[unclear in screenshot]");

        FeedDataset feedDataset = new FeedDataset(
                "0QYHXACTWZ8ZT",
                "2026-06-17",
                "2026-06-17",
                dataset,
                "eod-conuat-eod-global-verified-tdpmeasures-dc-db-eod-v1",
                "0100");

        return new EodDsBooksFeed(
                "OR2NPCJ1M5S4S",
                "EOD_DS_BOOKS",
                "0100",
                List.of(feedDataset));
    }
}
