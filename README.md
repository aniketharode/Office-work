# beam-learning

An Apache Beam Java pipeline that reads the `reconstructed_eod_ds_books.json`
feed document (from GCS in production, from any local/GCS path for testing),
parses it into an immutable domain value object, and — for now — prints it.

Structured as an **onion architecture**:

```
src/main/java/com/example/beam/
  domain/       Pure value objects (Java records) mirroring the JSON shape.
                No Beam/Jackson/GCS imports — this layer knows nothing about
                how the data got there.
  application/  Reads files (FileIO, filesystem-agnostic) and maps raw JSON
                into the domain value objects. Depends on domain, not infra.
  infra/        The Beam entry point: PipelineOptions definition + main().
                Wires everything together; depends on both inner layers.
```

Dependencies only point inward: `infra -> application -> domain`.

## Domain value objects

One record per JSON shape, all immutable (`domain/`):

- `EodDsBooksFeed` (root) -> `feedDatasets: List<FeedDataset>`
- `FeedDataset` -> `dataset: Dataset`
- `Dataset` -> `datasetIdentityKey`, `publisherGateways`, `blocks`
- `DatasetIdentityKey`, `PublisherGateway`
- `Block` -> `locations`, `blockAttributes`
- `Location`, `BlockAttribute`

## Application layer

- `ReadEodDsBooksFromGcs` — a `PTransform<PBegin, PCollection<EodDsBooksFeed>>`.
  Uses `FileIO.match()` + `FileIO.readMatches()` (filesystem-agnostic — works
  with `gs://...`, `file://...`, or a bare local path) to read the whole file
  as one string, then hands it to:
- `JsonToEodDsBooksFeedFn` — a `DoFn` that parses the JSON string into
  `EodDsBooksFeed` via Jackson (records are deserialized natively, no
  extra annotations needed since the JSON field names match record
  component names 1:1).
- `EodDsBooksPipeline` — a `PTransform<PBegin, PDone>` that composes the
  whole flow: `ReadEodDsBooksFromGcs` then (placeholder) print. This is
  where new steps get chained in as requirements grow — it's the
  orchestration/use-case layer, so `main()` doesn't have to know the flow.

## Infra layer

- `EodDsBooksPipelineOptions` — custom `PipelineOptions` with one required
  argument, `--inputPath`, which is the GCS (or local) path to the JSON file.
- `EodDsBooksPipelineMain` — the `main()`. A fixed 4-liner: parse options,
  create the `Pipeline`, apply `EodDsBooksPipeline`, run. It stays this size
  no matter how many steps get added to the application-layer flow.

## Prerequisites

- JDK 21 to **build** (this repo assumes `D:\Java\jdk-21\jdk-21.0.10` — the
  system default JDK 25 isn't yet supported by Beam's build-time tooling).
- Maven (`D:\Java\apache-maven-3.9.6-bin`).

## Run it locally (DirectRunner)

A Windows drive-letter path like `D:/Java/...` gets misparsed by Beam's
`FileSystems` as a URI with scheme `d`, so use a `file:///` URI (or a
relative path) instead of a bare `D:/...` path.

PowerShell:

```powershell
$env:JAVA_HOME = "D:\Java\jdk-21\jdk-21.0.10"
$env:PATH = "$env:JAVA_HOME\bin;$env:PATH"
mvn compile exec:java "-Dexec.args=--inputPath=file:///D:/Java/Apach-bean/reconstructed_eod_ds_books.json"
```

bash:

```bash
export JAVA_HOME="D:/Java/jdk-21/jdk-21.0.10"
export PATH="$JAVA_HOME/bin:$PATH"
mvn compile exec:java -Dexec.args="--inputPath=file:///D:/Java/Apach-bean/reconstructed_eod_ds_books.json"
```

## Or build a standalone jar and run it anywhere

```bash
mvn package
java -jar target/beam-learning.jar --inputPath=file:///D:/Java/Apach-bean/reconstructed_eod_ds_books.json
```

(Only the *build* step needs JDK 21 — the packaged jar runs fine under the
default JDK 25 too.)

## Running against a real GCS path

Same command, just point `--inputPath` at `gs://bucket/reconstructed_eod_ds_books.json`.
`beam-sdks-java-extensions-google-cloud-platform-core` (already a dependency)
registers the `gs://` filesystem; you'll need Application Default
Credentials available (`gcloud auth application-default login`) for it to
authenticate. Verified working against `gs://apache-bean/reconstructed_eod_ds_books.json`:

```bash
mvn compile exec:java -Dexec.args="--inputPath=gs://apache-bean/reconstructed_eod_ds_books.json"
```

One dependency gotcha this path hits that the local-file path doesn't:
`beam-sdks-java-extensions-google-cloud-platform-core` pulls in
`google-auth-library-oauth2-http`, which drags in Guava's `-android` flavor.
That flavor is missing `CacheBuilder.expireAfterWrite(Duration)`, which
Beam's own code calls, so without intervention you get a `NoSuchMethodError`
at runtime. [pom.xml](pom.xml) pins `com.google.guava:guava:33.2.1-jre`
directly so Maven's dependency mediation picks the `-jre` flavor instead.

## Tests

`ReadEodDsBooksFromGcsTest` (`src/test/java/...`) runs the same read+parse
transform against a local copy of the fixture
(`src/test/resources/reconstructed_eod_ds_books.json`), using Beam's
`TestPipeline` + `PAssert`, and checks the result equals a fully-constructed
expected `EodDsBooksFeed` (records get deep `equals()` for free). Runs with
no GCS credentials or network needed:

```bash
mvn test
```

## Next

Send the next requirement and we'll build on this same structure — more
application-layer logic operating on `PCollection<EodDsBooksFeed>`, and,
when useful, swap `DirectRunner` for another runner without touching the
domain or application layers.
