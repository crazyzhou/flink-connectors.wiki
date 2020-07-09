## Background
Flink 1.11 introduced new Data Source API as part of [FLIP-27](https://cwiki.apache.org/confluence/display/FLINK/FLIP-27%3A+Refactor+Source+Interface).
Here is the API introduction documents. https://ci.apache.org/projects/flink/flink-docs-release-1.11/dev/stream/sources.html

## Concept mapping

The source has a Pravega stream (or list of streams) and a Deserializer to parse the records.

A `Split` is a Pravega segment. It is finished when it's sealed.

The `SplitEnumerator` connects to a Pravega reader group with the pravega stream. It can know the segment information. The enumerator can optionally repeat the operation to discover newly added/deleted segments when auto scaling. When scale up happens, the newly added segments will be addressed in the `addSplits()` method.

The `SourceReader` reads the assigned Splits (segments) using the `EventSegmentReader` and deserializes the events using the provided Deserializer.

## Implementation plan

The Source API is a factory style interface to create the following components.

- Split Enumerator
- Source Reader
  - SplitReader
  - SplitFetcherManager
- Split Serializer
- Enumerator Checkpoint Serializer

For source reader, as Pravega reader is a blocking poll model, so it should be implemented as this example: https://ci.apache.org/projects/flink/flink-docs-release-1.11/dev/stream/sources.html#splitfetchermanager.

The watermark assigner is split(segment level), so we cannot take benefit.



