# Known gaps

The simulator uses real data in browser memory and does not return canned query results. Its current interpreters are still teaching subsets rather than complete CDH 5.13 implementations. Unsupported input produces a tool-style parser or command error; it is not silently accepted.

## Shell and HDFS

- Local `cp` and `mv` currently copy files; recursive local directory copy, shell pipelines, environment variables, redirection from arbitrary commands, and editor key bindings are not implemented. `nano`/`vi` open a basic text editor window.
- HDFS file metadata is simulated, so timestamps, replication, blocks, permission checks, and Hadoop 2.6 output are approximate. Recursive HDFS directory copy and permission enforcement are incomplete.
- Only HDFS data is persisted in IndexedDB. Local home files, Hive catalog state, service state, and Spark REPL bindings reset on page reload.

## MapReduce

- WordCount, distinct set union/intersection, and matrix multiplication operate on actual HDFS contents and write reducer part files. The pipeline is a deterministic in-process simulation; Java source display, student-editable mapper/reducer code, Hadoop input split scheduling, multiple reducers, and full Hadoop counters are not implemented.
- Set jobs accept two input paths or a directory containing separate input files. The `--SECOND--` separator is retained for the demo helper.

## Hive

- Implemented: database/table basics, local/HDFS loads, typed delimited rows, simple filters, ordering, grouping, and count/sum/avg/min/max aggregates.
- Not implemented: joins, subqueries, views, partitioning, insert-select, the complete Hive type system, collection functions, full expression/function grammar, and exact MapReduce execution logs.

## Pig

- Implemented: LOAD, FILTER, DISTINCT, ORDER, DUMP, DESCRIBE, and STORE with aliased in-memory bags and HDFS data.
- Not implemented: FOREACH/GROUP/COGROUP/JOIN/CROSS/UNION/SPLIT/LIMIT/SAMPLE, casts and schemas beyond load parsing, Pig diagnostics, full lazy planning, and real Pig job planning/logs.

## Spark

- Implemented: textFile and parallelize, chained flatMap/map/filter/reduceByKey/groupByKey/sortByKey/mapValues/join/leftOuterJoin/cogroup/keys/values/countByKey, basic scalar actions, cache markers, and saveAsTextFile.
- Not implemented: full Scala parsing, aggregateByKey/foldByKey, complete Pair RDD typing, accurate Spark lineage/UI logs, and full `file://` versus HDFS URI behavior.

## Desktop applications

- The reference-style desktop, draggable terminal, Cloudera Manager startup flow, service toggles, Hue HDFS browser, Hive query editor, and collapsible Journal are implemented.
- Desktop menus and file browser are representative, not complete GNOME applications.
- HBase shell supports basic in-memory table and cell operations. Filters, scans with ranges, versions, coprocessors, and HDFS-backed HBase storage are not implemented.
