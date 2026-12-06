# Supported commands

This document describes the current supported syntax. Unsupported input returns a Hadoop, Hive, Pig, or Scala style command/parser error and is listed in [`known-gaps.md`](known-gaps.md).

## HDFS

`hdfs dfs` and `hadoop fs`: `-mkdir [-p] PATH`, `-touchz PATH`, `-put|-copyFromLocal|-moveFromLocal LOCAL HDFS`, `-get|-copyToLocal HDFS LOCAL`, `-cp|-mv SRC DST`, `-rm [-r] PATH`, deprecated `-rmr PATH`, `-rmdir PATH`, `-du|-dus [-h] PATH`, `-stat PATH`, `-ls [-R] PATH`, `-cat PATH`, `-tail [-n N] PATH`, `-count PATH`, `-setrep N PATH`, `-chmod MODE PATH`, and `-test -e|-d|-f PATH`. Local shell: `pwd`, `cd`, `ls [-l]`, `mkdir [-p]`, `rm [-r]`, `cp`, `mv`, `cat [FILE]`, `echo` with `>`/`>>`, `touch`, `head`, `tail`, `wc`, `grep`, `sort`, `uniq`, `nano`, `vi`, `history`, and `clear`.

## MapReduce

Library functions: `wordCount(lines)`, `setOperation(left, right, 'union' | 'intersection')`, `matrixMultiply(aRows, bRows)`, `runJar(hdfs, job, input, output)`. Shell entry: `hadoop jar examples.jar wordcount|matrixmult INPUT OUTPUT`; `hadoop jar examples.jar union|intersection INPUT_A INPUT_B OUTPUT`. Set jobs also accept one directory with separate files, or a single `--SECOND--`-separated file. Matrix input is `A,i,j,value` or `B,j,k,value`.

## Hive

Current subset: `hive -e "..."` or interactive `hive`; `CREATE DATABASE`, `USE`, `SHOW DATABASES`, `SHOW TABLES`, `CREATE [EXTERNAL] TABLE (columns) [ROW FORMAT DELIMITED FIELDS TERMINATED BY 'x'] [LOCATION '...']`, `DROP TABLE`, `DESCRIBE`, `LOAD DATA [LOCAL] INPATH`, `SELECT *|columns FROM table [WHERE column operator literal] [GROUP BY column] [ORDER BY column [DESC]] [LIMIT n]`, and count/sum/avg/min/max aggregates.

## Pig

Current subset: `pig script.pig`, `pig -e "..."`; `LOAD ... [USING PigStorage(',')] [AS (...)]`, `FILTER ... BY`, `DISTINCT`, `ORDER ... BY`, `DUMP`, `DESCRIBE`, and `STORE ... INTO`.

## Spark

Current subset: enter `spark-shell`, then `sc.parallelize(List(...))`, `sc.textFile("path")`, `map`, `flatMap`, `filter`, `reduceByKey`, `groupByKey`, `mapValues`, `sortByKey`, `join`, `leftOuterJoin`, `cogroup`, `keys`, `values`, `countByKey`, `collect`, `count`, `first`, `take`, `reduce`, `cache`, `persist`, `saveAsTextFile`, and `toDebugString`; exit with `:quit`. Lambdas support scalar arithmetic and comparisons.

## HBase

Enter `hbase shell`; supported commands: `create 'table','family'`, `list`, `exists 'table'`, `put 'table','row','family:qualifier','value'`, `get 'table','row'`, `scan 'table'`, `count 'table'`, `delete 'table','row','family:qualifier'`, `deleteall 'table','row'`, `disable 'table'`, `enable 'table'`, `drop 'table'`, `help`, and `exit`.
