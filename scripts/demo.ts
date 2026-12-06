import { VirtualHdfs } from '../src/engines/shared/hdfs';
import { wordCount, setOperation, matrixMultiply, runJar } from '../src/engines/mapreduce/jobs';
import { HiveEngine } from '../src/engines/hive/hive';
import { PigEngine } from '../src/engines/pig/pig';
import { SparkEngine } from '../src/engines/spark/spark';

const fs=new VirtualHdfs();fs.mkdir('/input',true);
console.log('=== HDFS and WordCount ===');fs.write('/input/words','big data big\nanalytics data');console.log(wordCount(fs.read('/input/words').split('\n')).output);console.log(runJar(fs,'wordcount','/input','/out-wordcount'));
console.log('\n=== MapReduce set jobs ===');console.log('union:',setOperation(['alpha','beta'],['beta','gamma'],'union').join(', '));console.log('intersection:',setOperation(['alpha','beta'],['beta','gamma'],'intersection').join(', '));console.log('matrix:',matrixMultiply(['A,0,0,2','A,0,1,1'],['B,0,0,3','B,1,0,4']).join('\n'));
console.log('\n=== Hive ===');fs.mkdir('/data',true);fs.write('/data/people.tsv','1\tRavi\t50000\n2\tMia\t70000');const hive=new HiveEngine(fs);hive.execute('create database class');hive.execute('use class');hive.execute('create table people (id int, name string, salary int)');hive.execute("load data inpath '/data/people.tsv' into table people");console.log(hive.execute('select name, salary from people where salary > 60000 order by salary desc'));
console.log('\n=== Pig ===');fs.write('/data/sales.csv','1,Ravi,50000\n2,Mia,70000');const pig=new PigEngine(fs);console.log(pig.run("A = LOAD '/data/sales.csv' USING PigStorage(',') AS (id:int,name:chararray,sales:int);\nB = FILTER A BY sales > 60000;\nDUMP B;"));
console.log('\n=== Spark ===');const spark=new SparkEngine(fs);console.log(spark.execute('val rdd = sc.parallelize(List(1, 2, 3))'));console.log(spark.execute('val doubled = rdd.map(x => x * 2)'));console.log(spark.execute('doubled.collect()'));
