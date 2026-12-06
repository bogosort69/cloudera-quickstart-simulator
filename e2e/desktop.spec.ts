import { test, expect } from '@playwright/test';
import { mkdir } from 'node:fs/promises';

test('capture reference and simulator desktop at the same viewport',async({page})=>{
  await mkdir('screenshots',{recursive:true});
  await page.setViewportSize({width:1440,height:900});
  await page.goto('file:///D:/cloudera-desktop.html');
  await expect(page.locator('#desk')).toBeVisible();
  await page.screenshot({path:'screenshots/reference.png'});
  await page.goto('http://127.0.0.1:5173');
  await expect(page.locator('#desk')).toBeVisible();
  await expect(page.locator('#term')).toBeVisible();
  await page.screenshot({path:'screenshots/simulator.png'});
});

test('runs HDFS, local shell, MapReduce, Hive, Pig, and Spark acceptance flow',async({page})=>{
  await page.goto('http://127.0.0.1:5173');const input=page.locator('#in');await expect(input).toBeEnabled();
  const run=async(command:string)=>{await input.fill(command);await input.press('Enter');await page.waitForTimeout(40);};
  await run('hdfs dfs -mkdir -p /user/cloudera/input');
  await run('echo "hadoop is big hadoop is fast" > words.txt');
  await run('hdfs dfs -put words.txt input');
  await run('hdfs dfs -ls input');
  await run('hadoop jar hadoop-mapreduce-examples.jar wordcount input output');
  await run('hdfs dfs -cat output/part-r-00000');
  await expect(page.locator('.term-out')).toContainText('Found 1 items');
  await expect(page.locator('.term-out')).toContainText('big\t1\nfast\t1\nhadoop\t2\nis\t2');

  await run('echo "red" > colours.txt');await run('echo "red" >> colours.txt');await run('echo "blue" >> colours.txt');
  await run('hive');await run('create table colours (word string)');await run("load data local inpath 'colours.txt' into table colours");
  await run('select word, count(*) as n from colours group by word');
  await expect(page.locator('.term-out')).toContainText('red\t2');await expect(page.locator('.term-out')).toContainText('blue\t1');
  await run('exit');

  await run('echo "A = LOAD \'input/words.txt\' USING PigStorage(\' \') AS (word:chararray);" > words.pig');
  await run('echo "DUMP A;" >> words.pig');await run('pig words.pig');await expect(page.locator('.term-out')).toContainText('(hadoop,is,big,hadoop,is,fast)');

  await run('spark-shell');await run('sc.textFile("input/words.txt").flatMap(_.split(" ")).map((_, 1)).reduceByKey(_ + _).collect()');
  await expect(page.locator('.term-out')).toContainText('(hadoop, 2)');await expect(page.locator('.term-out')).toContainText('(is, 2)');
  console.log('\nAcceptance transcript:\n'+await page.locator('.term-out').innerText());
});

test('launches Cloudera Manager, applies service state, and opens Hue and HBase',async({page})=>{
  await page.goto('http://127.0.0.1:5173');const input=page.locator('#in');await expect(input).toBeEnabled();
  await page.locator('[data-icon="express"]').click();await expect(page.locator('[data-window="launch-help"]')).toContainText('Cloudera Manager is not running');
  await page.getByRole('button',{name:'Open Terminal'}).click();
  const run=async(command:string)=>{await input.fill(command);await input.press('Enter');};
  await run('sudo /home/cloudera/cloudera-manager --force --express');
  await expect(page.locator('[data-window="manager"]')).toBeVisible();
  await page.locator('.service-row').first().getByRole('button').click();
  await run('hdfs dfs -ls /');await expect(page.locator('.term-out')).toContainText('Connection refused');
  await page.locator('#applications').click();await page.locator('#menu [data-menu="hue"]').click();await page.locator('[data-tab="hive"]').click();await page.locator('.hue-content textarea').fill('show databases');await page.locator('.hue-content button').click();await expect(page.locator('.hue-content pre')).toContainText('default');
  await run('hbase shell');await run("create 'e2e','cf'");await run("put 'e2e','r1','cf:value','ok'");await run("scan 'e2e'");await expect(page.locator('.term-out')).toContainText('value=ok');
});
