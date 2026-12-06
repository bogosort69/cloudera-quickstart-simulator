export type JobResult = { output: string; counters: { mapInput: number; mapOutput: number; reduceGroups: number; reduceOutput: number } };
export function wordCount(lines: string[]): JobResult {
  const mapped = lines.flatMap(line => line.trim().split(/\s+/).filter(Boolean).map(word => [word, 1] as const)), groups = new Map<string, number>();
  for (const [key, value] of mapped) groups.set(key, (groups.get(key) ?? 0) + value);
  const rows = [...groups].sort(([a],[b]) => a.localeCompare(b)).map(([word,count]) => `${word}\t${count}`);
  return { output: rows.join('\n'), counters: { mapInput: lines.length, mapOutput: mapped.length, reduceGroups: groups.size, reduceOutput: rows.length } };
}
export function setOperation(left: string[], right: string[], mode: 'union'|'intersection'): string[] { const a = new Set(left), b = new Set(right); return [...(mode === 'union' ? new Set([...a,...b]) : new Set([...a].filter(x=>b.has(x))))].sort(); }
export function matrixMultiply(a: string[], b: string[]): string[] {
  const parse=(rows:string[], side:string)=>rows.map(row=>{const [m,i,j,v]=row.split(','); if(m!==side||i===undefined||j===undefined||v===undefined) throw new Error(`Invalid matrix row: ${row}`); return {i:+i,j:+j,v:+v};});
  const left=parse(a,'A'), right=parse(b,'B'), out=new Map<string,number>(); for(const x of left) for(const y of right) if(x.j===y.i){const key=`${x.i},${y.j}`;out.set(key,(out.get(key)??0)+x.v*y.v);} return [...out].sort(([x],[y])=>x.localeCompare(y)).map(([key,value])=>`${key.replace(',', '\t')}\t${value}`);
}
import { VirtualHdfs } from '../shared/hdfs';
export class FileAlreadyExistsException extends Error {constructor(path:string){super(`org.apache.hadoop.mapred.FileAlreadyExistsException: Output directory ${path} already exists`);this.name='FileAlreadyExistsException';}}
export function runJar(fs:VirtualHdfs, job:string, input:string, output:string, secondInput?:string):string {
  const target=fs.normalize(output,'/user/cloudera'); if(fs.entries.has(target)) throw new FileAlreadyExistsException(target);
  const root=fs.normalize(input,'/user/cloudera'), paths=[...fs.entries.keys()].filter(k=>{const e=fs.entries.get(k);return e?.kind==='file'&&(k===root||k.startsWith(`${root}/`));}).sort();
  if(!paths.length)throw new Error(`Input path does not exist: ${root}`);
  const secondRoot=secondInput?fs.normalize(secondInput,'/user/cloudera'):undefined,secondPaths=secondRoot?[...fs.entries.keys()].filter(k=>fs.entries.get(k)?.kind==='file'&&(k===secondRoot||k.startsWith(`${secondRoot}/`))).sort():[],lines=paths.flatMap(p=>fs.read(p).split(/\r?\n/).filter(Boolean)); let rows:string[],maps=0,groups=0;
  if(job==='wordcount'){const result=wordCount(lines);rows=result.output?result.output.split('\n'):[];maps=result.counters.mapOutput;groups=result.counters.reduceGroups;}
  else if(job==='union'||job==='intersection'){const secondLines=secondPaths.flatMap(p=>fs.read(p).split(/\r?\n/).filter(Boolean)),split=lines.findIndex(x=>x==='--SECOND--');let left:string[],right:string[];if(secondPaths.length){left=lines;right=secondLines;}else if(split>=0){left=lines.slice(0,split);right=lines.slice(split+1);}else if(paths.length>1){left=fs.read(paths[0]!).split(/\r?\n/).filter(Boolean);right=paths.slice(1).flatMap(p=>fs.read(p).split(/\r?\n/).filter(Boolean));}else throw new Error(`Usage: hadoop jar examples.jar ${job} INPUT_A INPUT_B OUTPUT`);rows=setOperation(left,right,job);maps=left.length+right.length;groups=rows.length;}
  else if(job==='matrixmult'){const a=lines.filter(x=>x.startsWith('A,')),b=lines.filter(x=>x.startsWith('B,'));rows=matrixMultiply(a,b);maps=lines.length;groups=rows.length;}
  else throw new Error(`Unknown program: ${job}`);
  fs.mkdir(target,true);fs.write(`${target}/part-r-00000`,rows.join('\n'));fs.write(`${target}/_SUCCESS`,'');
  return `Running job: job_local_0001\nMap input records=${lines.length}\nMap output records=${maps}\nReduce input groups=${groups}\nReduce output records=${rows.length}\nJob complete: ${rows.length} records written to ${target}`;
}
