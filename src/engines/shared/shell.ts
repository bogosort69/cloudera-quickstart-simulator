import { LocalFs } from './localfs';
import { VirtualHdfs } from './hdfs';
import { tokenize } from './tokenizer';
import { HiveEngine } from '../hive/hive';
import { PigEngine } from '../pig/pig';
import { SparkEngine } from '../spark/spark';
import { runJar } from '../mapreduce/jobs';
import { HBaseEngine } from '../hbase/hbase';

type Handler=(args:string[],line:string)=>string;
const INITIAL_SERVICES=['NameNode','DataNode','ResourceManager','NodeManager','SecondaryNameNode','JobHistoryServer','HiveServer2','HMaster','Hue'];
export class Shell {
  readonly history:string[]=[]; readonly hive:HiveEngine; readonly pig:PigEngine; readonly spark:SparkEngine;readonly hbase=new HBaseEngine();
  readonly services=new Map(INITIAL_SERVICES.map(name=>[name,true])); private sparkActive=false; private hiveActive=false; private hbaseActive=false; private readonly commands=new Map<string,Handler>();
  onEditor?:(path:string,contents:string)=>void;
  constructor(readonly hdfs:VirtualHdfs,readonly local=new LocalFs()){this.hive=new HiveEngine(hdfs,local);this.pig=new PigEngine(hdfs);this.spark=new SparkEngine(hdfs,local);this.registerCommands();}
  private register(name:string,handler:Handler){this.commands.set(name,handler);}
  private registerCommands(){
    this.register('pwd',()=>this.local.cwd);this.register('cd',a=>{const target=a[0]==='~'?'/home/cloudera':a[0]??'/home/cloudera';const path=this.local.normalize(target);if(!this.local.directories.has(path))throw new Error(`bash: cd: ${target}: No such file or directory`);this.local.cwd=path;return '';});
    this.register('ls',(a)=>{const long=a.includes('-l'),path=a.find(x=>!x.startsWith('-'))??'.';return this.local.list(path,long).join('\n');});
    this.register('mkdir',a=>{const recursive=a.includes('-p');const paths=a.filter(x=>!x.startsWith('-'));for(const path of paths)this.local.mkdir(path,recursive);return '';});
    this.register('rm',a=>{const recursive=a.includes('-r')||a.includes('-R')||a.includes('-rf');for(const path of a.filter(x=>!x.startsWith('-')))this.local.remove(path,recursive);return '';});
    this.register('cp',a=>{if(a.length<2)throw new Error('cp: missing destination file operand');this.local.copy(a[0]!,a[1]!);return '';});
    this.register('mv',a=>{if(a.length<2)throw new Error('mv: missing destination file operand');this.local.copy(a[0]!,a[1]!,true);return '';});
    this.register('cat',a=>a.length? a.map(x=>this.local.read(x)).join(''): '');
    this.register('touch',a=>{for(const path of a)this.local.touch(path);return '';});
    this.register('head',a=>this.lines(a,'head'));this.register('tail',a=>this.lines(a,'tail'));
    this.register('wc',a=>{const path=a.find(x=>!x.startsWith('-'));if(!path)throw new Error('wc: missing operand');const text=this.local.read(path),lines=text.split(/\r?\n/).filter((x,i,all)=>x!==''||i<all.length-1).length,words=text.trim()?text.trim().split(/\s+/).length:0,bytes=new TextEncoder().encode(text).length;const n=a.includes('-l')?lines:a.includes('-w')?words:a.includes('-c')?bytes:`${lines} ${words} ${bytes}`;return `${n} ${path}`;});
    this.register('grep',a=>{const ignore=a.includes('-i'),args=a.filter(x=>x!=='-i');if(args.length<2)throw new Error('Usage: grep PATTERN FILE');let rx:RegExp;try{rx=new RegExp(args[0]!,ignore?'i':'');}catch{throw new Error(`grep: invalid regular expression: ${args[0]}`);}return this.local.read(args[1]!).split(/\r?\n/).filter(line=>rx.test(line)).join('\n');});
    this.register('sort',a=>{const file=a.find(x=>!x.startsWith('-'));if(!file)throw new Error('sort: missing file operand');return this.local.read(file).split(/\r?\n/).filter(Boolean).sort().join('\n');});
    this.register('uniq',a=>{const file=a.find(x=>!x.startsWith('-'));if(!file)throw new Error('uniq: missing file operand');const lines=this.local.read(file).split(/\r?\n/).filter(Boolean);return lines.filter((line,i)=>i===0||line!==lines[i-1]).join('\n');});
    this.register('history',()=>this.history.map((line,i)=>`${String(i+1).padStart(5)}  ${line}`).join('\n'));
    this.register('clear',()=> '\u000c');this.register('whoami',()=> 'cloudera');
    this.register('hive',a=>{const query=a[0]==='-e'?a.slice(1).join(' '):a.join(' ');if(!query){this.hiveActive=true;return 'Logging initialized using Hive configuration';}return this.hive.execute(query);});
    this.register('hbase',a=>{if(a[0]!=='shell')throw new Error('Usage: hbase shell');if(!this.services.get('HMaster'))throw new Error('ERROR: HBase Master is not running');this.hbaseActive=true;return "HBase Shell; enter 'help<RETURN>' for list of supported commands.\nVersion 1.2.0-cdh5.13.0";});
    this.register('pig',a=>{const script=a[0]==='-e'?a.slice(1).join(' '):this.local.read(a[0]??'');return this.pig.run(script);});
    this.register('spark-shell',()=>{this.sparkActive=true;return `Welcome to\n      ____              __\n     / __/__  ___ _____/ /__\nSpark 2.2.0\nscala> sc`;});
    this.register('hadoop',a=>this.hadoop(a));this.register('hdfs',a=>this.hdfsCommand(a));
    this.register('jps',()=>[...this.services].filter(([,up])=>up).map(([name],i)=>`${2100+i*37} ${name}`).concat('3011 Jps').join('\n'));
    this.register('start-all.sh',()=>{for(const name of ['NameNode','DataNode','ResourceManager','NodeManager'])this.services.set(name,true);return 'Starting namenodes, datanodes, resourcemanager, nodemanagers ...';});
    this.register('stop-all.sh',()=>{for(const name of ['NameNode','DataNode','ResourceManager','NodeManager'])this.services.set(name,false);return 'Stopping namenodes, datanodes, resourcemanager, nodemanagers ...';});
    this.register('nano',a=>this.edit(a[0]));this.register('vi',a=>this.edit(a[0]));this.register('vim',a=>this.edit(a[0]));
  }
  private edit(path?:string){if(!path)throw new Error('Usage: nano FILE');const content=this.local.exists(path)?this.local.read(path):'';this.onEditor?.(path,content);return '';}
  private lines(args:string[],mode:'head'|'tail'){const nIndex=args.indexOf('-n'),n=nIndex>=0?Number(args[nIndex+1]):10,path=args.find(x=>!x.startsWith('-')&&!/^\d+$/.test(x));if(!path)throw new Error(`Usage: ${mode} [-n N] FILE`);const lines=this.local.read(path).split(/\r?\n/);return (mode==='head'?lines.slice(0,n):lines.slice(-n)).join('\n');}
  run(line:string):string {
    if(!line.trim())return '';if(this.sparkActive){if(line.trim()===':quit'){this.sparkActive=false;return '';}return this.spark.execute(line);}if(this.hiveActive){if(/^(quit|exit)\s*;?$/i.test(line.trim())){this.hiveActive=false;return '';}return this.hive.execute(line);}if(this.hbaseActive){if(/^(quit|exit)\s*;?$/i.test(line.trim())){this.hbaseActive=false;return '';}return this.hbase.execute(line);}
    this.history.push(line);const args=tokenize(line),[command,...rest]=args;if(!command)return '';
    if(command==='echo')return this.echo(line);
    if(command==='test')return this.localTest(rest);
    const handler=this.commands.get(command);if(!handler)throw new Error(`bash: ${command}: command not found`);return handler(rest,line);
  }
  private echo(line:string):string{const match=line.match(/^echo\s+([\s\S]*?)\s*(>>|>)\s*(\S+)\s*$/);if(match){const value=match[1]!.replace(/^(?:"([\s\S]*)"|'([\s\S]*)')$/,'$1$2');this.local.write(match[3]!,`${value}\n`,match[2]==='>>');return '';}const args=tokenize(line).slice(1);return args.join(' ');}
  private localTest(args:string[]){const [flag,path]=args;if(!path)throw new Error('test: missing file operand');const exists=this.local.exists(path),ok=flag==='-e'?exists:flag==='-f'?this.local.files.has(this.local.normalize(path)):flag==='-d'?this.local.directories.has(this.local.normalize(path)):false;if(!ok)throw new Error(`test: ${flag} ${path}: condition is false`);return '';}
  private hadoop(args:string[]){if(args[0]==='version')return 'Hadoop 2.6.0-cdh5.13.0\nCompiled by jenkins (simulated build)';if(args[0]==='jar'){const [,job,...paths]=args.slice(1);if(!this.services.get('NameNode'))throw new Error('Call From quickstart.cloudera to quickstart.cloudera:8020 failed: Connection refused');if((job==='union'||job==='intersection')&&paths.length>=3)return runJar(this.hdfs,job,paths[0]!,paths.at(-1)!,paths[1]);return runJar(this.hdfs,job??'',paths[0]??'',paths[1]??'');}if(args[0]==='fs')return this.hdfsCommand(args.slice(1));throw new Error(`bash: hadoop: invalid subcommand ${args[0]??''}`);}
  private hdfsCommand(args:string[]){if(!this.services.get('NameNode'))throw new Error('Call From quickstart.cloudera to quickstart.cloudera:8020 failed: Connection refused');const i=args[0]==='dfs'||args[0]==='fs'?1:0;return runDfs(this.hdfs,this.local,args.slice(i));}
}

const HDFS_HOME='/user/cloudera';
function runDfs(fs:VirtualHdfs,local:LocalFs,args:string[]):string{
 const op=args[0],rest=args.slice(1),positional=rest.filter(x=>!x.startsWith('-')),flags=rest.filter(x=>x.startsWith('-'));
 const resolve=(p:string)=>fs.normalize(p,HDFS_HOME),raw=positional.at(-1)??'/',path=resolve(raw);
 switch(op){
  case '-mkdir':fs.mkdir(path,flags.includes('-p'));return '';
  case '-touchz':if(fs.entries.has(path))throw new Error(`touchz: ${path}: File exists`);fs.write(path,'');return '';
  case '-cat':return fs.read(path);
  case '-ls':{if(!fs.entries.has(path))throw new Error(`ls: \`${path}\`: No such file or directory`);if(flags.includes('-R'))return [...fs.entries.keys()].filter(k=>k===path||k.startsWith(`${path}/`)).sort().map(k=>`${k}:\n${fs.list(k).join('\n')}`).join('\n');const keys=fs.entries.get(path)?.kind==='dir'?[...fs.entries.keys()].filter(k=>k!==path&&k.slice(0,k.lastIndexOf('/'))===path):[path];const rows=keys.map(k=>{const e=fs.entries.get(k)!;const name=k.split('/').at(-1);const size=e.kind==='file'?String(new TextEncoder().encode(e.data).length).padStart(10):'         0';return `${e.kind==='dir'?'drwxr-xr-x':'-rw-r--r--'}   ${e.kind==='file'?e.replication:'-'} cloudera cloudera ${size} 1970-01-01 00:00 ${name}${e.kind==='dir'?'/':''}`;});return `Found ${keys.length} items${rows.length?`\n${rows.join('\n')}`:''}`;}
  case '-rm':case '-rmr':{if(op==='-rmr'&&!fs.entries.has(path))throw new Error(`rmr: ${path}: No such file or directory`);fs.remove(path,flags.includes('-r')||flags.includes('-R')||op==='-rmr');return op==='-rmr'?"DEPRECATED: Please use 'rm -r' instead.":'';}
  case '-rmdir':{const entry=fs.entries.get(path);if(!entry)throw new Error(`rmdir: ${path}: No such file or directory`);if(entry.kind!=='dir')throw new Error(`rmdir: ${path}: Not a directory`);try{fs.remove(path);}catch{throw new Error(`rmdir: ${path}: Directory is not empty`);}return '';}
  case '-count':{if(!fs.entries.has(path))throw new Error(`count: ${path}: No such file or directory`);const all=[...fs.entries.keys()].filter(k=>k===path||k.startsWith(`${path}/`)),dirs=all.filter(k=>fs.entries.get(k)?.kind==='dir').length,files=all.length-dirs,bytes=all.reduce((n,k)=>{const e=fs.entries.get(k);return n+(e?.kind==='file'?new TextEncoder().encode(e.data).length:0);},0);return `${String(dirs).padStart(8)}${String(files).padStart(8)}${String(bytes).padStart(12)} ${path}`;}
  case '-put':case '-copyFromLocal':case '-moveFromLocal':{if(positional.length<2)throw new Error(`${op}: Usage: ${op} <localsrc> <dst>`);const [src,dst]=positional,content=local.read(src!);let target=resolve(dst!);if(fs.entries.get(target)?.kind==='dir')target=`${target}/${src!.split('/').at(-1)}`;fs.write(target,content);if(op==='-moveFromLocal')local.remove(src!);return '';}
  case '-get':case '-copyToLocal':{if(positional.length<2)throw new Error(`${op}: Usage: ${op} <src> <localdst>`);const [src,dst]=positional,content=fs.read(resolve(src!));let target=local.normalize(dst!);if(local.directories.has(target))target=`${target}/${src!.split('/').at(-1)}`;local.write(target,content);return '';}
  case '-cp':case '-mv':{if(positional.length<2)throw new Error(`${op}: Usage: ${op} <src> <dst>`);const [src,dst]=positional,from=resolve(src!),to=resolve(dst!),entry=fs.entries.get(from);if(!entry)throw new Error(`${op}: ${from}: No such file or directory`);if(entry.kind==='dir')throw new Error(`cp: -r not specified; omitting directory '${from}'`);const target=fs.entries.get(to)?.kind==='dir'?`${to}/${from.split('/').at(-1)}`:to;fs.write(target,entry.data,entry.replication);if(op==='-mv')fs.remove(from);return '';}
  case '-tail':{const nIndex=rest.indexOf('-n'),n=nIndex>=0?Number(rest[nIndex+1]):10;return fs.read(path).split(/\r?\n/).slice(-n).join('\n');}
  case '-du':case '-dus':{if(!fs.entries.has(path))throw new Error(`du: ${path}: No such file or directory`);const keys=[...fs.entries.keys()].filter(k=>k===path||k.startsWith(`${path}/`)),bytes=(k:string)=>{const e=fs.entries.get(k);return e?.kind==='file'?new TextEncoder().encode(e.data).length:0;},total=keys.reduce((n,k)=>n+bytes(k),0),fmt=(n:number)=>flags.includes('-h')?n<1024?`${n} B`:`${(n/1024).toFixed(1)} K`:String(n);return op==='-dus'?`${fmt(total)}\t${path}`:[...keys.filter(k=>fs.entries.get(k)?.kind==='file').map(k=>`${fmt(bytes(k))}\t${k}`),`${fmt(total)}\t${path}`].join('\n');}
  case '-stat':{const e=fs.entries.get(path);if(!e)throw new Error(`stat: ${path}: No such file or directory`);const size=e.kind==='file'?new TextEncoder().encode(e.data).length:0;return `File: ${path}\nSize: ${size}\nBlock size: ${e.kind==='file'?e.blockSize:0}\nReplication: ${e.kind==='file'?e.replication:0}\nBlock: ${e.kind==='file'?Math.ceil(size/e.blockSize):0}\nOwner: ${e.owner}\nGroup: cloudera\nPermission: ${e.mode}\nModification time: ${e.modified}`;}
  case '-setrep':{const n=Number(positional[0]),target=positional[1];if(!target||!Number.isInteger(n)||n<1)throw new Error('setrep: invalid replication factor');const e=fs.entries.get(resolve(target));if(!e||e.kind!=='file')throw new Error(`setrep: ${target}: No such file or directory`);e.replication=n;return `Replication ${n} set: ${target}`;}
  case '-chmod':{const [mode,target]=positional;if(!mode||!target)throw new Error('chmod: requires mode and path');const e=fs.entries.get(resolve(target));if(!e)throw new Error(`chmod: ${target}: No such file or directory`);e.mode=mode;return '';}
  case '-test':{const target=positional.at(-1),flag=flags[0],e=target?fs.entries.get(resolve(target)):undefined;if(!target)throw new Error('test: requires path');if((flag==='-e'&&e)||(flag==='-d'&&e?.kind==='dir')||(flag==='-f'&&e?.kind==='file'))return '';throw new Error('test condition is false');}
  default:throw new Error(`hdfs dfs: Unknown command '${op??''}'`);
 }
}
