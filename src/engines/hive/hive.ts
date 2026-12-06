import { VirtualHdfs } from '../shared/hdfs';
import { LocalFs } from '../shared/localfs';

export type HiveTable={name:string;columns:string[];types:string[];rows:Record<string,unknown>[];location:string;external:boolean;partitions:string[];delimiter:string};
export class HiveEngine {
  readonly databases=new Map<string,Map<string,HiveTable>>([['default',new Map()]]);database='default';
  constructor(readonly hdfs:VirtualHdfs,readonly local=new LocalFs()){}
  execute(sql:string):string{
    const q=sql.trim().replace(/;$/,'');let m:RegExpExecArray|null;
    if((m=/^create\s+database\s+(?:if\s+not\s+exists\s+)?([\w-]+)/i.exec(q))){const name=m[1]!.toLowerCase();if(!this.databases.has(name))this.databases.set(name,new Map());this.hdfs.mkdir(`/user/hive/warehouse/${name}.db`,true);return 'OK';}
    if((m=/^use\s+([\w-]+)/i.exec(q))){const name=m[1]!.toLowerCase();if(!this.databases.has(name))throw new Error(`FAILED: SemanticException: Database does not exist: ${name}`);this.database=name;return 'OK';}
    if(/^show\s+databases$/i.test(q))return [...this.databases.keys()].join('\n');
    if(/^show\s+tables$/i.test(q))return [...this.tables().keys()].sort().join('\n');
    if((m=/^describe\s+(\w+)/i.exec(q))){const t=this.table(m[1]!);return t.columns.map((c,i)=>`${c}\t${t.types[i]}\t`).join('\n');}
    if((m=/^drop\s+table\s+(?:if\s+exists\s+)?([\w.]+)/i.exec(q))){const t=this.tables().get(this.name(m[1]!));if(t&&!t.external)this.hdfs.remove(t.location,true);this.tables().delete(this.name(m[1]!));return 'OK';}
    if((m=/^create\s+(external\s+)?table\s+(?:if\s+not\s+exists\s+)?([\w.]+)\s*\(([^)]*)\)([\s\S]*)$/i.exec(q))){const name=this.name(m[2]!),defs=m[3]!.split(',').map(x=>x.trim().split(/\s+/)),cols=defs.map(x=>x[0]!.replace(/`/g,'')),types=defs.map(x=>x[1]?.toLowerCase()??'string'),suffix=m[4]!,location=/location\s+'([^']+)'/i.exec(suffix)?.[1]??`/user/hive/warehouse/${this.database}.db/${name}`,delimiter=/fields\s+terminated\s+by\s+'([^']+)'/i.exec(suffix)?.[1]?.replace('\\t','\t')??'\t';if(this.tables().has(name)){if(/if\s+not\s+exists/i.test(q))return 'OK';throw new Error(`AlreadyExistsException: Table ${name} already exists`);}this.tables().set(name,{name,columns:cols,types,rows:[],location,external:!!m[1],partitions:[],delimiter});this.hdfs.mkdir(location,true);return 'OK';}
    if((m=/^load\s+data\s+local\s+inpath\s+'([^']+)'\s+(?:overwrite\s+)?into\s+table\s+([\w.]+)/i.exec(q))){const t=this.table(m[2]!);this.load(t,this.local.read(m[1]!));return 'OK';}
    if((m=/^load\s+data\s+inpath\s+'([^']+)'\s+(?:overwrite\s+)?into\s+table\s+([\w.]+)/i.exec(q))){const t=this.table(m[2]!);this.load(t,this.hdfs.read(this.hdfs.normalize(m[1]!,'/user/cloudera')));return 'OK';}
    if((m=/^select\s+([\s\S]+?)\s+from\s+([\w.]+)(?:\s+where\s+([\s\S]+?))?(?:\s+group\s+by\s+(\w+))?(?:\s+order\s+by\s+([\w.]+)(?:\s+(asc|desc))?)?(?:\s+limit\s+(\d+))?$/i.exec(q)))return this.select(m);
    throw new Error(`FAILED: ParseException: cannot recognize input near '${q.split(/\s+/)[0]}'`);
  }
  private select(m:RegExpExecArray):string{
    const table=this.table(m[2]!),where=m[3]?.trim();let rows=table.rows.filter(row=>!where||this.matches(row,where));
    const expressions=m[1]!.trim()==='*'?table.columns:m[1]!.split(',').map(x=>x.trim()),items=expressions.map(expr=>{const alias=/^(.+?)\s+as\s+(\w+)$/i.exec(expr);return{expr:(alias?.[1]??expr).trim(),name:alias?.[2]??expr.trim()};}),groupColumn=m[4]?.toLowerCase(),hasAggregate=items.some(x=>/^(count|sum|avg|min|max)\s*\(/i.test(x.expr));let values:unknown[][];
    if(hasAggregate||groupColumn){const groups=new Map<string,Record<string,unknown>[]>();for(const row of rows){const key=groupColumn?String(row[groupColumn]??'NULL'):'__all__';groups.set(key,[...(groups.get(key)??[]),row]);}if(!rows.length&&!groupColumn)groups.set('__all__',[]);values=[...groups.values()].map(group=>items.map(item=>this.aggregateOrField(item.expr,group)));}
    else values=rows.map(row=>items.map(item=>row[item.expr.toLowerCase()]??null));
    const order=m[5]?.toLowerCase(),descending=m[6]?.toLowerCase()==='desc';if(order){const ix=items.findIndex(x=>x.name.toLowerCase()===order||x.expr.toLowerCase()===order);if(ix>=0)values.sort((a,b)=>this.compare(a[ix],b[ix])*(descending?-1:1));}if(m[7])values=values.slice(0,Number(m[7]));
    const header=items.map(x=>x.name).join('\t'),body=values.map(row=>row.map(x=>String(x??'NULL')).join('\t')).join('\n'),fetched=values.length,job=hasAggregate?'Total jobs = 1\nLaunching Job 1 out of 1\nStage-1: Map: 1 Reduce: 1 SUCCESS\n':'';
    return `${job}${header}${body?`\n${body}`:''}\nTime taken: ${hasAggregate?'1.2':'0.01'} seconds, Fetched: ${fetched} row(s)`;
  }
  private tables(){return this.databases.get(this.database)!;}private name(n:string){return n.split('.').at(-1)!.toLowerCase();}
  private table(n:string){const t=this.tables().get(this.name(n));if(!t)throw new Error(`FAILED: SemanticException [Error 10001]: Table not found ${n}`);return t;}
  private load(t:HiveTable,data:string){const clean=data.replace(/^\uFEFF/,'').trim();for(const line of clean.split(/\r?\n/).filter(Boolean)){const vals=line.split(t.delimiter);t.rows.push(Object.fromEntries(t.columns.map((c,i)=>[c,this.cast(vals[i]??'',t.types[i]??'string')])));}this.hdfs.write(`${t.location}/000000_0`,clean?`${clean}\n`:'');}
  private cast(v:string,type:string):unknown{if(v==='NULL')return null;if(type==='boolean')return v.toLowerCase()==='true';if(/^(tinyint|smallint|int|bigint|float|double|decimal)/i.test(type)){const n=Number(v);return Number.isFinite(n)?n:null;}return v;}
  private aggregateOrField(expr:string,rows:Record<string,unknown>[]):unknown{const m=/^(count|sum|avg|min|max)\s*\(\s*(\*|\w+)\s*\)$/i.exec(expr);if(!m)return rows[0]?.[expr.toLowerCase()]??null;const fn=m[1]!.toLowerCase(),vals=m[2]==='*'?rows:rows.map(r=>r[m[2]!.toLowerCase()]),nums=vals.map(Number);if(fn==='count')return vals.length;if(fn==='sum')return nums.reduce((a,b)=>a+b,0);if(fn==='avg')return nums.reduce((a,b)=>a+b,0)/(nums.length||1);if(fn==='min')return Math.min(...nums);return Math.max(...nums);}
  private compare(a:unknown,b:unknown):number{if(typeof a==='number'&&typeof b==='number')return a-b;return String(a??'').localeCompare(String(b??''));}
  private matches(row:Record<string,unknown>,exp:string):boolean{const and=exp.split(/\s+and\s+/i);if(and.length>1)return and.every(x=>this.matches(row,x));const or=exp.split(/\s+or\s+/i);if(or.length>1)return or.some(x=>this.matches(row,x));const m=/^(\w+)\s*(=|!=|<>|>=|<=|>|<|like|rlike)\s*(?:'([^']*)'|([\w.-]+))$/i.exec(exp.trim());if(!m)throw new Error(`FAILED: ParseException: unsupported WHERE expression '${exp}'`);const a=row[m[1]!.toLowerCase()],literal=m[3]??m[4]??'',b=this.cast(literal,typeof a==='number'?'int':'string'),op=m[2]!.toLowerCase();if(op==='=')return a===b;if(op==='!='||op==='<>')return a!==b;if(op==='>')return this.compare(a,b)>0;if(op==='<')return this.compare(a,b)<0;if(op==='>=')return this.compare(a,b)>=0;if(op==='<=')return this.compare(a,b)<=0;if(op==='like')return new RegExp(`^${String(b).replace(/%/g,'.*').replace(/_/g,'.')}$`).test(String(a));return new RegExp(String(b)).test(String(a));}
}
