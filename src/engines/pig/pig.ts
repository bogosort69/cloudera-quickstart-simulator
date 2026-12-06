import { VirtualHdfs } from '../shared/hdfs';
type Bag=unknown[][];
export class PigEngine {
  readonly vars=new Map<string,Bag>(); readonly schemas=new Map<string,string[]>(); constructor(readonly hdfs:VirtualHdfs){}
  run(script:string):string {const output:string[]=[];for(const raw of script.split(/\r?\n/)){const line=raw.trim().replace(/;$/,'');if(!line||line.startsWith('--'))continue;let m:RegExpExecArray|null;
    if((m=/^(\w+)\s*=\s*LOAD\s+'([^']+)'(?:\s+USING\s+PigStorage\('([^']*)'\))?(?:\s+AS\s*\(([^)]*)\))?/i.exec(line))){const delim=m[3]??'\t',cols=m[4]?.split(',').map(x=>x.trim().split(':')[0]!)??[];this.schemas.set(m[1]!,cols);this.vars.set(m[1]!,this.hdfs.read(this.hdfs.normalize(m[2]!,'/user/cloudera')).trim().split(/\r?\n/).filter(Boolean).map(row=>row.split(delim).map((v,i)=>this.cast(v,cols[i]??''))));continue;}
    if((m=/^DUMP\s+(\w+)/i.exec(line))){output.push(...this.bag(m[1]!).map(t=>`(${t.join(',')})`));continue;}
    if((m=/^DESCRIBE\s+(\w+)/i.exec(line))){output.push(`${m[1]}: {tuple}`);continue;}
    if((m=/^(\w+)\s*=\s*FILTER\s+(\w+)\s+BY\s+(\w+)\s*(==|!=|>|<|>=|<=)\s*('?[^']+'?|\d+(?:\.\d+)?)$/i.exec(line))){const dest=m[1]!,src=m[2]!,field=m[3]!,op=m[4]!,rhs=this.cast(m[5]!.replace(/^'|'$/g,''),'');this.vars.set(dest,this.bag(src).filter(row=>this.compare(row[this.index(src,field)],rhs,op)));this.schemas.set(dest,this.schemas.get(src)??[]);continue;}
    if((m=/^(\w+)\s*=\s*DISTINCT\s+(\w+)/i.exec(line))){const seen=new Set<string>();this.vars.set(m[1]!,this.bag(m[2]!).filter(x=>{const k=JSON.stringify(x);if(seen.has(k))return false;seen.add(k);return true;}));this.schemas.set(m[1]!,this.schemas.get(m[2]!)??[]);continue;}
    if((m=/^(\w+)\s*=\s*ORDER\s+(\w+)\s+BY\s+(\w+)(?:\s+(DESC|ASC))?/i.exec(line))){const dest=m[1]!,src=m[2]!,source=this.bag(src),idx=this.index(src,m[3]!),desc=m[4]?.toUpperCase()==='DESC';this.vars.set(dest,[...source].sort((a,b)=>String(a[idx]).localeCompare(String(b[idx]))*(desc?-1:1)));this.schemas.set(dest,this.schemas.get(src)??[]);continue;}
    if((m=/^STORE\s+(\w+)\s+INTO\s+'([^']+)'/i.exec(line))){const rows=this.bag(m[1]!),path=this.hdfs.normalize(m[2]!.replace(/\/$/,''),'/user/cloudera');this.hdfs.mkdir(path,true);this.hdfs.write(`${path}/part-m-00000`,rows.map(r=>r.join('\t')).join('\n'));continue;}
    throw new Error(`ERROR 1200: Syntax error, unexpected token near '${line.split(/\s+/)[0]}'`);
  }return output.join('\n'); }
  private bag(n:string){const v=this.vars.get(n);if(!v)throw new Error(`Undefined alias: ${n}`);return v;}
  private index(n:string,col:string){const ix=this.schemas.get(n)?.indexOf(col);return ix!==undefined&&ix>=0?ix:Number(col.replace(/^\$?/,''))||0;}
  private cast(v:string,t:string):unknown {if(t==='int'||t==='long')return Number.parseInt(v,10);if(t==='float'||t==='double')return Number(v);if(t==='boolean')return v==='true';return v;}
  private compare(a:unknown,b:unknown,op:string){switch(op){case '==':return a===b;case '!=':return a!==b;case '>':return Number(a)>Number(b);case '<':return Number(a)<Number(b);case '>=':return Number(a)>=Number(b);default:return Number(a)<=Number(b);}}
}
