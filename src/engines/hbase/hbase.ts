type Cell={value:string;timestamp:number};
export type HBaseTable={families:Set<string>;rows:Map<string,Map<string,Cell>>;disabled:boolean};
export class HBaseEngine {
  readonly tables=new Map<string,HBaseTable>();private clock=0;
  execute(command:string):string{
    const q=command.trim().replace(/;$/,'');if(!q)return '';const m=/^(\w+)\s*([\s\S]*)$/.exec(q);if(!m)return 'ERROR: ParseException';
    const op=m[1]!.toLowerCase(),args=(m[2]!.match(/'(?:[^'\\]|\\.)*'|"(?:[^"\\]|\\.)*"|[^,\s]+/g)??[]).map(x=>x.replace(/^['"]|['"]$/g,'')),name=args[0],table=name?this.tables.get(name):undefined;
    if(op==='help')return 'create, list, put, get, scan, count, delete, deleteall, disable, enable, drop, exists, exit';
    if(op==='list'){const names=[...this.tables.keys()].sort();return `TABLE\n${names.join('\n')}${names.length?'\n':''}${names.length} row(s) in 0.0400 seconds`;}
    if(op==='create'){if(!name) return 'ERROR: Usage: create <table>, <column family>';if(table)return `ERROR: Table already exists: ${name}!`;const families=new Set(args.slice(1));if(!families.size)return 'ERROR: At least one column family is required';this.tables.set(name,{families,rows:new Map(),disabled:false});return '0 row(s) in 0.2400 seconds';}
    if(op==='exists')return table?`Table ${name} does exist`:`Table ${name} does not exist`;
    if(!table)return `ERROR: Unknown table ${name}!`;
    if(op==='put'){const [row,column,value]=args.slice(1);if(!row||!column||value===undefined)return 'ERROR: Usage: put <table>, <row>, <family:qualifier>, <value>';const family=column.split(':')[0]!;if(!table.families.has(family))return `ERROR: Unknown column family ${family}`;const cells=table.rows.get(row)??new Map<string,Cell>();cells.set(column,{value,timestamp:1_700_000_000_000+(++this.clock)});table.rows.set(row,cells);return '0 row(s) in 0.2400 seconds';}
    if(op==='get'){const row=args[1],cells=row?table.rows.get(row):undefined;return this.formatRow(row??'',cells);}
    if(op==='scan'){const rows=[...table.rows].sort(([a],[b])=>a.localeCompare(b));if(!rows.length)return 'ROW\tCOLUMN+CELL\n0 row(s) in 0.0300 seconds';return `ROW\tCOLUMN+CELL\n${rows.map(([row,cells])=>this.formatRow(row,cells,false)).join('\n')}\n${rows.length} row(s) in 0.0300 seconds`;}
    if(op==='count')return `${table.rows.size} row(s) in 0.0300 seconds`;
    if(op==='delete'){const [row,column]=args.slice(1);if(!row)return 'ERROR: Usage: delete <table>, <row>, <column>';const cells=table.rows.get(row);if(column)cells?.delete(column);if(cells&&!cells.size)table.rows.delete(row);return '0 row(s) in 0.2400 seconds';}
    if(op==='deleteall'){if(!args[1])return 'ERROR: Usage: deleteall <table>, <row>';table.rows.delete(args[1]);return '0 row(s) in 0.2400 seconds';}
    if(op==='disable'){table.disabled=true;return '0 row(s) in 0.2400 seconds';}
    if(op==='enable'){table.disabled=false;return '0 row(s) in 0.2400 seconds';}
    if(op==='drop'){if(!table.disabled)return `ERROR: Table ${name} is enabled. Disable it first.`;this.tables.delete(name);return '0 row(s) in 0.2400 seconds';}
    return `ERROR: Unknown HBase shell command: ${op}`;
  }
  private formatRow(row:string,cells:Map<string,Cell>|undefined,summary=true):string{if(!cells?.size)return summary?'COLUMN\tCELL\n0 row(s) in 0.0200 seconds':'';const lines=[...cells].sort(([a],[b])=>a.localeCompare(b)).map(([column,cell])=>` ${row}\tcolumn=${column}, timestamp=${cell.timestamp}, value=${cell.value}`);return summary?`COLUMN\tCELL\n${lines.join('\n')}\n${lines.length} row(s) in 0.0300 seconds`:lines.join('\n');}
}
