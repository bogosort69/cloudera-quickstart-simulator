export type Entry = { kind: 'dir'; mode: string; owner: string; modified: number } | { kind: 'file'; data: string; mode: string; owner: string; modified: number; replication: number; blockSize: number };
export class VirtualHdfs {
  readonly entries = new Map<string, Entry>();
  constructor() { this.entries.set('/', { kind: 'dir', mode: 'rwxr-xr-x', owner: 'cloudera:cloudera', modified: 0 }); }
  normalize(path: string, cwd = '/'): string {
    const parts = (path.startsWith('/') ? path : `${cwd}/${path}`).split('/').filter(Boolean), out: string[] = [];
    for (const part of parts) { if (part === '..') out.pop(); else if (part !== '.') out.push(part); }
    return `/${out.join('/')}`;
  }
  private parent(path: string): string { const i = path.lastIndexOf('/'); return i === 0 ? '/' : path.slice(0, i); }
  mkdir(path: string, recursive = false): void {
    const p = this.normalize(path); if (p === '/') return; if (this.entries.has(p)) { if (recursive) return; throw new Error(`mkdir: \`${p}\`: File exists`); }
    const parent = this.parent(p); if (!this.entries.has(parent)) { if (!recursive) throw new Error(`mkdir: \`${p}\`: No such file or directory`); this.mkdir(parent, true); }
    if (this.entries.get(parent)?.kind !== 'dir') throw new Error(`mkdir: \`${parent}\`: Not a directory`);
    this.entries.set(p, { kind: 'dir', mode: 'rwxr-xr-x', owner: 'cloudera:cloudera', modified: Date.now() });
  }
  write(path: string, data: string, replication = 3): void {
    const p = this.normalize(path); if (!this.entries.has(this.parent(p))) throw new Error(`put: \`${p}\`: No such file or directory`);
    if (this.entries.get(p)?.kind === 'dir') throw new Error(`put: \`${p}\`: Is a directory`);
    this.entries.set(p, { kind: 'file', data, mode: 'rw-r--r--', owner: 'cloudera:cloudera', modified: Date.now(), replication, blockSize: 128 * 1024 * 1024 });
  }
  read(path: string): string { const p = this.normalize(path), entry = this.entries.get(p); if (!entry) throw new Error(`cat: \`${p}\`: No such file or directory`); if (entry.kind === 'dir') throw new Error(`cat: \`${p}\`: Is a directory`); return entry.data; }
  remove(path: string, recursive = false): void {
    const p = this.normalize(path), entry = this.entries.get(p); if (!entry) throw new Error(`rm: \`${p}\`: No such file or directory`);
    if (entry.kind === 'dir') { const children = [...this.entries.keys()].filter(k => k !== p && k.startsWith(`${p}/`)); if (children.length && !recursive) throw new Error(`rm: \`${p}\`: Directory is not empty`); for (const key of children.sort((a,b)=>b.length-a.length)) this.entries.delete(key); }
    this.entries.delete(p);
  }
  list(path = '/'): string[] { const p = this.normalize(path), e = this.entries.get(p); if (!e) throw new Error(`ls: \`${p}\`: No such file or directory`); if (e.kind === 'file') return [p.split('/').at(-1)!]; return [...this.entries.keys()].filter(k => k !== p && this.parent(k) === p).map(k => `${k.split('/').at(-1)}${this.entries.get(k)?.kind === 'dir' ? '/' : ''}`).sort(); }
  toJSON(): [string, Entry][] { return [...this.entries.entries()]; }
  static fromJSON(value: [string, Entry][]): VirtualHdfs { const fs = new VirtualHdfs(); fs.entries.clear(); for (const pair of value) fs.entries.set(...pair); return fs; }
}
