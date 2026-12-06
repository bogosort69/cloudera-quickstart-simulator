export function tokenize(input: string): string[] {
  const out: string[] = []; let value = '', quote = '', escaped = false;
  for (const ch of input.trim()) {
    if (escaped) { value += ch; escaped = false; continue; }
    if (ch === '\\' && quote !== "'") { escaped = true; continue; }
    if (quote) { if (ch === quote) quote = ''; else value += ch; continue; }
    if (ch === '"' || ch === "'") { quote = ch; continue; }
    if (/\s/.test(ch)) { if (value) { out.push(value); value = ''; } continue; } value += ch;
  }
  if (quote) throw new Error('Unterminated quoted string'); if (escaped) value += '\\'; if (value) out.push(value); return out;
}
