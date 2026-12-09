import { drizzle } from 'drizzle-orm/pg-proxy';
import { kalamDriver } from '@kalamdb/orm';
import { getClient } from './kalam-client';

let db: ReturnType<typeof drizzle> | null = null;

export function getDb() {
  if (!db) {
    const client = getClient();
    if (!client) throw new Error('KalamDB client not initialized');
    db = drizzle(kalamDriver(client));
  }
  return db;
}

export function sqlWithInlineParams(sql: string, params: unknown[]): string {
  return sql.replace(/\$(\d+)/g, (placeholder, digits: string) => {
    const index = Number(digits);
    if (index < 1 || index > params.length) {
      return placeholder;
    }
    return sqlLiteral(params[index - 1]);
  });
}

function sqlLiteral(value: unknown): string {
  if (value === null || value === undefined) {
    return "NULL";
  }
  if (typeof value === "number" && Number.isFinite(value)) {
    return String(value);
  }
  if (typeof value === "boolean") {
    return value ? "TRUE" : "FALSE";
  }
  return `'${String(value).replace(/'/g, "''")}'`;
}
