import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { join, resolve } from 'node:path';
import { copyFile } from 'node:fs/promises';
import { thread, sql, publish } from './fixture.mjs';

export async function runFlutter({ api, scratch, token }, sdkDir, library, name, extra = {}) {
  const test = join(scratch, name + '_test.dart');
  await copyFile(new URL(name + '.dart.fixture', import.meta.url), test);

  const child = spawn('flutter', ['test', '--no-pub', '--reporter', 'expanded', test], {
    cwd: resolve(sdkDir),
    env: {
      ...process.env,
      BRIDGE: resolve(library),
      API: api,
      QUERY: thread,
      TOKEN: token,
      SAVE: join(scratch, 'cp'),
      ...extra,
    },
    stdio: 'inherit',
  });
  if ((await once(child, 'exit'))[0] !== 0) throw Error(name + ' failed');
}

export async function coldRestart(ctx, sdkDir, library) {
  const run = () => runFlutter(ctx, sdkDir, library, 'resume');
  await run();
  await publish('group1', 2);
  await publish('other', 2);
  await sql(
    "UPDATE masky.shared_messages SET body='edited', message_revision=3 WHERE message_id='group12'",
  );
  await sql("DELETE FROM masky.shared_messages WHERE message_id='group11'");
  await run();
}
