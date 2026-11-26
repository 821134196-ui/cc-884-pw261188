// 一键拉起 上游 / 影子 / 代理 三个进程，Ctrl-C 时一起退出。
import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import path from 'node:path';

const here = path.dirname(fileURLToPath(import.meta.url));
const children = [
  ['origin', path.join(here, 'origin.mjs')],
  ['shadow', path.join(here, 'shadow.mjs')],
  ['proxy', path.join(here, 'proxy.mjs')],
];

const procs = children.map(([name, file]) => {
  const p = spawn(process.execPath, [file], { stdio: ['ignore', 'pipe', 'pipe'] });
  p.stdout.on('data', (d) => process.stdout.write(`[${name}] ${d}`));
  p.stderr.on('data', (d) => process.stderr.write(`[${name}] ${d}`));
  p.on('exit', (code) => {
    if (code !== null && code !== 0) console.error(`[start-all] ${name} 退出码 ${code}`);
  });
  return p;
});

function shutdown() {
  for (const p of procs) p.kill('SIGTERM');
  setTimeout(() => process.exit(0), 300);
}
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
