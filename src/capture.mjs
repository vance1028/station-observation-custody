import { readFile } from 'node:fs/promises';
import { once } from 'node:events';
import { pathToFileURL } from 'node:url';

const fixtures = new URL('../fixtures/', import.meta.url);

export async function readCapture(folder = fixtures) {
  const source = await readFile(new URL('frames.ndjson', folder), 'utf8');
  return source.split(/\r?\n/u).filter(Boolean).map(line => JSON.parse(line));
}

export async function writeCapture(frames, stream) {
  for (const frame of frames) {
    if (!stream.write(JSON.stringify(frame) + '\n')) {
      await once(stream, 'drain');
    }
  }
}

async function main(mode = 'inspect') {
  const frames = await readCapture();
  if (mode === 'stream') {
    await writeCapture(frames, process.stdout);
    return;
  }
  if (mode !== 'inspect') {
    throw new Error('请使用 inspect 或 stream');
  }
  const kinds = [...new Set(frames.map(frame => frame.kind))].sort();
  console.log(`已读取 ${frames.length} 条合成来件。`);
  console.log('来件类别 ' + kinds.join('、'));
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main(process.argv[2]).catch(error => {
    console.error(error.message);
    process.exitCode = 1;
  });
}
