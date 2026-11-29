import { brotliCompressSync, constants } from "node:zlib";
import { file, Glob, write } from "bun";

const MIN_BYTES = 1024;
const glob = new Glob("**/*.{js,css,html,svg,json,txt}");

const compress = async (rel: string): Promise<number> => {
  const src = file(`dist/${rel}`);
  if (src.size <= MIN_BYTES) {
    return 0;
  }
  const raw = Buffer.from(await src.arrayBuffer());
  const br = brotliCompressSync(raw, {
    params: {
      [constants.BROTLI_PARAM_QUALITY]: 11,
      [constants.BROTLI_PARAM_SIZE_HINT]: raw.length,
    },
  });
  await write(`dist/${rel}.br`, br);
  return 1;
};

const counts = await Promise.all(
  [...glob.scanSync({ cwd: "dist", dot: true })].map(compress)
);
console.log(`compress: wrote ${counts.reduce((a, b) => a + b, 0)} .br files`);
