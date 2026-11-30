// The gateway shares the api's database schema. Copy it here and generate the gateway's own
// Prisma client (generating from ../api would write the client into api/node_modules instead).
const fs = require('fs');
const path = require('path');
const { execFileSync } = require('child_process');

const root = path.resolve(__dirname, '..');
const src = path.resolve(root, '../api/prisma/schema.prisma');
const destDir = path.join(root, 'prisma');
const dest = path.join(destDir, 'schema.prisma');

fs.mkdirSync(destDir, { recursive: true });
fs.copyFileSync(src, dest);

const prismaBin = require.resolve('prisma/build/index.js', { paths: [root] });
execFileSync(process.execPath, [prismaBin, 'generate', '--schema', dest], {
  cwd: root,
  stdio: 'inherit',
});
