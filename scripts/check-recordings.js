#!/usr/bin/env node
'use strict';
const { execFileSync } = require('node:child_process');
try {
  const paths = execFileSync('git', ['ls-files', '--cached', '-z'], { encoding: 'utf8' }).split('\0');
  const blocked = paths.some(p => p === 'recorded_data' || p.startsWith('recorded_data/') || p.toLowerCase().endsWith('.jsonl'));
  if (blocked) {
    console.error('Commit blocked: recording paths are present in the Git index. Unstage/remove them from tracking; do not print or upload recording contents.');
    process.exitCode = 1;
  } else {
    console.log('Recording-path check passed.');
  }
} catch {
  console.error('Recording-path check failed: unable to inspect the Git index.');
  process.exitCode = 1;
}
