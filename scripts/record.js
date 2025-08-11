const { EventSource } = require('eventsource');
const fs = require('fs');
const path = require('path');
const { URL } = require('url');

// ------------------- 配置 -------------------
// 原硬编码参数（保留不删除，仅供参考）
// const SSE_URL = 'https://pre-magic-hello.alibaba-inc.com/test/nobuc/api/chat';
// const OUTPUT_FILE = 'recorded_stream.jsonl';
// ------------------------------------------

// 从配置文件加载（支持 --config path 或默认 ./config.json）
function resolveConfigPath() {
  const argEq = process.argv.find(arg => arg.startsWith('--config='));
  if (argEq) return argEq.split('=')[1];
  const idx = process.argv.indexOf('--config');
  if (idx !== -1 && process.argv[idx + 1]) return process.argv[idx + 1];
  return 'config.json';
}

function loadConfig(configPath) {
  const absPath = path.isAbsolute(configPath) ? configPath : path.join(process.cwd(), configPath);
  if (!fs.existsSync(absPath)) {
    throw new Error(`未找到配置文件: ${absPath}`);
  }
  const rawText = fs.readFileSync(absPath, 'utf-8');
  const cfg = JSON.parse(rawText);
  if (!cfg.url) throw new Error('配置缺少 url 字段');
  return {
    url: cfg.url,
    method: (cfg.method || 'GET').toUpperCase(),
    headers: cfg.headers || {},
    body: cfg.body || null,
    outputDir: cfg.outputDir || 'recorded_data',
  };
}

function formatTimestamp(date) {
  const pad = n => String(n).padStart(2, '0');
  return (
    date.getFullYear().toString() +
    pad(date.getMonth() + 1) +
    pad(date.getDate()) +
    '_' +
    pad(date.getHours()) +
    pad(date.getMinutes()) +
    pad(date.getSeconds())
  );
}

function buildOutputFilePath(urlString, outputDir) {
  const u = new URL(urlString);
  const base = `${u.host}${u.pathname}`
    .replace(/\/+$/g, '')
    .replace(/^\/+/, '')
    .replace(/[^\w\-]+/g, '_');
  const ts = formatTimestamp(new Date());
  const fileName = `${base}_${ts}.jsonl`;
  const dir = path.isAbsolute(outputDir) ? outputDir : path.join(process.cwd(), outputDir);
  if (!fs.existsSync(dir)) fs.mkdirSync(dir, { recursive: true });
  return path.join(dir, fileName);
}

const config = loadConfig(resolveConfigPath());
const SSE_URL = config.url;
const OUTPUT_FILE = buildOutputFilePath(SSE_URL, config.outputDir);

console.log(`正在连接到 SSE 接口: ${SSE_URL}`);
console.log(`录制结果将保存到: ${OUTPUT_FILE}`);

// 不清空：每次录制生成新文件名，避免覆盖
// 若你仍希望在目标文件已存在时先清空，可解注以下旧逻辑：
// if (fs.existsSync(OUTPUT_FILE)) {
//   fs.unlinkSync(OUTPUT_FILE);
// }

// 创建请求头（使用普通对象，兼容 Node 环境与库期望）
const headers = {
  Accept: 'text/event-stream',
  'Content-Type': 'application/json',
  Connection: 'keep-alive',
  'Cache-Control': 'no-cache',
  ...config.headers,
};

// 创建请求体
const raw = config.body ? JSON.stringify(config.body) : undefined;

// 创建请求选项（供 fetch 使用；注：原生 EventSource 标准不支持 POST）
const requestOptions = {
  method: config.method || 'POST',
  headers,
  body: raw,
  redirect: 'follow',
};

// ========== 基于 fetch 的 SSE 录制实现（支持 POST） ==========
async function recordSSEWithFetch(url, options) {
  const response = await fetch(url, options);
  if (!response.ok) {
    throw new Error(`请求失败: ${response.status} ${response.statusText}`);
  }

  const reader = response.body.getReader();
  const decoder = new TextDecoder();

  let buffer = '';
  let lastTimestamp = Date.now();
  let isFirstMessage = true;

  console.log('连接成功！开始录制...');
  try {
    // 读取流式数据
    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      buffer += decoder.decode(value, { stream: true });

      // 按行拆分并处理完整行，保留未完结的半行
      const lines = buffer.split(/\r?\n/);
      buffer = lines.pop() ?? '';

      let eventDataLines = [];
      for (const line of lines) {
        if (line.startsWith('data:')) {
          eventDataLines.push(line.slice(5).trimStart());
        } else if (line === '') {
          // 事件块结束，输出
          if (eventDataLines.length > 0) {
            const now = Date.now();
            const delay = isFirstMessage ? 0 : now - lastTimestamp;
            isFirstMessage = false;
            const data = eventDataLines.join('\n');
            const record = { delay, data };
            fs.appendFileSync(OUTPUT_FILE, JSON.stringify(record) + '\n');
            console.log(`已录制一条消息，延迟: ${delay}ms, 数据: ${String(data).substring(0, 50)}...`);
            lastTimestamp = now;
            eventDataLines = [];
          }
        } else if (!line.startsWith('event:') && !line.startsWith('id:') && !line.startsWith(':')) {
          // 遇到其他字段（或纯文本行），若之前已在收集 data，则当做续行
          if (eventDataLines.length > 0) {
            eventDataLines.push(line);
          }
        }
      }
    }

    // 处理缓冲区剩余的事件
    if (buffer.length > 0) {
      const now = Date.now();
      const delay = isFirstMessage ? 0 : now - lastTimestamp;
      const record = { delay, data: buffer };
      fs.appendFileSync(OUTPUT_FILE, JSON.stringify(record) + '\n');
      console.log(`已录制一条消息(尾部缓冲)，延迟: ${delay}ms, 数据: ${buffer.substring(0, 50)}...`);
    }
  } catch (err) {
    console.error('发生错误:', err);
  } finally {
    console.log('连接关闭或发生错误，停止录制。');
  }
}

// ========== 若需要或环境允许，可切换为原 EventSource 方式（仅 GET） ==========
// 以下保留原实现，不删除，仅注释说明其只支持 GET，且大多数情况下无法携带 POST body。
// const eventSource = new EventSource(SSE_URL, { headers });
// let lastTimestamp = Date.now();
// let isFirstMessage = true;
// eventSource.onopen = () => {
//   console.log('连接成功！开始录制...');
//   lastTimestamp = Date.now();
// };
// eventSource.onmessage = event => {
//   const now = Date.now();
//   const delay = isFirstMessage ? 0 : now - lastTimestamp;
//   isFirstMessage = false;
//   const record = { delay, data: event.data };
//   fs.appendFileSync(OUTPUT_FILE, JSON.stringify(record) + '\n');
//   console.log(`已录制一条消息，延迟: ${delay}ms, 数据: ${event.data.substring(0, 50)}...`);
//   lastTimestamp = now;
// };
// eventSource.onerror = err => {
//   if (err) console.error('发生错误:', err);
//   console.log('连接关闭或发生错误，停止录制。');
//   eventSource.close();
// };

// 默认走 fetch 方案（支持 POST）
recordSSEWithFetch(SSE_URL, requestOptions).catch(err => {
  console.error('录制失败:', err);
});
