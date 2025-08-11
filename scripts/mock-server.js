const express = require('express');
const fs = require('fs');
const path = require('path');
const readline = require('readline');
const cors = require('cors');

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
  const mockCfg = cfg.mock || {};
  return {
    port: mockCfg.port || 3000,
    endpoint: mockCfg.endpoint || '/sse-mock',
    recordFile: mockCfg.recordFile || 'recorded_data/recorded_stream.jsonl',
  };
}

function resolvePathMaybeRelative(p) {
  return path.isAbsolute(p) ? p : path.join(process.cwd(), p);
}

function findLatestJsonl(dirPath) {
  const absDir = resolvePathMaybeRelative(dirPath);
  if (!fs.existsSync(absDir)) return null;
  const files = fs
    .readdirSync(absDir)
    .filter(f => f.endsWith('.jsonl'))
    .map(f => ({ name: f, full: path.join(absDir, f) }))
    .filter(f => fs.statSync(f.full).isFile());
  if (files.length === 0) return null;
  files.sort((a, b) => fs.statSync(b.full).mtimeMs - fs.statSync(a.full).mtimeMs);
  return files[0].full;
}

const config = loadConfig(resolveConfigPath());
const CONFIG_PORT = config.port;
const CONFIG_ENDPOINT = config.endpoint;
let CONFIG_RECORD_FILE = config.recordFile;

// 支持使用 'latest' 指定为最近的录制文件
if (CONFIG_RECORD_FILE === 'latest' || CONFIG_RECORD_FILE === 'LATEST') {
  const latest = findLatestJsonl('recorded_data');
  if (!latest) {
    throw new Error('未找到任何可用的录制文件，请先执行录制或在 config.mock.recordFile 指定路径');
  }
  CONFIG_RECORD_FILE = latest;
}
const ABS_RECORD_FILE = resolvePathMaybeRelative(CONFIG_RECORD_FILE);
if (!fs.existsSync(ABS_RECORD_FILE)) {
  throw new Error(`指定的录制文件不存在: ${ABS_RECORD_FILE}`);
}

const app = express();
app.use(cors()); // 允许跨域请求，方便前端项目调用

app.get(CONFIG_ENDPOINT, (req, res) => {
  console.log('客户端已连接，准备开始推送模拟 SSE 数据...');

  // 设置 SSE 响应头
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');
  res.flushHeaders(); // 立即发送 headers

  const fileStream = fs.createReadStream(ABS_RECORD_FILE);
  const rl = readline.createInterface({
    input: fileStream,
    crlfDelay: Infinity,
  });

  // 逐行读取录制文件并按时间间隔发送
  const processLine = async line => {
    try {
      const record = JSON.parse(line);

      // 等待录制时的延迟时间
      await new Promise(resolve => setTimeout(resolve, record.delay));

      // 向客户端发送数据
      // SSE 格式为 "data: <json_string>\n\n"
      res.write(`data: ${record.data}\n\n`);
      console.log(`已发送数据 (延迟 ${record.delay}ms): ${record.data.substring(0, 50)}...`);
    } catch (error) {
      console.error('处理行数据时出错:', error);
    }
  };

  const playback = async () => {
    for await (const line of rl) {
      await processLine(line);
    }
    console.log('所有数据已回放完毕。');
    res.end(); // 所有数据发送完毕，关闭连接
  };

  playback();

  req.on('close', () => {
    console.log('客户端已断开连接。');
    res.end();
  });
});

let activeServer = null; // 保留对 server 的引用，确保进程常驻
let keepAliveTimer = null; // 保持事件循环存活以便前台可见并可 Ctrl+C 终止

async function startServer(initialPort) {
  let currentPort = initialPort;
  while (true) {
    try {
      await new Promise((resolve, reject) => {
        const server = app.listen(currentPort, () => {
          // 监听成功
          server.removeAllListeners('error');
          activeServer = server;
          server.on('close', () => {
            console.log(`服务器已关闭: http://localhost:${currentPort}${CONFIG_ENDPOINT}`);
          });
          resolve();
        });
        server.on('error', err => {
          if (err && err.code === 'EADDRINUSE') {
            console.warn(`端口 ${currentPort} 被占用，尝试使用端口 ${currentPort + 1} ...`);
            currentPort += 1;
            // 关闭并重试下一个端口
            try {
              server.close();
            } catch (e) {
              /* noop */
            }
            reject(err);
          } else {
            console.error('服务器发生错误:', err);
            reject(err);
          }
        });
      });

      // 成功后打印实际端口并返回
      console.log('SSE 模拟服务器已启动!');
      console.log(`读取文件: ${ABS_RECORD_FILE}`);
      console.log(`请让你的前端项目连接到: http://localhost:${currentPort}${CONFIG_ENDPOINT}`);
      // 确保进程保持前台常驻，可通过 Ctrl+C 终止
      if (!keepAliveTimer) {
        keepAliveTimer = setInterval(() => {}, 1 << 30);
      }
      return;
    } catch (err) {
      if (err && err.code === 'EADDRINUSE') {
        currentPort += 1;
        continue;
      }
      console.error('服务器发生错误:', err);
      // 非端口占用错误，直接退出
      process.exit(1);
    }
  }
}

startServer(CONFIG_PORT);

// 支持 Ctrl+C 友好退出
process.on('SIGINT', () => {
  console.log('\n收到中断信号 (Ctrl+C)，正在关闭服务器...');
  if (keepAliveTimer) {
    clearInterval(keepAliveTimer);
    keepAliveTimer = null;
  }
  if (activeServer) {
    try {
      activeServer.close(() => {
        process.exit(0);
      });
    } catch (e) {
      process.exit(0);
    }
  } else {
    process.exit(0);
  }
});
