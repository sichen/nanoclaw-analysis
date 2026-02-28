# NanoClaw 源代码详细分析报告

## 目录
1. [项目概述](#1-项目概述)
2. [架构设计](#2-架构设计)
3. [核心文件逐行分析](#3-核心文件逐行分析)
4. [安全模型](#4-安全模型)
5. [与 OpenClaw 对比](#5-与-openclaw-对比)

---

## 1. 项目概述

### 1.1 项目定位
NanoClaw 是 OpenClaw 的轻量级替代品，核心设计理念：
- **代码量**: ~4,000 行（OpenClaw 的 1%）
- **架构**: 单进程 + 容器隔离
- **安全**: OS 级容器隔离（非应用级权限检查）

### 1.2 核心特性
- WhatsApp/Telegram/Discord/Slack/Signal 集成
- 每个群组独立容器 + 独立文件系统
- 定时任务调度
- Agent Swarms（多代理协作）
- 基于 Claude Agent SDK

---

## 2. 架构设计

### 2.1 数据流架构
```
WhatsApp (baileys) → SQLite → Polling Loop → Container (Claude Agent SDK) → Response
```

### 2.2 核心组件
| 文件 | 职责 |
|------|------|
| `src/index.ts` | 主协调器：状态管理、消息循环、代理调用 |
| `src/channels/whatsapp.ts` | WhatsApp 连接、认证、收发消息 |
| `src/container-runner.ts` | 生成流式代理容器 |
| `src/group-queue.ts` | 每群组队列 + 全局并发控制 |
| `src/task-scheduler.ts` | 定时任务运行 |
| `src/db.ts` | SQLite 操作 |
| `src/ipc.ts` | IPC 监视器和任务处理 |
| `src/router.ts` | 消息格式化和出站路由 |

---

## 3. 核心文件逐行分析

### 3.1 src/index.ts - 主协调器

#### 导入部分 (第 1-20 行)
```typescript
import fs from 'fs';
import path from 'path';

import {
  ASSISTANT_NAME,
  IDLE_TIMEOUT,
  MAIN_GROUP_FOLDER,
  POLL_INTERVAL,
  TRIGGER_PATTERN,
} from './config.js';
```
**分析**: 
- 使用 ES Module 导入（.js 后缀表示编译后输出）
- 从 config.js 导入核心配置常量
- `TRIGGER_PATTERN`: 触发词模式（如 `@Andy`）

#### 状态变量 (第 22-30 行)
```typescript
let lastTimestamp = '';
let sessions: Record<string, string> = {};
let registeredGroups: Record<string, RegisteredGroup> = {};
let lastAgentTimestamp: Record<string, string> = {};
let messageLoopRunning = false;
```
**分析**:
- `lastTimestamp`: 全局最后处理的消息时间戳
- `sessions`: 每个群组的会话 ID 映射
- `registeredGroups`: 已注册群组的信息
- `lastAgentTimestamp`: 每个群组代理最后处理的时间戳（用于断点续传）
- `messageLoopRunning`: 防止重复启动消息循环的标志

#### 状态加载函数 (第 32-50 行)
```typescript
function loadState(): void {
  lastTimestamp = getRouterState('last_timestamp') || '';
  const agentTs = getRouterState('last_agent_timestamp');
  try {
    lastAgentTimestamp = agentTs ? JSON.parse(agentTs) : {};
  } catch {
    logger.warn('Corrupted last_agent_timestamp in DB, resetting');
    lastAgentTimestamp = {};
  }
  sessions = getAllSessions();
  registeredGroups = getAllRegisteredGroups();
  logger.info(
    { groupCount: Object.keys(registeredGroups).length },
    'State loaded',
  );
}
```
**分析**:
- 从 SQLite 数据库恢复状态
- 容错设计：如果 `last_agent_timestamp` 损坏，重置为空对象
- 使用结构化日志记录加载的群组数量

#### 群组注册 (第 52-75 行)
```typescript
function registerGroup(jid: string, group: RegisteredGroup): void {
  let groupDir: string;
  try {
    groupDir = resolveGroupFolderPath(group.folder);
  } catch (err) {
    logger.warn(
      { jid, folder: group.folder, err },
      'Rejecting group registration with invalid folder',
    );
    return;
  }

  registeredGroups[jid] = group;
  setRegisteredGroup(jid, group);

  // Create group folder
  fs.mkdirSync(path.join(groupDir, 'logs'), { recursive: true });

  logger.info(
    { jid, name: group.name, folder: group.folder },
    'Group registered',
  );
}
```
**分析**:
- `jid`: Jabber ID，WhatsApp 的群组标识符
- 验证群组文件夹路径有效性
- 创建 `logs` 子目录用于存储容器日志
- 使用事务性操作：先内存注册，再持久化到数据库

#### 获取可用群组 (第 77-95 行)
```typescript
export function getAvailableGroups(): AvailableGroup[] {
  const chats = getAllChats();
  const registeredJids = new Set(Object.keys(registeredGroups));

  return chats
    .filter((c) => c.jid !== '__group_sync__' && c.is_group)
    .map((c) => ({
      jid: c.jid,
      name: c.name,
      lastActivity: c.last_message_time,
      isRegistered: registeredJids.has(c.jid),
    }));
}
```
**分析**:
- 过滤掉系统同步消息 `__group_sync__`
- 只返回群组（非个人聊天）
- 按最近活动时间排序
- 标记是否已注册

#### 处理群组消息 - 核心函数 (第 97-180 行)
```typescript
async function processGroupMessages(chatJid: string): Promise<boolean> {
  const group = registeredGroups[chatJid];
  if (!group) return true;

  const channel = findChannel(channels, chatJid);
  if (!channel) {
    logger.warn({ chatJid }, 'No channel owns JID, skipping messages');
    return true;
  }

  const isMainGroup = group.folder === MAIN_GROUP_FOLDER;

  const sinceTimestamp = lastAgentTimestamp[chatJid] || '';
  const missedMessages = getMessagesSince(
    chatJid,
    sinceTimestamp,
    ASSISTANT_NAME,
  );

  if (missedMessages.length === 0) return true;
```
**分析**:
- 获取自上次代理处理以来的所有消息
- `ASSISTANT_NAME` 过滤：排除助手自己发送的消息
- 如果没有新消息，立即返回 true（表示处理完成）

```typescript
  // For non-main groups, check if trigger is required and present
  if (!isMainGroup && group.requiresTrigger !== false) {
    const hasTrigger = missedMessages.some((m) =>
      TRIGGER_PATTERN.test(m.content.trim()),
    );
    if (!hasTrigger) return true;
  }
```
**分析**:
- **触发词机制**: 非主群组需要 `@AssistantName` 触发
- 主群组（`MAIN_GROUP_FOLDER`）始终响应
- 可配置 `requiresTrigger: false` 禁用触发词要求

```typescript
  const prompt = formatMessages(missedMessages);

  // Advance cursor so the piping path in startMessageLoop won't re-fetch
  const previousCursor = lastAgentTimestamp[chatJid] || '';
  lastAgentTimestamp[chatJid] =
    missedMessages[missedMessages.length - 1].timestamp;
  saveState();
```
**分析**:
- `formatMessages`: 将消息数组格式化为代理可读的文本
- **游标机制**: 先更新游标再处理，防止重复处理
- `previousCursor`: 保存旧游标，出错时可回滚

```typescript
  // Track idle timer for closing stdin when agent is idle
  let idleTimer: ReturnType<typeof setTimeout> | null = null;

  const resetIdleTimer = () => {
    if (idleTimer) clearTimeout(idleTimer);
    idleTimer = setTimeout(() => {
      logger.debug(
        { group: group.name },
        'Idle timeout, closing container stdin',
      );
      queue.closeStdin(chatJid);
    }, IDLE_TIMEOUT);
  };
```
**分析**:
- **空闲超时机制**: 代理空闲时关闭容器 stdin
- 防止容器无限期等待输入
- 节省资源，允许容器优雅退出

```typescript
  await channel.setTyping?.(chatJid, true);
  let hadError = false;
  let outputSentToUser = false;

  const output = await runAgent(group, prompt, chatJid, async (result) => {
    if (result.result) {
      const raw =
        typeof result.result === 'string'
          ? result.result
          : JSON.stringify(result.result);
      // Strip <internal>...</internal> blocks
      const text = raw.replace(/<internal>[\s\S]*?<\/internal>/g, '').trim();
      logger.info({ group: group.name }, `Agent output: ${raw.slice(0, 200)}`);
      if (text) {
        await channel.sendMessage(chatJid, text);
        outputSentToUser = true;
      }
      resetIdleTimer();
    }
```
**分析**:
- `setTyping`: 显示"正在输入..."状态
- **流式输出**: 代理生成内容时实时发送给用户
- **内部标记过滤**: `<internal>...</internal>` 用于代理内部推理，不发送给用户
- 限制日志长度为 200 字符，防止日志膨胀

```typescript
  await channel.setTyping?.(chatJid, false);
  if (idleTimer) clearTimeout(idleTimer);

  if (output === 'error' || hadError) {
    if (outputSentToUser) {
      logger.warn(
        { group: group.name },
        'Agent error after output was sent, skipping cursor rollback',
      );
      return true;
    }
    // Roll back cursor so retries can re-process
    lastAgentTimestamp[chatJid] = previousCursor;
    saveState();
    logger.warn(
      { group: group.name },
      'Agent error, rolled back message cursor for retry',
    );
    return false;
  }

  return true;
}
```
**分析**:
- **错误处理策略**: 
  - 如果已发送输出给用户，不回滚游标（防止重复发送）
  - 如果未发送输出，回滚游标允许重试
- 返回 `false` 表示处理失败，队列会重试

---

### 3.2 src/container-runner.ts - 容器运行器

#### 安全标记 (第 10-12 行)
```typescript
// Sentinel markers for robust output parsing (must match agent-runner)
const OUTPUT_START_MARKER = '---NANOCLAW_OUTPUT_START---';
const OUTPUT_END_MARKER = '---NANOCLAW_OUTPUT_END---';
```
**分析**:
- 使用标记符界定代理输出边界
- 防止容器日志污染代理输出
- 主机和容器必须匹配相同的标记

#### 构建卷挂载 (第 35-140 行)
```typescript
function buildVolumeMounts(
  group: RegisteredGroup,
  isMain: boolean,
): VolumeMount[] {
  const mounts: VolumeMount[] = [];
  const projectRoot = process.cwd();
  const groupDir = resolveGroupFolderPath(group.folder);

  if (isMain) {
    // Main gets the project root read-only
    mounts.push({
      hostPath: projectRoot,
      containerPath: '/workspace/project',
      readonly: true,
    });
    mounts.push({
      hostPath: groupDir,
      containerPath: '/workspace/group',
      readonly: false,
    });
  } else {
    // Other groups only get their own folder
    mounts.push({
      hostPath: groupDir,
      containerPath: '/workspace/group',
      readonly: false,
    });
```
**分析**:
- **主群组特权**: 可以读取整个项目代码（只读）
- **普通群组隔离**: 只能访问自己的文件夹
- 防止恶意/错误代码修改 NanoClaw 本身

```typescript
  // Per-group Claude sessions directory (isolated from other groups)
  const groupSessionsDir = path.join(
    DATA_DIR,
    'sessions',
    group.folder,
    '.claude',
  );
  fs.mkdirSync(groupSessionsDir, { recursive: true });
  
  // Enable agent swarms
  const settingsFile = path.join(groupSessionsDir, 'settings.json');
  if (!fs.existsSync(settingsFile)) {
    fs.writeFileSync(
      settingsFile,
      JSON.stringify(
        {
          env: {
            CLAUDE_CODE_EXPERIMENTAL_AGENT_TEAMS: '1',
            CLAUDE_CODE_ADDITIONAL_DIRECTORIES_CLAUDE_MD: '1',
            CLAUDE_CODE_DISABLE_AUTO_MEMORY: '0',
          },
        },
        null,
        2,
      ) + '\n',
    );
  }
```
**分析**:
- **会话隔离**: 每个群组有自己的 `.claude` 目录
- **Agent Swarms**: 启用 `CLAUDE_CODE_EXPERIMENTAL_AGENT_TEAMS`
- **记忆功能**: `CLAUDE_CODE_DISABLE_AUTO_MEMORY: '0'` 启用自动记忆

```typescript
  // Sync skills from container/skills/ into each group's .claude/skills/
  const skillsSrc = path.join(process.cwd(), 'container', 'skills');
  const skillsDst = path.join(groupSessionsDir, 'skills');
  if (fs.existsSync(skillsSrc)) {
    for (const skillDir of fs.readdirSync(skillsSrc)) {
      const srcDir = path.join(skillsSrc, skillDir);
      if (!fs.statSync(srcDir).isDirectory()) continue;
      const dstDir = path.join(skillsDst, skillDir);
      fs.cpSync(srcDir, dstDir, { recursive: true });
    }
  }
```
**分析**:
- **技能系统**: 从 `container/skills/` 同步到每个群组
- 技能是可复用的代理能力模块
- 用户可以通过 `/add-telegram` 等命令添加新技能

```typescript
  // Per-group IPC namespace
  const groupIpcDir = resolveGroupIpcPath(group.folder);
  fs.mkdirSync(path.join(groupIpcDir, 'messages'), { recursive: true });
  fs.mkdirSync(path.join(groupIpcDir, 'tasks'), { recursive: true });
  fs.mkdirSync(path.join(groupIpcDir, 'input'), { recursive: true });
  mounts.push({
    hostPath: groupIpcDir,
    containerPath: '/workspace/ipc',
    readonly: false,
  });
```
**分析**:
- **IPC 隔离**: 每个群组有自己的 IPC 目录
- 防止跨群组权限提升
- 子目录：`messages/`（消息）、`tasks/`（任务）、`input/`（输入）

#### 读取密钥 (第 142-150 行)
```typescript
/**
 * Read allowed secrets from .env for passing to the container via stdin.
 * Secrets are never written to disk or mounted as files.
 */
function readSecrets(): Record<string, string> {
  return readEnvFile(['CLAUDE_CODE_OAUTH_TOKEN', 'ANTHROPIC_API_KEY']);
}
```
**分析**:
- **密钥安全**: 通过 stdin 传递给容器，不落盘
- 只读取白名单中的密钥
- 防止容器通过挂载文件窃取密钥

#### 构建容器参数 (第 152-180 行)
```typescript
function buildContainerArgs(
  mounts: VolumeMount[],
  containerName: string,
): string[] {
  const args: string[] = ['run', '-i', '--rm', '--name', containerName];

  // Pass host timezone
  args.push('-e', `TZ=${TIMEZONE}`);

  // Run as host user so bind-mounted files are accessible
  const hostUid = process.getuid?.();
  const hostGid = process.getgid?.();
  if (hostUid != null && hostUid !== 0 && hostUid !== 1000) {
    args.push('--user', `${hostUid}:${hostGid}`);
    args.push('-e', 'HOME=/home/node');
  }

  for (const mount of mounts) {
    if (mount.readonly) {
      args.push(...readonlyMountArgs(mount.hostPath, mount.containerPath));
    } else {
      args.push('-v', `${mount.hostPath}:${mount.containerPath}`);
    }
  }

  args.push(CONTAINER_IMAGE);

  return args;
}
```
**分析**:
- `-i`: 交互模式，保持 stdin 打开
- `--rm`: 容器退出后自动删除
- `--user`: 以宿主机用户身份运行，避免权限问题
- `readonlyMountArgs`: 只读挂载使用 `:ro` 标志

#### 运行容器代理 (第 182-280 行)
```typescript
export async function runContainerAgent(
  group: RegisteredGroup,
  input: ContainerInput,
  onProcess: (proc: ChildProcess, containerName: string) => void,
  onOutput?: (output: ContainerOutput) => Promise<void>,
): Promise<'success' | 'error'> {
  const startTime = Date.now();

  const groupDir = resolveGroupFolderPath(group.folder);
  fs.mkdirSync(groupDir, { recursive: true });

  const mounts = buildVolumeMounts(group, input.isMain);
  const safeName = group.folder.replace(/[^a-zA-Z0-9-]/g, '-');
  const containerName = `nanoclaw-${safeName}-${Date.now()}`;
  const containerArgs = buildContainerArgs(mounts, containerName);

  logger.info(
    {
      group: group.name,
      containerName,
      mountCount: mounts.length,
      isMain: input.isMain,
    },
    'Spawning container agent',
  );
```
**分析**:
- 容器命名: `nanoclaw-{group}-{timestamp}`，确保唯一性
- 记录挂载数量和是否主群组，便于调试

---

## 4. 安全模型

### 4.1 多层隔离

| 层级 | 机制 | 目的 |
|------|------|------|
| 容器隔离 | Docker/Apple Container | 进程隔离 |
| 文件系统隔离 | 卷挂载（只读/读写） | 数据隔离 |
| IPC 隔离 | 每群组独立 IPC 目录 | 防止跨群组通信 |
| 会话隔离 | 每群组独立 .claude 目录 | 会话隔离 |
| 密钥隔离 | 内存传递（stdin） | 防止密钥泄露 |

### 4.2 主群组特权
- 读取项目代码（只读）
- 查看所有群组列表
- 管理定时任务
- 执行管理命令

### 4.3 普通群组限制
- 只能访问自己的文件夹
- 只能看到自己的消息
- 无法访问其他群组数据

---

## 5. 与 OpenClaw 对比

| 维度 | NanoClaw | OpenClaw |
|------|----------|----------|
| **代码量** | ~4,000 行 | ~400,000 行 |
| **架构** | 单进程 + 容器 | 多服务 + 插件系统 |
| **安全模型** | OS 级容器隔离 | 应用级权限检查 |
| **配置** | 无配置文件，代码即配置 | 复杂的 JSON/YAML 配置 |
| **扩展** | Claude Code skills | 插件系统 |
| **通道** | WhatsApp 为主 | 多通道原生支持 |
| **适用场景** | 个人用户 | 团队/企业 |

---

## 6. 核心设计亮点

### 6.1 游标机制
- 精确的消息处理位置跟踪
- 错误时自动回滚
- 防止重复处理

### 6.2 流式输出
- 实时发送代理生成内容
- 空闲超时自动关闭
- 内部推理标记过滤

### 6.3 技能系统
- 可复用的代理能力
- 通过 Claude Code 动态添加
- 保持代码简洁

### 6.4 Agent Swarms
- 实验性的多代理协作
- 通过环境变量启用
- 子代理编排

---

*报告生成时间: 2026-03-01*  
*分析基于 NanoClaw commit: main branch*