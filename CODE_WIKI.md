# AgentSkillOS Code Wiki

> 版本: 0.1.0 | 许可证: MIT | Python: 3.10+

---

## 目录

- [1. 项目概述](#1-项目概述)
- [2. 项目架构总览](#2-项目架构总览)
- [3. 目录结构](#3-目录结构)
- [4. 核心模块详解](#4-核心模块详解)
  - [4.1 入口与配置层](#41-入口与配置层)
  - [4.2 技能管理器 (Manager)](#42-技能管理器-manager)
  - [4.3 编排引擎 (Orchestrator)](#43-编排引擎-orchestrator)
  - [4.4 Web UI 层](#44-web-ui-层)
  - [4.5 工作流与批处理层 (Workflow)](#45-工作流与批处理层-workflow)
  - [4.6 基准评测系统 (Benchmark)](#46-基准评测系统-benchmark)
- [5. 关键类与接口说明](#5-关键类与接口说明)
- [6. 关键函数说明](#6-关键函数说明)
- [7. 模块依赖关系](#7-模块依赖关系)
- [8. 设计模式](#8-设计模式)
- [9. 数据流与调用链](#9-数据流与调用链)
- [10. 项目运行方式](#10-项目运行方式)
- [11. 扩展指南](#11-扩展指南)

---

## 1. 项目概述

**AgentSkillOS** 是一个面向 Agent 技能生态的操作系统，核心能力是从 200,000+ 技能中通过**检索 (Retrieval)** 和**编排 (Orchestration)** 构建 Agent 工作流。项目解决的核心问题是：当技能数量庞大时，如何发现任务相关的技能，并将多个技能编排为可执行的流水线。

### 核心特性

| 特性 | 说明 |
|------|------|
| 🔍 技能搜索与发现 | 通过能力树 (Capability Tree) 层次化组织技能，LLM 引导的粗到细搜索 |
| 🔗 技能编排 | 将多个技能编排为 DAG 工作流，自动管理执行顺序、依赖和数据流 |
| 🖥️ GUI (Human-in-the-Loop) | 内置 Web UI，支持每一步人工干预 |
| ⭐ 高质量技能池 | 精选技能集合，基于 Claude 实现、GitHub Stars 和下载量筛选 |
| 📊 可观测性 | 每步追踪日志和元数据，便于调试和迭代 |
| 🧩 可扩展注册表 | 灵活的插件注册机制，轻松添加新技能/管理器/引擎 |
| 📈 基准评测 | 30 个多格式创意任务，5 个类别，Bradley-Terry 配对评估 |

---

## 2. 项目架构总览

```
                           ┌──────────┐
                           │  cli.py  │
                           └────┬─────┘
              ┌─────────────────┼──────────────────┐
              ▼                 │                   ▼
┌──────────────────────┐        │       ┌─────────────────────┐
│       web/           │        │       │     workflow/        │
│                      │        │       │                     │
│  app.py (server)     │        │       │  executor.py (CLI)  │
│  routes.py (WS+HTTP) │        │       │  batch.py           │
│  service.py          │        │       │  service.py         │
│  state.py (FSM)      │        │       │  loader.py (YAML)   │
│  visualizer.py       │        │       │  models.py          │
│  recipe.py           │        │       │  progress.py        │
│                      │        │       │  evaluation.py      │
└──────────┬───────────┘        │       └──────────┬──────────┘
           │                    │                  │
           ▼                    ▼                  ▼
┌──────────────────────────────────────────────────────────────┐
│                       共享后端 (Shared Backend)               │
│                                                              │
│  ┌─────────────────────┐    ┌──────────────────────────────┐ │
│  │     manager/        │    │       orchestrator/          │ │
│  │                     │    │                              │ │
│  │  registry.py        │    │  registry.py                 │ │
│  │  base.py (Protocol) │    │  base.py (Protocol)          │ │
│  │                     │    │                              │ │
│  │  tree/              │    │  dag/                        │ │
│  │    builder.py       │    │    engine.py (SkillOrch.)    │ │
│  │    searcher.py      │    │    graph.py  throttler.py    │ │
│  │    layered_searcher │    │    skill_registry.py         │ │
│  │    layer_processor  │    │    prompts.py                │ │
│  │    dormant_searcher │    │                              │ │
│  │    dormant_indexer  │    │  direct/                     │ │
│  │    scheduled_updater│    │    engine.py (DirectEngine)  │ │
│  │    user_prefs.py    │    │                              │ │
│  │    models.py        │    │  freestyle/                  │ │
│  │    skill_scanner.py │    │    engine.py (FreestyleEng.) │ │
│  │    prompts.py       │    │                              │ │
│  │    visualizer.py    │    │  runtime/                    │ │
│  │                     │    │    client.py (SkillClient)   │ │
│  │  direct/            │    │    run_context.py            │ │
│  │    (DirectManager)  │    │    models.py  prompts.py     │ │
│  │                     │    │    async_utils.py            │ │
│  │  vector/            │    │                              │ │
│  │    indexer.py       │    │  visualizers/                │ │
│  │    searcher.py      │    │    protocol.py               │ │
│  └─────────────────────┘    │    web_visualizer.py         │ │
│                             │    null_visualizer.py         │ │
│  cache.py (LiteLLM缓存)     └──────────────────────────────┘ │
│  config.py (三级配置)                                       │
│  constants.py (技能组、演示任务、工具)                        │
│  logging_config.py (Loguru日志)                             │
└──────────────────────────────────────────────────────────────┘
```

**四条执行路径:**

| 路径 | 入口 | 说明 |
|------|------|------|
| Web 路径 | `cli.py` → `web/app` → `routes` → `service` | 浏览器交互式执行 |
| 批处理路径 | `cli.py cli` → `workflow/executor` → `batch` → `service` | 无头并行执行 |
| 构建路径 | `cli.py build` → `manager.create_manager().build()` | 构建技能树/索引 |
| 更新层路径 | `cli.py update-layer` → `layer_processor` / `scheduled_updater` | 刷新活跃/休眠技能集 |

---

## 3. 目录结构

```
AgentSkillOS/
├── run.py                        # 项目启动入口
├── pyproject.toml                # 构建配置与依赖声明
├── .env.example                  # 环境变量模板
├── README.md / README_zh.md      # 项目说明
├── ARCHITECTURE.md               # 架构文档
│
├── src/                          # ── 核心源码 ──
│   ├── cli.py                    # CLI 入口 (argparse)
│   ├── config.py                 # 统一配置加载器 (三级优先级)
│   ├── constants.py              # 静态常量 (技能组、演示任务)
│   ├── cache.py                  # LiteLLM 磁盘缓存初始化
│   ├── logging_config.py         # Loguru 日志配置
│   ├── unified_service.py        # 统一 WebUI 服务 (旧版兼容)
│   │
│   ├── manager/                  # ── 技能发现与索引 ──
│   │   ├── __init__.py           # 导出 create_manager, list_plugins
│   │   ├── base.py               # BaseManager Protocol + RetrievalResult
│   │   ├── registry.py           # @register_manager + pkgutil 自动发现
│   │   ├── tree/                 # "tree" 管理器 — LLM 引导的树搜索
│   │   │   ├── __init__.py       # TreeManager + UI_CONTRIBUTION
│   │   │   ├── builder.py        # 队列式并行树构建器
│   │   │   ├── searcher.py       # 多级 LLM 搜索 (事件回调)
│   │   │   ├── layered_searcher.py   # 分层搜索器 — 活跃优先 + 休眠回退
│   │   │   ├── layer_processor.py    # 层后处理器 — 安装量/目录分层
│   │   │   ├── dormant_searcher.py   # 休眠技能向量搜索 (ChromaDB)
│   │   │   ├── dormant_indexer.py    # 休眠技能向量索引构建
│   │   │   ├── scheduled_updater.py  # 定时更新器 — 周期性刷新活跃/休眠集
│   │   │   ├── user_prefs.py         # 用户偏好 — 固定技能存储
│   │   │   ├── models.py             # TreeNode, Skill, DynamicTreeConfig
│   │   │   ├── skill_scanner.py      # 技能文件扫描器
│   │   │   ├── prompts.py            # LLM 提示词 (树操作)
│   │   │   └── visualizer.py         # 树可视化辅助
│   │   ├── direct/               # "direct" 管理器 — 返回全部技能
│   │   │   └── __init__.py       # DirectManager
│   │   └── vector/               # "vector" 管理器 — ChromaDB 向量搜索
│   │       ├── __init__.py       # VectorManager + UI_CONTRIBUTION
│   │       ├── indexer.py        # VectorIndexer — 扫描、嵌入、存储
│   │       └── searcher.py       # VectorSearcher — top-k 相似度查询
│   │
│   ├── orchestrator/             # ── 任务执行引擎 ──
│   │   ├── __init__.py           # 导出引擎 + 基础类型
│   │   ├── base.py               # ExecutionEngine Protocol + EngineRequest/ExecutionResult
│   │   ├── registry.py           # @register_engine + pkgutil 自动发现
│   │   ├── dag/                  # "dag" 引擎 — 计划 → 并行执行
│   │   │   ├── engine.py         # SkillOrchestrator (注册为 "dag")
│   │   │   ├── graph.py          # DependencyGraph (DAG 数据结构)
│   │   │   ├── skill_registry.py # SkillRegistry (技能加载)
│   │   │   ├── throttler.py      # ExecutionThrottler (并发控制)
│   │   │   └── prompts.py        # 计划器/执行器提示词
│   │   ├── direct/               # "no-skill" 引擎 — 单次 LLM 调用
│   │   │   └── engine.py         # DirectEngine (注册为 "no-skill")
│   │   ├── freestyle/            # "free-style" 引擎 — 无约束 Agent
│   │   │   └── engine.py         # FreestyleEngine (注册为 "free-style")
│   │   ├── runtime/              # 共享执行基础设施
│   │   │   ├── client.py         # SkillClient (封装 Claude Agent SDK)
│   │   │   ├── run_context.py    # RunContext — 隔离工作目录管理
│   │   │   ├── models.py         # SkillMetadata, NodeStatus, SDKMetrics 等
│   │   │   ├── prompts.py        # 直接/自由风格执行器提示词
│   │   │   └── async_utils.py    # create_tracked_task()
│   │   └── visualizers/          # 执行可视化
│   │       ├── __init__.py       # 导出
│   │       ├── protocol.py       # VisualizerProtocol
│   │       ├── null_visualizer.py # NullVisualizer (无头模式)
│   │       └── web_visualizer.py # OrchestratorState (数据模型)
│   │
│   ├── skill_orchestrator/       # ── 旧版编排器 (兼容层) ──
│   │   ├── orchestrator.py       # SkillOrchestrator (旧版)
│   │   ├── models.py             # 旧版数据模型
│   │   ├── skills.py             # 旧版技能加载
│   │   ├── graph.py              # 旧版 DAG
│   │   ├── client.py             # 旧版 SkillClient
│   │   ├── prompts.py            # 旧版提示词
│   │   ├── throttler.py          # 旧版节流器
│   │   ├── run_context.py        # 旧版运行上下文
│   │   ├── web_ui.py             # 旧版 Web 可视化
│   │   └── null_visualizer.py    # 旧版空可视化
│   │
│   ├── web/                      # ── Web UI (FastAPI + Alpine.js) ──
│   │   ├── __init__.py           # 模板组装器 (INCLUDE + SLOT 指令)
│   │   ├── app.py                # run_server() 入口
│   │   ├── routes.py             # HTTP + WebSocket 路由
│   │   ├── service.py            # WorkflowService
│   │   ├── state.py              # WorkflowPhase 状态机
│   │   ├── visualizer.py         # WebVisualizer (WebSocket 广播)
│   │   ├── recipe.py             # Recipe 模型 + 存储 + 推荐
│   │   ├── templates/            # Jinja-like 模板
│   │   └── static/js/            # 前端 JS
│   │
│   └── workflow/                 # ── 批处理 / 无头执行 ──
│       ├── __init__.py           # 导出
│       ├── service.py            # run_task() — 5 步流水线
│       ├── batch.py              # run_batch() — 并行批处理
│       ├── executor.py           # BatchExecutor — Rich 进度 CLI 适配器
│       ├── loader.py             # TaskLoader — YAML 配置加载
│       ├── models.py             # TaskRequest, BatchConfig, BatchResult 等
│       ├── progress.py           # BatchProgressManager
│       └── evaluation.py         # 评测管道 — 桥接 benchmark 评分
│
├── benchmark/                    # ── 基准评测系统 ──
│   ├── __init__.py               # 基准注册表 + 自动发现
│   ├── base.py                   # BenchmarkBase + BenchmarkMeta
│   ├── __main__.py               # CLI 入口
│   └── AgentSkillOS_bench/       # AgentSkillOS 基准实现
│       ├── orchestrator.py       # EvaluationOrchestrator
│       ├── registry.py           # 评估器注册
│       ├── types.py              # 评测类型定义
│       ├── evaluators/           # 评估器实现
│       ├── ranking/              # 排名系统 (Bradley-Terry)
│       ├── tasks/                # 任务 JSON 定义
│       ├── task_data/            # 任务附属数据
│       └── utils/                # 工具函数
│
├── config/                       # ── 配置文件 ──
│   ├── config.yaml               # 主配置
│   └── eval/                     # 评测批处理配置
│       ├── no-skill/             # 无技能基线配置
│       ├── skill-200/            # 200 技能配置
│       ├── skill-1000/           # 1000 技能配置
│       └── skill-10000/          # 10000 技能配置
│
├── data/                         # ── 数据文件 ──
│   ├── capability_trees/         # 能力树 (YAML + HTML)
│   └── skill_seeds/              # 精选技能集合 (~50)
│       └── <skill-name>/         # 每个技能一个目录
│           └── SKILL.md          # 技能定义文件
│
├── artifacts/                    # 演示用文件
├── assets/                       # 文档图片资源
├── docs/                         # 项目主页文档
└── scripts/                      # 运行脚本
```

---

## 4. 核心模块详解

### 4.1 入口与配置层

#### `run.py` — 项目启动入口

项目统一入口，添加项目路径到 `sys.path` 后调用 `cli.main()`。

#### `src/cli.py` — CLI 命令解析器

基于 `argparse` 实现，支持以下子命令：

| 子命令 | 函数 | 说明 |
|--------|------|------|
| (默认) / `webui` | `cmd_ui()` | 启动 Web UI |
| `build` | `cmd_build()` | 构建能力树 |
| `update-layer` | `cmd_update_layer()` | 更新活跃/休眠技能集 |
| `cli` | `cmd_run()` | 从 YAML 配置执行批处理任务 |

全局参数：`--config`, `--port`, `--manager`, `--orchestrator`, `--cc-profiles`

#### `src/config.py` — 统一配置加载器

**三级优先级**: CLI 参数 > 环境变量 (.env) > config.yaml > 默认值

核心类 `Config` 为单例模式，通过 `get_config()` 获取。关键配置数据类：

| 数据类 | 用途 |
|--------|------|
| `RetryConfig` | 重试策略 (base_delay, max_retries) |
| `TreeBuildConfig` | 树构建参数 (max_workers, caching, timeout) |
| `TreeSearchConfig` | 树搜索参数 (max_parallel, temperature) |
| `LayeringConfig` | 分层策略 (mode: disabled/directory/install-count) |
| `TreeManagerConfig` | Tree 管理器完整配置 |
| `DagOrchestratorConfig` | DAG 引擎配置 (node_timeout, max_concurrent, batch_auto_plan) |
| `FreestyleOrchestratorConfig` | Free-Style 引擎配置 |
| `DirectOrchestratorConfig` | Direct 引擎配置 |
| `RuntimeConfig` | 运行时配置 (model, execution_timeout) |
| `VectorManagerConfig` | Vector 管理器配置 |
| `DormantSearchConfig` | 休眠技能搜索配置 |

#### `src/constants.py` — 静态常量

- `SKILL_GROUPS`: 技能组配置列表 (skill_seeds, skill_200, skill_1000, skill_10000)
- `SKILL_GROUP_ALIASES`: 向后兼容别名
- `DEMO_TASKS`: Web UI 演示任务 (4 个: 前端调试、UI 设计、论文推广、猫咪梗视频)
- `DEFAULT_BASELINE_TOOLS`: 基线工具列表
- `TaskStatus`: 任务状态枚举

#### `src/cache.py` — LiteLLM 磁盘缓存

线程安全的双重检查锁定初始化，缓存目录 `.cache/litellm`，TTL 最少 1 年，大小限制 20GB。

#### `src/logging_config.py` — 日志配置

基于 Loguru，`InterceptHandler` 将 stdlib 日志路由到 loguru。支持动态调整控制台级别和文件日志。

---

### 4.2 技能管理器 (Manager)

Manager 层负责**技能的索引构建和检索**，采用插件注册机制。

#### 插件注册机制

```
@register_manager(name)  →  装饰器注册到 _managers 字典
pkgutil.iter_modules()   →  懒加载自动发现子包
create_manager(name)     →  工厂方法按名实例化
```

#### `BaseManager` Protocol

```python
class BaseManager(Protocol):
    def build(self, skills_dir, output_path, verbose, show_tree, generate_html) -> dict
    def search(self, query: str, verbose: bool) -> RetrievalResult
    def get_visual_data(self) -> Optional[dict]
    @property
    def visual_type(self) -> str  # "tree" | "list" | "none"
```

#### `RetrievalResult` 数据类

```python
@dataclass
class RetrievalResult:
    query: str
    selected_skills: list[dict]
    metadata: dict
```

#### 三种 Manager 实现

| Manager | 注册名 | 说明 |
|---------|--------|------|
| `TreeManager` | `"tree"` | LLM 引导的树搜索，支持活跃/休眠分层 |
| `DirectManager` | `"direct"` | 返回全部技能，无搜索 (配合 free-style 引擎) |
| `VectorManager` | `"vector"` | ChromaDB 向量相似度搜索 |

#### Tree Manager 核心组件

| 文件 | 类/函数 | 职责 |
|------|---------|------|
| `builder.py` | `TreeBuilder` | 队列式并行构建能力树 |
| `searcher.py` | `Searcher` | 多级 LLM 搜索，支持事件回调 |
| `layered_searcher.py` | `LayeredSearcher` | 活跃树优先搜索 + 休眠向量回退 |
| `layer_processor.py` | `LayerPostProcessor` | 将完整树拆分为 active_tree + dormant_index |
| `dormant_searcher.py` | `DormantVectorSearcher` | ChromaDB 向量搜索休眠技能 |
| `dormant_indexer.py` | `DormantIndexBuilder` | 构建休眠技能向量索引 |
| `scheduled_updater.py` | `ScheduledUpdater` | 周期性刷新活跃/休眠集 |
| `user_prefs.py` | `UserPreferences` | 用户固定技能存储 |
| `models.py` | `TreeNode`, `Skill`, `DynamicTreeConfig` | 数据模型 |
| `skill_scanner.py` | — | 技能文件扫描 |
| `prompts.py` | — | LLM 提示词 |

#### 分层技能管理策略

```
完整技能集 (200K+)
    │
    ▼ LayerPostProcessor
    ├── active_tree.yaml (活跃技能, ~10K)
    │       └── Searcher 搜索 (LLM 引导)
    └── dormant_index.yaml (休眠技能, ~190K)
            └── DormantVectorSearcher (ChromaDB 向量搜索)
                    │
                    ▼ LayeredSearcher
                    合并结果 → RetrievalResult
```

两种分层模式：
- **install-count**: 按安装量排名，Top-N 为活跃
- **directory**: 活跃/休眠技能在不同目录

---

### 4.3 编排引擎 (Orchestrator)

Orchestrator 层负责**任务执行策略**，同样采用插件注册机制。

#### `ExecutionEngine` Protocol

```python
class ExecutionEngine(Protocol):
    async def run(self, request: EngineRequest) -> ExecutionResult
```

#### `EngineRequest` / `ExecutionResult`

```python
@dataclass
class EngineRequest:
    task: str
    skills: list[str]
    files: Optional[list[str]]
    visualizer: Optional[object]
    copy_all_skills: bool
    allowed_tools: Optional[list[str]]

@dataclass
class ExecutionResult:
    status: str
    summary: str
    error: Optional[str]
    artifacts: list[str]
    metadata: dict
```

#### `EngineMeta` — 引擎元数据

```python
@dataclass(frozen=True)
class EngineMeta:
    label: str
    description: str
    show_in_review: bool
    execution_visual: str     # "graph" | "single"
    initial_phase: str        # "planning" | "executing"
    folder_mode: str | None
    aliases: tuple[str, ...]
```

#### 三种引擎实现

| 引擎 | 注册名 | 元数据 | 说明 |
|------|--------|--------|------|
| `SkillOrchestrator` | `"dag"` | label="DAG", visual="graph", phase="planning" | 计划 → 并行执行，DAG 可视化 |
| `FreestyleEngine` | `"free-style"` | label="Free-Style", visual="single", phase="executing" | Claude 自主决定使用技能 |
| `DirectEngine` | `"no-skill"` | label="Baseline", visual="single", phase="executing" | 仅基础工具，无技能 |

#### DAG 引擎执行流程

```
1. 加载技能 (SkillRegistry.find_by_names)
2. 生成执行计划 (LLM 生成 5 个候选 DAG 方案)
   ├── 0 个技能 → ClaudeDirect 节点
   ├── 1 个技能 → 单节点计划
   └── 多个技能 → LLM 规划多方案
3. 用户选择计划 (或自动选择)
4. 构建 DependencyGraph
5. 按阶段并行执行
   └── 每个节点在隔离的 SkillClient 会话中执行
6. 汇总结果
```

#### `SkillClient` — Claude Agent SDK 封装

```python
class SkillClient:
    DEFAULT_DISALLOWED_TOOLS = ["WebSearch", "WebFetch", "AskUserQuestion"]

    async def connect(initial_prompt)     # 初始化客户端
    async def execute(prompt) -> str      # 执行提示 (保持会话上下文)
    async def execute_with_metrics(prompt) -> tuple[str, dict]  # 带指标执行
    async def stream_execute(prompt)      # 流式执行
    async def disconnect()                # 断开连接
```

支持异步上下文管理器 (`async with`)，默认允许工具: `Skill, Bash, Read, Write, Glob, Grep, Edit`。

#### `DependencyGraph` — DAG 数据结构

核心方法：
- `add_node(node)` / `remove_node(node_id)`: 添加/删除节点
- `detect_cycle()`: DFS 环检测
- `topological_sort()`: 拓扑排序
- `get_execution_phases()`: 生成分层并行执行阶段
- `update_status(node_id, status)`: 更新节点状态
- `fail_node(node_id)`: 标记失败并级联跳过依赖节点
- `get_stats()`: 获取执行统计

#### `ExecutionThrottler` — 并发控制

- 信号量控制最大并发数
- 指数退避 + 抖动处理速率限制
- 自适应延迟乘子 (成功降低，失败增加)

#### `RunContext` — 隔离执行环境

每次执行创建独立的运行目录：
```
runs/{run_id}/
├── .claude/skills/    # 复制的技能
├── workspace/         # 节点输出目录
├── logs/              # 执行日志
├── meta.json          # 执行元数据
├── result.json        # 执行结果
└── plan.json          # 执行计划 (DAG 模式)
```

---

### 4.4 Web UI 层

基于 **FastAPI + Alpine.js** 的交互式 Web 界面。

#### `WorkflowPhase` 状态机

```
IDLE → SEARCHING → REVIEWING → PLANNING → EXECUTING → COMPLETE
                                ↘                    ↗
                                  →→→ ERROR →→→→→→→→→
```

#### `WebVisualizer` — WebSocket 广播

实现 `VisualizerProtocol`，将编排事件实时推送到浏览器：
- 日志缓冲批量发送 (50ms 间隔)
- 节点状态更新
- 计划选择等待
- 工作流阶段切换

#### `Recipe` 系统

```python
@dataclass
class Recipe:
    id: str
    name: str
    description: str
    original_prompt: str
    skill_ids: list[str]
    dag_plan: dict
    skill_group_id: str
    created_at: str
    usage_count: int
```

- `RecipeStore`: JSON 文件持久化存储
- `RecipeRecommender`: 基于 Embedding 余弦相似度的快速推荐

#### 模板组装

`web/__init__.py` 5 步组装最终 HTML：
1. 加载 `base.html` + `unified.html`
2. 填充 `<!-- SLOT:name -->` 标记
3. 递归解析 `<!-- INCLUDE:path -->` 指令 (最大深度 5)
4. 注入 JS: `core/*.js` → `modules/*.js` → `app-shell.js`
5. 填充基础占位符

#### JS Slice 系统

每个引擎的 JS 调用 `registerExecuteSlice(engineId, sliceFn)` 注册执行切片，`app-shell.js` 根据当前引擎委托执行方法。

---

### 4.5 工作流与批处理层 (Workflow)

无 UI 依赖的批处理执行系统。

#### `run_task()` — 5 步流水线

```
1. 解析技能组 → 获取 skill_dir
2. 发现技能 (如需)
3. 创建 RunContext
4. 通过注册表实例化引擎
5. 构建 EngineRequest 并执行
```

#### `run_batch()` — 异步并行批处理

基于 `asyncio.Semaphore` 的有界并发控制，支持回调：
- `on_task_start`: 任务开始
- `on_task_complete`: 任务完成
- `on_task_error`: 任务失败

#### `BatchExecutor` — CLI 适配器

- Rich 进度 UI
- 断点续跑 (`--resume`)
- 干跑模式 (`--dry-run`)
- SDK 指标聚合 (cost, tokens)
- 评测摘要

#### `TaskLoader` — 配置加载

支持三种任务来源：
1. **file**: JSON 任务文件引用
2. **dir**: 目录扫描 (glob 模式)
3. **inline**: 内联任务定义

额外支持 `benchmark://` URI 引用基准任务。

---

### 4.6 基准评测系统 (Benchmark)

#### 插件注册

与 Manager/Engine 相同的注册模式：`@register_benchmark(name)` + `pkgutil` 自动发现。

#### `BenchmarkBase`

```python
class BenchmarkBase:
    meta: BenchmarkMeta
    root: Path
    tasks_dir: Path    # root / "tasks"
    task_data_dir: Path  # root / "task_data"
```

#### `AgentSkillOS_bench`

30 个多格式创意任务，5 个类别：

| 类别 | 任务数 | 说明 |
|------|--------|------|
| data_computation | 6 | 数据计算 |
| document_creation | 6 | 文档创建 |
| motion_video | 6 | 动态视频 |
| visual_creation | 6 | 视觉创作 |
| web_interaction | 6 | Web 交互 |

评估器类型：`document_evaluators`, `file_evaluators`, `format_evaluators`, `numeric_evaluators`, `pddl_evaluators`

排名系统：Bradley-Terry 配对比较聚合。

---

## 5. 关键类与接口说明

### 核心协议 (Protocol)

| 类 | 文件 | 说明 |
|----|------|------|
| `BaseManager` | `manager/base.py` | 技能管理器接口: build + search |
| `ExecutionEngine` | `orchestrator/base.py` | 执行引擎接口: run(request) → result |
| `VisualizerProtocol` | `orchestrator/visualizers/protocol.py` | 可视化器接口: 7 个异步方法 |

### 核心数据类

| 类 | 文件 | 说明 |
|----|------|------|
| `RetrievalResult` | `manager/base.py` | 检索结果: query + selected_skills + metadata |
| `EngineRequest` | `orchestrator/base.py` | 引擎请求: task + skills + files + visualizer |
| `ExecutionResult` | `orchestrator/base.py` | 执行结果: status + summary + error + metadata |
| `EngineMeta` | `orchestrator/base.py` | 引擎元数据: label + description + visual + phase |
| `SkillMetadata` | `orchestrator/runtime/models.py` | 技能元数据: name + description + path + content |
| `SkillNode` | `orchestrator/runtime/models.py` | DAG 节点: id + name + depends_on + purpose + status |
| `ExecutionPhase` | `orchestrator/runtime/models.py` | 执行阶段: phase_number + nodes + mode |
| `NodeExecutionResult` | `orchestrator/runtime/models.py` | 节点执行结果: status + summary + error + metrics |
| `OrchestratorState` | `orchestrator/visualizers/web_visualizer.py` | 编排器全局状态 |
| `Config` | `config.py` | 统一配置单例 |

### 核心引擎类

| 类 | 文件 | 注册名 | 说明 |
|----|------|--------|------|
| `SkillOrchestrator` | `orchestrator/dag/engine.py` | `"dag"` | DAG 编排引擎 |
| `FreestyleEngine` | `orchestrator/freestyle/engine.py` | `"free-style"` | 自由风格引擎 |
| `DirectEngine` | `orchestrator/direct/engine.py` | `"no-skill"` | 基线引擎 |

### 核心管理器类

| 类 | 文件 | 注册名 | 说明 |
|----|------|--------|------|
| `TreeManager` | `manager/tree/__init__.py` | `"tree"` | 树搜索管理器 |
| `DirectManager` | `manager/direct/__init__.py` | `"direct"` | 全量技能管理器 |
| `VectorManager` | `manager/vector/__init__.py` | `"vector"` | 向量搜索管理器 |

### 工作流数据类

| 类 | 文件 | 说明 |
|----|------|------|
| `TaskRequest` | `workflow/models.py` | 任务请求 |
| `TaskConfig` | `workflow/models.py` | 任务配置 (支持 JSON 加载) |
| `TaskResult` | `workflow/models.py` | 任务结果 |
| `BatchConfig` | `workflow/models.py` | 批处理配置 |
| `BatchResult` | `workflow/models.py` | 批处理结果 |
| `EvaluationResult` | `workflow/evaluation.py` | 评测结果 |

### Web 层数据类

| 类 | 文件 | 说明 |
|----|------|------|
| `WorkflowPhase` | `web/state.py` | 工作流阶段枚举 |
| `WorkflowState` | `web/state.py` | 工作流状态 |
| `Recipe` | `web/recipe.py` | 技能组合配方 |
| `RecipeStore` | `web/recipe.py` | 配方持久化存储 |
| `RecipeRecommender` | `web/recipe.py` | 配方推荐器 |

---

## 6. 关键函数说明

### 入口与配置

| 函数 | 文件 | 说明 |
|------|------|------|
| `main()` | `cli.py` | CLI 主入口，解析参数并分发子命令 |
| `cmd_ui(args)` | `cli.py` | 启动 Web UI |
| `cmd_build(args)` | `cli.py` | 构建能力树 |
| `cmd_update_layer(args)` | `cli.py` | 更新活跃/休眠技能集 |
| `cmd_run(args)` | `cli.py` | 执行批处理任务 |
| `get_config(cli_args, config_path)` | `config.py` | 获取全局配置单例 |
| `ensure_cache()` | `cache.py` | 初始化 LiteLLM 磁盘缓存 |
| `setup_logging(console_level)` | `logging_config.py` | 配置日志系统 |

### 管理器

| 函数 | 文件 | 说明 |
|------|------|------|
| `create_manager(name, **kwargs)` | `manager/registry.py` | 工厂方法创建管理器实例 |
| `register_manager(name)` | `manager/registry.py` | 装饰器注册管理器 |
| `list_plugins()` | `manager/registry.py` | 列出已注册插件 |
| `resolve_skill_group(group_id)` | `constants.py` | 解析技能组 ID (含别名) |

### 编排器

| 函数 | 文件 | 说明 |
|------|------|------|
| `create_engine(name, **kwargs)` | `orchestrator/registry.py` | 工厂方法创建引擎实例 |
| `register_engine(name)` | `orchestrator/registry.py` | 装饰器注册引擎 |
| `list_engines()` | `orchestrator/registry.py` | 列出已注册引擎 |
| `resolve_engine_alias(name)` | `orchestrator/registry.py` | 解析引擎别名 |
| `build_graph_from_nodes(nodes_data)` | `orchestrator/dag/graph.py` | 从节点列表构建 DAG |
| `extract_json(text)` | `orchestrator/dag/engine.py` | 从 LLM 响应提取 JSON |

### 提示词构建

| 函数 | 文件 | 说明 |
|------|------|------|
| `build_planner_prompt(task, skills_info, context_str)` | `orchestrator/dag/prompts.py` | 构建计划器提示词 |
| `build_executor_prompt(...)` | `orchestrator/dag/prompts.py` | 构建执行器提示词 (共享会话) |
| `build_isolated_executor_prompt(...)` | `orchestrator/dag/prompts.py` | 构建隔离执行器提示词 |
| `build_direct_executor_prompt(task, output_dir, working_dir)` | `orchestrator/runtime/prompts.py` | 构建直接执行提示词 |

### 工作流

| 函数 | 文件 | 说明 |
|------|------|------|
| `run_task(request, on_event)` | `workflow/service.py` | 执行单个任务 (5 步流水线) |
| `discover_skills(task_description, skill_group, event_callback)` | `workflow/service.py` | 搜索相关技能 |
| `run_batch(requests, max_parallel, ...)` | `workflow/batch.py` | 异步并行批处理 |
| `evaluate_workspace(evaluators_config, ...)` | `workflow/evaluation.py` | 评测工作区输出 |

### 技能加载

| 函数 | 文件 | 说明 |
|------|------|------|
| `parse_frontmatter(content)` | `orchestrator/dag/skill_registry.py` | 解析 SKILL.md YAML 前置元数据 |
| `load_skill(skill_path, max_content_chars)` | `orchestrator/dag/skill_registry.py` | 加载单个技能元数据 |
| `load_skill_content(skill_path, max_chars)` | `orchestrator/dag/skill_registry.py` | 加载技能完整内容 |

---

## 7. 模块依赖关系

### 层级依赖

```
cli.py
  ├── config.py ← constants.py, .env
  ├── web/
  │     ├── manager/ (搜索)
  │     ├── orchestrator/ (执行)
  │     └── logging_config.py
  └── workflow/
        ├── manager/ (搜索)
        ├── orchestrator/ (执行)
        ├── benchmark/ (评测)
        └── logging_config.py
```

### 外部依赖

| 依赖 | 版本 | 用途 |
|------|------|------|
| `claude-agent-sdk` | ≥0.1.0 | Claude Agent SDK 客户端 |
| `pydantic` | ≥2.0.0 | 数据模型验证 |
| `rich` | ≥13.0.0 | 终端进度 UI |
| `fastapi` | ≥0.100.0 | Web 框架 |
| `uvicorn` | ≥0.20.0 | ASGI 服务器 |
| `chromadb` | ≥0.4.0 | 向量数据库 |
| `litellm` | ≥1.0.0 | LLM 统一接口 + 缓存 |
| `python-dotenv` | ≥1.0.0 | .env 文件加载 |
| `pyyaml` | ≥6.0.0 | YAML 配置解析 |
| `loguru` | ≥0.7.0 | 日志系统 |

### 模块间调用关系

```
workflow/service.py
  → manager.registry.create_manager() → manager.search()
  → orchestrator.registry.create_engine() → engine.run()
  → orchestrator.runtime.run_context.RunContext

orchestrator/dag/engine.py
  → orchestrator/dag/skill_registry.SkillRegistry
  → orchestrator/dag/graph.DependencyGraph
  → orchestrator/dag/throttler.ExecutionThrottler
  → orchestrator/runtime.client.SkillClient
  → orchestrator/runtime.run_context.RunContext
  → orchestrator/visualizers.NullVisualizer | web.visualizer.WebVisualizer

web/service.py (WorkflowService)
  → manager.registry.create_manager() → manager.search()
  → orchestrator.registry.create_engine() → engine.run()
  → web.visualizer.WebVisualizer
  → web.recipe.RecipeStore + RecipeRecommender
```

---

## 8. 设计模式

| 模式 | 位置 | 说明 |
|------|------|------|
| **插件/注册表** | `manager/registry.py`, `orchestrator/registry.py`, `benchmark/__init__.py` | 装饰器注册 + pkgutil 自动发现 + 工厂实例化 |
| **Protocol (结构化子类型)** | `manager/base.py`, `orchestrator/base.py`, `visualizers/protocol.py` | Python Protocol 定义接口契约 |
| **工厂方法** | `create_manager()`, `create_engine()`, `create_engine()` | 按名称创建实例 |
| **策略模式** | `dag/engine.py`, `direct/engine.py`, `freestyle/engine.py` | 不同执行策略实现统一接口 |
| **分层搜索 (回退)** | `tree/layered_searcher.py` | 活跃树优先，休眠向量回退 |
| **向量索引** | `manager/vector/indexer.py`, `tree/dormant_indexer.py` | ChromaDB 嵌入存储 |
| **上下文/环境** | `runtime/run_context.py` | 隔离执行环境 |
| **状态机** | `web/state.py` | 工作流阶段转换 |
| **事件/回调** | `tree/searcher.py`, `web/visualizer.py` | 异步事件通知 |
| **单例** | `config.py` | Config 全局单例 |
| **观察者** | `WebVisualizer` | WebSocket 广播状态变更 |
| **模板方法** | `web/__init__.py` | HTML 模板组装 (SLOT + INCLUDE) |

---

## 9. 数据流与调用链

### Web UI 调用链

```
Browser → WebSocket → routes.py → service.py → manager.search()
                                                    ↓
                                              orchestrator.create_engine().run()
                                                    ↓
                                              SkillClient.execute() → Claude Agent SDK
                                                    ↓
                                              WebVisualizer → WebSocket → Browser
```

### CLI 批处理调用链

```
cli.py cmd_run → workflow/executor.BatchExecutor
  → workflow/loader.TaskLoader.load_batch_config()
  → workflow/batch.run_batch()
    → workflow/service.run_task()
      → manager.create_manager().search()
      → orchestrator.create_engine().run()
        → SkillClient.execute() → Claude Agent SDK
      → workflow/evaluation.evaluate_workspace()
  → BatchProgressManager (Rich UI)
```

### 构建调用链

```
cli.py cmd_build → manager.create_manager().build()
  → tree/builder.TreeBuilder (并行构建)
  → tree/layer_processor.LayerPostProcessor (分层)
  → tree/dormant_indexer.DormantIndexBuilder (向量索引)
```

### 技能搜索数据流

```
用户任务描述
    ↓
TreeManager.search()
    ↓
LayeredSearcher
    ├── Searcher (活跃树 LLM 搜索)
    │     ├── Level 0: 根节点 → LLM 选择子节点
    │     ├── Level 1: → LLM 选择子节点
    │     └── Level N: 叶子节点 → 返回技能
    └── DormantVectorSearcher (休眠技能向量搜索)
          └── ChromaDB top-k 查询
    ↓
合并 → RetrievalResult (selected_skills)
```

### DAG 执行数据流

```
selected_skills → SkillRegistry.find_by_names()
    ↓
LLM Planner → 5 个候选 DAG 方案
    ↓
用户选择 → DependencyGraph
    ↓
ExecutionPhases (分层并行)
    ↓
Phase 1: [NodeA, NodeB] → 并行执行
  └── 每个节点: SkillClient (隔离会话) → Claude Agent SDK
    ↓
Phase 2: [NodeC] (依赖 A, B) → 执行
    ↓
汇总 → ExecutionResult
```

---

## 10. 项目运行方式

### 环境准备

```bash
# 前置条件
Python 3.10+
Claude Code (已安装并在 PATH 中)

# 安装
git clone https://github.com/ynulihao/AgentSkillOS.git
cd AgentSkillOS
pip install -e .

# 配置
cp .env.example .env
# 编辑 .env 填入 API 密钥
```

### 环境变量配置

| 变量 | 必需 | 说明 |
|------|------|------|
| `LLM_MODEL` | 是 | LLM 模型 (如 `openai/anthropic/claude-opus-4.5`) |
| `LLM_BASE_URL` | 是 | LLM API 地址 |
| `LLM_API_KEY` | 是 | LLM API 密钥 |
| `EMBEDDING_MODEL` | 否 | Embedding 模型 (vector 管理器需要) |
| `EMBEDDING_BASE_URL` | 否 | Embedding API 地址 |
| `EMBEDDING_API_KEY` | 否 | Embedding API 密钥 |
| `CHROMA_PERSIST_DIR` | 否 | ChromaDB 持久化目录 |

### 运行命令

```bash
# 启动 Web UI (默认)
python run.py
python run.py --port 8080
python run.py --no-browser

# 构建能力树
python run.py build
python run.py build -g skill_200 -v

# 更新活跃/休眠技能集
python run.py update-layer
python run.py update-layer -g skill_10000 -v

# 批处理执行
python run.py cli --task config/batch.yaml
python run.py cli -T config/batch.yaml --parallel 3
python run.py cli -T config/batch.yaml --dry-run
python run.py cli -T config/batch.yaml --resume ./runs/batch_xxx

# 覆盖插件
python run.py --manager vector
python run.py --manager vector --orchestrator free-style
python run.py build --manager vector
```

### 配置文件

主配置文件 `config/config.yaml`，关键配置项：

| 配置 | 默认值 | 说明 |
|------|--------|------|
| `skill_group` | `skill_200` | 技能组选择 |
| `max_skills` | `8` | 最大技能选择数 |
| `prune_enabled` | `true` | 技能去重 |
| `port` | `8765` | Web UI 端口 |
| `manager` | `tree` | 管理器插件 |
| `orchestrator` | `dag` | 编排引擎插件 |

### 输出结构

```
./runs/{batch_id}/
├── batch_result.json          # 批处理摘要
└── {task_id}__{run_id}/       # 每个任务的目录
    ├── meta.json              # 执行元数据
    ├── result.json            # 执行结果
    ├── evaluation.json        # 评测结果 (如有)
    ├── plan.json              # DAG 计划 (如有)
    ├── logs/                  # 执行日志
    │   ├── orchestrator.log
    │   └── node_*.log
    └── workspace/             # 任务输出 (PDF, HTML, video 等)
```

---

## 11. 扩展指南

### 添加新的编排引擎

创建 3 个文件：

| # | 文件 | 用途 |
|---|------|------|
| 1 | `src/orchestrator/<name>/engine.py` | 引擎类 + `@register_engine` |
| 2 | `src/web/templates/modules/orchestrator_<name>/<name>-execute.html` | 执行阶段 HTML |
| 3 | `src/web/static/js/modules/orchestrator_<name>/<name>-execute.js` | 执行切片 JS |

最小引擎模板：

```python
from orchestrator.base import EngineRequest, ExecutionResult, EngineMeta
from orchestrator.registry import register_engine

@register_engine("<name>")
class MyEngine:
    ui_contribution = {
        "id": "<name>",
        "partials": {"execute": "modules/orchestrator_<name>/<name>-execute.html"},
        "scripts": ["modules/orchestrator_<name>/<name>-execute.js"],
        "modals": [],
    }
    meta = EngineMeta(label="My Engine", description="...")

    @classmethod
    def create(cls, *, run_context, **kw):
        return cls(run_context=run_context)

    def __init__(self, run_context=None, **kwargs):
        self.run_context = run_context

    async def run(self, request: EngineRequest) -> ExecutionResult:
        ...
```

### 添加新的管理器

创建 3 个文件：

| # | 文件 | 用途 |
|---|------|------|
| 1 | `src/manager/<name>/__init__.py` | 管理器类 + `@register_manager` |
| 2 | `src/web/templates/modules/manager_<name>/*.html` | 搜索/审查模板 |
| 3 | `src/web/static/js/modules/manager_<name>/*.js` | 对应 JS |

最小管理器模板：

```python
from manager.base import BaseManager, RetrievalResult
from manager.registry import register_manager

@register_manager("<name>")
class MyManager:
    ui_contribution = {
        "partials": {
            "search": "modules/manager_<name>/<name>-search.html",
            "review": "modules/manager_<name>/<name>-review.html",
        },
        "scripts": ["modules/manager_<name>/<name>-search.js"],
        "modals": [],
    }

    def build(self, skills_dir=None, output_path=None, verbose=False,
              show_tree=True, generate_html=True) -> dict: ...
    def search(self, query: str, verbose: bool = False) -> RetrievalResult: ...
    def get_visual_data(self): return None
    @property
    def visual_type(self) -> str: return "<name>"
```

### 添加自定义技能

1. 创建 `data/my_skills/<skill-name>/SKILL.md`
2. 在 `src/config.py` → `SKILL_GROUPS` 中注册
3. 构建: `python run.py build -g my_skills -v`

---

> 本文档基于项目源码自动分析生成，最后更新: 2026-05-11
