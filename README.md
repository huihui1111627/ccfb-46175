# podsim — 节点容器组生命周期代理（模拟）

用 Go 实现的单进程容器组（Pod）生命周期管理器，模拟 kubelet 在**一个节点**上对容器组的
启动、运行、退出编排，并配一个可快进虚拟时钟的网页。所有容器都是进程内的状态机，时间
完全由虚拟时钟驱动，因此自测确定性可复现、无真实 sleep。

## 要解决的真实问题

盲文出版社点字排版任务的容器组里除了排版主程序，还挂着日志转发、网络代理两个边车，
原生编排下会出现：

- 排版程序先于代理启动，连不上网直接崩；
- 主程序跑完后边车不退，任务永远显示未完成；
- 停止时代理先死，主程序最后几条结果发不出去。

本代理用下面六条规则把这些情况全部消掉，并用固定种子的几百组随机故障自测证明。

## 六条生命周期规则（与代码/自测一一对应）

1. **Init 串行门禁**：初始化容器逐个运行，前一个成功才跑下一个；任一失败按组的
   backoff 规则重试，全部 init 成功前 sidecar/main 一律不启动（`pod.go: advanceInit`，
   自测规则 `init-sequential` / `init-gate`）。
2. **边车就绪门禁**：边车按声明顺序启动，且必须收到它自己的 ready 报告才启动下一个；
   全部边车 ready 后主程序才启动。边车卡住时主程序一直等，网页的「在等什么」会显示
   具体阻塞原因（`pod.go: launchNextSidecar/handleReady`，规则 `sidecar-ready-gate`）。
3. **一次性任务按主程序判定**：所有 main 退出后自动反向停掉边车；组的成功/失败只看
   main 的末次退出码（全 0 成功），**边车退出码完全不参与**（`finalizeStop`，规则
   `verdict-oracle` 用独立预言机逐个对照，并额外翻转边车退出码验证结论不变）。
4. **反向停止 + 总时限**：停组时先停 main/init，全部退出后再按启动的相反顺序逐个停
   边车。整个停止有 `StopGrace` 总上限，到点对仍存活容器 SIGKILL，强杀也严格走
   main 先、边车逆序的分阶段状态机（`progressStop` / `ForceStopNextStage`，规则
   `reverse-shutdown` / `stop-deadline`）。
5. **边车崩溃只重启边车**：边车中途崩溃用独立的无限重启预算退避重启，不打断主程序、
   不消耗组的 backoff、不使组判失败（`onSidecarExit`，规则 `sidecar-isolation` /
   `backoff-isolation`）。
6. **节点关机按优先级分配时间**：关机时低优先级组先停、重要的组留到最后；从高优先级
   开始倒序预留每个组的完整 `StopGrace`，预算不够时前排组拿到剩余时间（可能为 0，
   立即强杀）。节点有硬性关机截止，到点无存活组（`node.go: Shutdown/kickShutdown`，
   规则 `shutdown-priority` / `shutdown-budget`）。

## 目录结构

```
cmd/podsim/main.go        CLI：selftest（无头自测）与 serve（网页）
internal/sim/
  clock.go                虚拟时钟 + 定时器最小堆，可暂停/步进/快进
  types.go                领域类型、状态枚举、时间线事件
  container.go            单容器状态机：启动延迟/就绪/自退/崩溃/SIGTERM 滞留/SIGKILL
  pod.go                  容器组状态机：init→边车→应用→反向停止，判定与等待原因
  node.go                 节点：关机计划、优先级预算、串行槽位调度
  engine.go               时钟与节点装配
  scenario.go             固定种子场景生成（慢启动/启动失败/中途崩/赖着不退/关机）
  verify.go               预言机 + 全部不变量核对
  pod_test.go             针对单条规则的 Go 单测
internal/web/
  server.go               HTTP 服务，互斥锁串行化时钟改动，墙钟 ticker 驱动虚拟时间
  dto.go                  只读快照 DTO
  static/index.html       单页界面（原生 JS，无外部依赖）
```

## 运行

```bash
# 无头自测：固定种子生成 300 个容器组，跑完核对全部不变量
go run ./cmd/podsim selftest --pods 300

# 多个独立种子（每个 300 组），验证不是单种子侥幸
go run ./cmd/podsim selftest --pods 300 --seeds 20

# 网页（默认 :8080），虚拟时钟可暂停/步进/调速/手动触发关机
go run ./cmd/podsim serve --pods 300 --addr :8080
# 浏览器打开 http://localhost:8080
```

`go test ./...` 会跑针对单条规则的单测（含竞态检测可用 `go test -race ./...`）。

## 网页能看到什么

- 每个容器组里每个容器的**启停时间线**（灰=启动中、蓝=运行、绿=就绪、红=崩溃段、
  深灰=已终止），含每次尝试的起止与 ready 时刻；
- 组当前**在等什么**：等第几个 init、卡在哪个未就绪边车、谁在崩溃退避、停止还剩多少
  强制时限；
- **重启了几次、为什么**：每次尝试的退出码与原因（StartError/Error/Completed/
  Terminated/SIGKILL），以及退避记录；
- **组状态怎么判出来的**：逐容器贡献表 + 判定规则说明，边车明确标注「退出码不计入」；
- 节点关机面板：每个组的槽位顺序、优先级、预留时间、计划/实际启动时刻、截止与是否被
  强杀。

## 自测口径（必须全部满足）

| 校验项 | 实现 |
| --- | --- |
| 任何时刻启停顺序不被违反 | init 串行/门禁、边车就绪门禁、反向停止、关机优先级共多组规则逐条核对 |
| 一次性任务最终判定与「只看 main」参照逐个一致 | 独立预言机 `referenceVerdict`，并翻转边车退出码复验 |
| 每个组停止时长不超过上限 | `stop-deadline`，允许 1ms 舍入 slack |
| 边车导致任务卡住不结束的次数为 0 | `sidecar-stuck`：最后一个 main 退出后到终结不得超过 grace |
| 确定性 | 所有随机数来自种子派生的 ChaCha8；同种子结果逐位一致，事件堆必须排空 |

最近一次 20 种子 × 300 组（共 6000 组）结果：预言机 6000/6000 一致、边车卡住 0、
停止超限 0、顺序违例 0。
