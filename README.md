# 测温终端联调 · 端口池调度台

每套联调环境使用**同一个端口号**：

- **UDP/端口**：接收测温终端上报（样例接收器会回 ACK 并缓存上报）；
- **TCP/端口**：探活（一行 `PROBE <nonce>` / 一行 JSON）。

FastAPI 启动页从**可配置端口池**中分配端口，为每份环境拉起**一个独立子进程**样例接收器。
调度器会对 UDP、TCP 两路做真实实测，**两路回报的实例号都等于本次实例号**后，网页才交付端口。

## 关键行为（与联调要求一一对应）

| 要求 | 实现 |
| --- | --- |
| 每套环境一个端口号，UDP 收上报、TCP 查探活 | `app/receiver.py` 在同一端口上绑定 UDP + TCP |
| FastAPI 启动页 | `app/main.py` + `app/static/`（原生 JS，无 CDN/构建） |
| 可配置端口池 | 环境变量 `PORT_POOL`，如 `39610-39619,39700,39800-39802` |
| 每份一个子进程 | 每次启动 `python app/receiver.py --port … --instance inst-xxxxxxxx` |
| 两路实测都回报本次实例号才交付端口 | `app/probes.py` 发带 nonce 的 UDP/TCP 探针，校验 `instance` 与 nonce；通过后才写 `delivered_port` |
| 任一路绑定冲突，放掉已占的另一侧，另选端口 | 接收器按可配顺序绑定；后一路 `EADDRINUSE` 时显式 `close()` 已绑的另一侧，输出 `bind_conflict` 事件并以码 `10` 退出；调度器回收后自动换端口重试 |
| 一份还在等就绪，另一份可以先成功 | 启动请求立即返回，各实例独立 asyncio 看护任务；页面 1s 轮询，快份先变绿 |
| 失败/超时/手动停止后，确认子进程退出才归还端口 | `_terminate_reap()` 走 stdin 协作关闭 → SIGTERM → SIGKILL，`await proc.wait()` 确认退出后 `pool.release()`；无法确认退出则冻结端口不归还 |
| 冻结与实例卡片解耦 | 冻结登记在端口池（`PortPool._frozen`），清除卡片只删展示记录，端口继续显示「冻结」、指定该端口启动返回 409、自动分配跳过它；后台看护在子进程真正退出后（即使卡片已清除）自动解冻归还 |
| 旧实例重复回收不误释放 | 所有 `release/freeze` 都带属主校验，迟到的旧实例清理无法释放已分给新实例的端口 |
| Docker Compose 启动 | `Dockerfile` + `docker-compose.yml`，映射 Web 与端口池 TCP/UDP 段 |
| 网页演示单路占用 / 并行启动 / 失败后重用 | 左侧三个一键演示卡片 + 端口池状态条 + 实例时间线 + 全局事件流 |

## 目录结构

```
app/
  config.py          # 环境变量配置、PORT_POOL 解析
  port_pool.py       # 端口池属主登记/分配/归还 + 冻结登记（退出未确认）
  probes.py          # UDP/TCP 两路真实探针 + UDP 上报模拟
  receiver.py        # 子进程：同端口 UDP 上报接收 + TCP 探活（纯标准库）
  manager.py         # 实例状态机、子进程看护、冲突换端口、回收确认、冻结看护、占用器
  main.py            # FastAPI 路由与静态页
  static/            # index.html / styles.css / app.js
tests/               # pytest 用例（端口池/接收器/调度器/HTTP/冻结端口）
scripts/demo_check.py# 关键操作巡检（可打真实服务或进程内起 uvicorn）
docker-compose.yml
Dockerfile
```

## 本地运行

```bash
pip install -r requirements.txt

# 可选：自定义端口池与超时
export PORT_POOL="39610-39619"
export READY_TIMEOUT=10
export STOP_GRACE=4
export KILL_WAIT=5        # SIGKILL 后等退出的时限，超时即冻结端口

uvicorn app.main:app --host 0.0.0.0 --port 8000
# 打开 http://127.0.0.1:8000
```

开发依赖（跑测试）：

```bash
pip install -r requirements-dev.txt
python -m pytest
```

一键关键操作巡检（自动在进程内起真实 uvicorn，无需另开服务）：

```bash
python scripts/demo_check.py --serve 8099
# 或对已运行的服务：
python scripts/demo_check.py --base-url http://127.0.0.1:8000
```

## Docker Compose

```bash
docker compose up --build
# 网页 http://localhost:8000
```

`docker-compose.yml` 已把端口池整段按两种协议映射：

```yaml
- "39610-39619:39610-39619/tcp"   # TCP 探活
- "39610-39619:39610-39619/udp"   # UDP 终端上报
```

需要改端口段时，同时修改 `PORT_POOL` 与两段端口映射即可。容器内接收器绑定 `0.0.0.0`，
调度器探针在同一容器内经 `127.0.0.1` 实测。

## 网页演示脚本

1. **单路占用 → 冲突换端口**：点「占用 TCP（UDP 先绑）并启动」或反向的
   「占用 UDP（TCP 先绑）并启动」。端口池条上先出现黄色“被占用”，实例时间线里能看到
   第一次尝试 `⚡ … TCP 路绑定冲突 … 已显式释放另一侧：udp:39610`，随后第二次尝试交付新端口。
2. **并行启动**：点「⚡ 并行启动 3 份」。第一份人为延迟 3 秒，另外两份会先完成两路实测并交付。
3. **失败后重用**：点「超时挂起 → 重用」或「启动崩溃 → 重用」。页面编排会选定一个完全空闲端口，
   先造失败份，等终态与端口归还后，用**同一个端口**起成功份并交付。
4. 每张已就绪卡片可填温度并「发一条 UDP 上报」，下方立刻显示收到的上报；也可手动
   「停止并归还端口」，接口会等子进程确认退出后才返回。
5. **冻结端口**（进阶）：用 `fail_mode=hang` + `exit_delay` 启动一份，超时回收时若进程
   迟迟不退，卡片显示「退出未确认 · 端口冻结」，端口池出现红色「冻结」芯片。此时点
   「清除记录」后冻结芯片仍在；指定该端口启动会被拒绝，自动启动会跳过它。等进程真正
   退出后，端口自动变回「空闲」，即可用该端口启动新实例。

## HTTP API 摘要

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/api/health` | 健康检查 |
| GET | `/api/state` | 页面所需全量快照（端口/实例/占用器/事件） |
| POST | `/api/instances` | 启动实例；body 可含 `port`、`bind_order`、`ready_delay`、`fail_mode=crash\|hang`、`ready_timeout`、`exit_delay`、`name` |
| GET | `/api/instances/{id}` | 单实例详情（尝试记录、两路验证、上报） |
| POST | `/api/instances/{id}/stop` | 停止；返回时已确认子进程退出且端口归还（无法确认则冻结） |
| DELETE | `/api/instances/{id}` | 清除已终态记录；不改变端口冻结/属主状态 |
| POST | `/api/instances/{id}/report` | 网页模拟终端发一条 UDP 上报 |
| POST | `/api/occupiers` | 制造单路占用 `{proto: tcp\|udp\|both, port?}` |
| DELETE | `/api/occupiers/{occ-id}` | 解除占用 |

## 接收器协议

- UDP：发送 `{"type":"probe","nonce":"…"}` → 回
  `{"type":"probe-ack","instance":"inst-…","nonce":"…"}`；其他 JSON/文本按测温上报处理并回 `report-ack`。
- TCP：发送一行 `PROBE <nonce>` → 回一行
  `{"type":"alive","instance":"inst-…","nonce":"…","port":…,"pid":…}`；`REPORTS` 可取回缓存上报。
- 退出码 `10` 表示绑定冲突；`3` 表示模拟崩溃。

## 冻结端口（退出未确认）约定

正常路径（崩溃/超时/手动停止/冲突）都会在 `await proc.wait()` 确认子进程退出后才归还端口。
只有用尽 stdin 协作关闭、SIGTERM、SIGKILL 仍无法确认退出（例如子进程卡死在内核态）
时，实例进入 `reap_lost` 并**冻结**端口：

- 端口池按端口记录冻结属主，**与实例卡片无关**：网页清除卡片后，端口仍显示「冻结」；
- 指定该端口启动返回 `409`，自动分配跳过它，其他端口照常分配；
- 后台看护继续等待该子进程的 `exit_task`；一旦确认退出，**即使卡片已经清除**，也会自动
  解除冻结并归还端口，随后可正常启动新实例；
- 所有 `release/freeze` 都带属主校验，旧实例重复/迟到的回收不会释放已分给新实例的端口。

`fail_mode=hang` + `exit_delay` 可复现该场景（接收器收到停止请求后拖延退出，超过
`KILL_WAIT` 即判定退出未确认）。在允许发信号的普通 Linux/Docker 中 SIGKILL 通常立即生效，
冻结路径较少出现；本沙箱 AppArmor 禁止发信号，只能靠 stdin 协作关闭，因此更容易构造该场景。

## 受限运行环境说明（信号）

本沙箱的 AppArmor/seccomp 配置禁止进程向子进程发送任何信号（`os.kill` 对自有子进程也返回
`EPERM`）。为保证“停止/超时 → 确认退出 → 归还端口”在这种环境下仍可真实验证，管理器启动子进程时
额外打开 `stdin=PIPE` 并设置 `RECEIVER_MANAGED=1`：回收时先写入 `shutdown` 并关闭 stdin，接收器的
守护线程收到指令/EOF 后自行关闭 socket 退出；随后仍保留标准 SIGTERM → 等待 → SIGKILL 路径
（普通 Linux / Docker 中正常生效）。若所有手段都无法确认退出，实例进入 `reap_lost`，
对应端口**冻结而不是错误归还**。
