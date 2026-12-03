# 热线联盟：小时合计隐私聚合 + 回拨工单交接 + 预约回拨

本仓库包含同一套三家热线节点（A/B/C）上的两条独立业务：

1. **小时电话合计**（原有）：三家热线每小时发布已接电话合计，两台独立
   统计机（S1/S2）最多崩溃一台且永久下线。系统保证：任一存活统计机仅凭
   自己的磁盘和收到的消息，都推不出任一存活热线的私有计数。
2. **回拨工单交接**（新增）：需要回拨的合成工单（内容只有一个唯一编号，
   不接电话系统）可在三家站点之间交接。每站独立配置未完成工单名额，
   本地建单与接收他站工单共用名额；交接经接收站值班员确认后归属转移，
   支持拒绝/撤回/多跳转派，以及断联、写入后回包前重启、确认与撤回相撞
   等故障下的 exactly-once 收敛。**回拨工单不进入小时统计**。

1. **预约回拨**（新增）：值班员可为本站正在办理的工单预约一个时段，由独立
   运行、可重启的模拟外呼端 `X` 到时拨出并出具持久回执，站端按回执更新工单。
   时段名额与工单原有的在办名额是**两套独立账本**。**小时电话合计不纳入
   预约与外呼数据**，回报记录也不进统计。

三条业务共用同一批节点进程、同一套 PSK 认证信道和每站独立的持久状态
（`state.json` + 哈希链 `audit.log`）；交接状态存放在各热线上状态文件的
`tickets`/`handoffs`/`quota` 段，回调状态在其 `callback` 段，外呼端有自己的
`x/state.json`。统计机与主站从不接收也不保存任何工单/预约/回执数据。

## 运行

```bash
# 小时统计（原有）
python3 -I run_drill.py          # 主故障演练（题目场景，550 项断言）
python3 -I run_extra_checks.py   # 审计防篡改 + 对称崩溃(S2死/S1活) + 异集合
python3 -I run_inspect.py <集群目录>   # 离线单统计机视图检查，无需活进程

# 回拨工单交接（新增）
python3 -I run_handoff_demo.py    # 可复跑演示：末名额竞争 + 丢回包重启续办（71 项断言）
python3 -I run_handoff_checks.py  # 交接全规则回归（126 项断言，含真实并发碰撞）

# 预约回拨 + 模拟外呼端（新增）
python3 -I run_callback_demo.py   # 场景演示：预约/满额改约/到期执行/丢回执续办（73 项断言）
python3 -I run_callback_checks.py # 回调全规则回归（123 项断言，含真实并发竞争与重启）

python3 -I run_handoff_cli.py <集群目录> init --band 30 --cap A=2,B=3,C=1
python3 -I run_node.py <集群目录> A      # 另开终端启动 B、C、X（需要统计时再启动 S1 S2 M）
python3 -I run_node.py <集群目录> X      # 独立运行、可重启的模拟外呼端
python3 -I run_handoff_cli.py <集群目录> quota
```

`run_handoff_demo.py` / `run_handoff_checks.py` 会自行在临时目录 bootstrap
真实集群（独立进程、独立状态目录、真实 TCP+PSK RPC），跑完即关，可任意
重复执行。CLI 操作的是**已经在运行的真实服务**，所有命令输出 JSON。

## 角色与信任边界

| 角色 | 知道什么 | 永远拿不到什么 |
|------|----------|----------------|
| 热线 A/B/C | 自己的计数、自己的两个份额、成对掩码 | 他台计数 |
| 统计机 S1/S2 | 每台热线的**一个**加法份额；降级时另加被掩码的 z | 任一单热线明文计数 |
| 主站 M | 每窗参与集合（身份）、封口哈希 | 任何计数/份额/掩码/总和 |
| OPS（演练驱动） | 无协议秘密，只发编排指令 | 同上 |

统计机之间不串通，热线与统计机不串通；频道为点对点 PSK 加密+认证
（SHA-256 计数器流加密，encrypt-then-HMAC）。主站封口用**每验证方独立
的公证密钥**（模拟非对称签名）：单方无法伪造能骗过第三方的封口。

## 协议

所有运算在素数域 `p = 2^31-1` 上（远大于 3×10000，整数和无回绕歧义）。

### 正常路径（两台统计机都在）

热线 i 把计数 `x_i` 拆成 `r_i1` 与 `r_i2 = x_i - r_i1 (mod p)`，分别
经保密信道送 S1、S2。`r_i1` 在域上均匀且与 `x_i` 独立。封口后每台
统计机只交换**部分和** `Σ r_ij`（从不交换单个份额），相加即得总数：

```
total = Σ_i (r_i1 + r_i2) = Σ_i x_i
```

单机视图里每个热线只有一个一次性均匀份额，对 `x_i ∈ [0,10000]` 的后验
仍均匀（检查器穷举验证 10001 个取值全部一致）。

### 降级路径（一台统计机永久下线）

设 S1 死、S2 活。成员热线先经热线间保密信道建立**成对掩码**：对每对
(i,j)，低 ID 方生成新鲜掩码 m_ij，i 减、j 加，掩码在总和中两两抵消。
每台热线把只含死机份额加掩码项的 `z_i` 交给 S2：

```
z_i = r_i,S1 + Σ_j (±m_ij)
total = (S2 自己的部分和 Σ r_i,S2) + Σ_i z_i
```

S2 看到的每个 `z_i` 都含至少一个它从不掌握的新鲜掩码，故单独仍均匀；
它能算出的只有至少两家的聚合。集合 ≥2 是该隐私性成立的前提，由主站
封口强制。

### 窗口与封口纪律

- 封口**前**：接受首报；同文重发幂等（按内容哈希判同）；异文报数拒绝
  并留痕。
- 主站在窗口封口时显式发布参与集合（≥2），封口哈希绑定 `(窗口, 集合)`
  并逐方公证。
- 封口**后**：任何报数（含迟到的同文重发）一律拒绝。
- 非集合成员的封口前份额保留在盘上可审计，但显式排除出计算，不污染结果。
- 同一窗口的第二集合/第二封口一律拒绝，发布记录与封口哈希唯一绑定，
  因此不可能为同一窗产出两个可作差的集合相关结果。
- 降级必须先探测到对端机确实不可达，存活时禁止降级。

### 发布与审计

发布记录含 `result_id = H(窗口, 封口哈希, 总数)`；重复查询/重复请求返回
同一不可变记录。每个节点有哈希链追加式审计日志（`audit.log`），读时
校验全链，改写或删除任一条都会被发现（见 `run_extra_checks.py`）。

---

# 回拨工单跨站交接

三家热线节点 A/B/C 同时是三个**站点**。工单是合成数据：`ticket_id`
即唯一编号，`content` 就是该编号，没有任何电话系统接入。

## 名额模型

每站一个容量 `capacity`（未完成且由本站负责的工单数上限），来自站点目录
下的 `capacity.json`（`{"capacity": n}`，启动时读取），也可用
`CAPACITY_SET` / CLI `cap <站> <n>` 在线调整并持久化回文件。

每站维护一个以工单编号为键的**名额账本** `state.quota.entries`：

| 工单在本站的状态 | 是否占名额 |
|---|---|
| `open`（本地新建、办理中） | 是 |
| `handoff_pending`（本站发起的交接在途） | **是——原站继续保留名额** |
| `active`（确认接收、办理中；再次转出时变为 `handoff_pending`） | 是 |
| `offered`（收到他站 offer、值班员尚未决定） | 否 |
| `declined` / `withdrawn`（接收侧终态镜像） | 否 |
| `transferred`（原站侧，交接成功后墓碑） | 否（已释放） |
| `done`（完成） | 否（已归还） |

账本的预留/释放全部按 `ticket_id` 键化、随状态机 CAS 一次性完成，因此
重放同一操作不会重复占用或释放；`RESUME` 时还会跑一次
`QUOTA_LEDGER_RECONCILED`，删除与工单状态不符的残留占位、补齐缺失
条目（即“清理临时占位”），并输出 `quota_invariants`（占用 ≤ 容量、
条目与工单一一对应）。

## 交接状态机（交接号 `HO-...` 全局唯一）

一次交接由原站 O 发起，带唯一 `handoff_id`，并绑定
`content_sha = H(ticket_id, content, from, to)`。接收站 R 的交接记录是
**决定权威**，其镜像只做一次 CAS：

```
R:  offered ──confirm(名额检查+原子占额)──> confirmed   (R 占 1 名额)
            ──reject / 收到 withdraw─────> rejected / withdrawn
O:  pending ──收到 R 的 OUTCOME 推送 / RESUME 同步──> 同终态
            （confirmed: O 释放名额、工单转 transferred/owner=R；
              rejected/withdrawn: 工单回 open、O 继续可办理）
```

关键纪律：

- **一笔工单同时最多一笔未结束交接**：`ticket.active_handoff` 与状态
  检查拒绝第二笔（`HANDOFF_PENDING`）。
- 申请发出后原站工单为 `handoff_pending`，`TICKET_COMPLETE` 被拒
  （`HANDOFF_PENDING`），但原站名额条目保留。
- 接收站确认时在同一把管理器锁内做“检查容量 + 写工单 active + 写账本”：
  最后一个名额若被并发的本地建单（或另一笔确认）先拿走，确认得到
  `CAPACITY_FULL` 明确拒绝，交接落 `rejected/capacity_full`，工单回原站。
- 拒绝/撤回成功后工单回原站；接收站在决定前不占名额，拒绝/撤回路径
  还会幂等清理任何残留账本条目。
- 确认成功后接收站可 `COMPLETE` 归还名额，或用**新交接号**把工单转给
  第三站（A→B→C）。旧交接号的迟到消息只作用于旧记录，CAS 终态不可变，
  绝不能复活已撤回交接、改写已确认归属，或干扰新交接。
- **确认与撤回相撞**：两个动作在接收站的同一把锁上串行 CAS，只有一个
  生效；败者拿到对方终态（确认撞上已撤回 → 返回 `withdrawn`；撤回撞上
  已确认 → 返回 `confirmed` 幂等）。
- **断联/重启/丢回包**：任何 RPC 失败都不被当作拒绝；原站交接保持
  `pending`（`pending_delivery` / `pending_confirmation` /
  `withdraw_pending`）。恢复后对**原交接号**调用 `RESUME_HANDOFF`：
  与对端 `HANDOFF_SYNC` 对账；若 offer 从未送达则用同号同内容重投；
  若本地有未答的撤回则重发撤回 CAS；随后应用对端持久终态并清理账本。
  重发同一操作幂等；**同号换内容**在发起侧和接收侧都被
  `CONTENT_MISMATCH` 拒绝。
- 所有交接 RPC 在 TCP 服务端均为 lock-free，由 `HandoffManager` 自己的
  可重入锁保护临界区，且不持锁发起跨站调用，因此“确认推送 OUTCOME”
  与“撤回请求”在途相撞时不会产生回调死锁。

## 操作与查询入口（真实服务）

```bash
# 1) 初始化集群 PKI 与每站容量（--band 决定端口段，避免并行冲突）
python3 -I run_handoff_cli.py /tmp/cluster init --band 30 --cap A=2,B=3,C=1

# 2) 三个终端分别启动真实节点（也可加 S1 S2 M 跑小时统计）
python3 -I run_node.py /tmp/cluster A
python3 -I run_node.py /tmp/cluster B
python3 -I run_node.py /tmp/cluster C
python3 -I run_node.py /tmp/cluster X     # 模拟外呼端：独立进程，可随时重启

# 3) 操作员命令（均经 OPS 身份的 PSK 认证信道，输出 JSON）
python3 -I run_handoff_cli.py /tmp/cluster create A --id T-001
python3 -I run_handoff_cli.py /tmp/cluster request A T-001 C --ho HO-T-001
python3 -I run_handoff_cli.py /tmp/cluster confirm C HO-T-001      # 接收站值班员
python3 -I run_handoff_cli.py /tmp/cluster reject  C HO-T-001 --reason busy
python3 -I run_handoff_cli.py /tmp/cluster withdraw A HO-T-001
python3 -I run_handoff_cli.py /tmp/cluster resume   A HO-T-001     # 断联恢复续办
python3 -I run_handoff_cli.py /tmp/cluster complete C T-001
python3 -I run_handoff_cli.py /tmp/cluster ticket  T-001           # 三站聚合按工单号查结局
python3 -I run_handoff_cli.py /tmp/cluster handoff HO-T-001       # 三站聚合按交接号查结局
python3 -I run_handoff_cli.py /tmp/cluster quota [A|B|C]
python3 -I run_handoff_cli.py /tmp/cluster cap C 4
python3 -I run_handoff_cli.py /tmp/cluster audit A                  # 校验哈希链
```

按工单号查询返回该站工单记录及其名下全部交接（含每笔的
request/decision/withdraw/history）；按交接号查询聚合 A/B/C 三个独立
副本并给出全局结局与当前办理站。显式拒绝（如 `CAPACITY_FULL`、
`NOT_OWNER`、`CONTENT_MISMATCH`）时 CLI 以退出码 1 返回
`CODE: 说明`，便于脚本判定。

---

# 预约回拨（时段预约 + 模拟外呼端）

每张工单的编号即其唯一合成编号，`dest_number` 只用 `SYN-...` 形式的
合成号码，**不接任何真实电话系统**。外呼由独立运行的模拟端 `X` 执行，
它有自己的进程、自己的持久状态（`x/state.json` + 哈希链），重启后回执
不丢。预约与外呼数据从不进入小时统计（S1/S2/M 的磁盘、审计与离线检视器
均无任何预约号/回执）。

## 两套名额

| 账本 | 键 | 何时占用 | 何时归还 |
|---|---|---|---|
| 在办名额（原有 `quota`） | 工单号 | 建单/接收交接 | 手工完成、交接转移、接通回拨完成 |
| 时段名额（`callback.slots` 席位） | 时段 | 预约成功即占 1 个 | 未拨出且确定不再拨出的预约取消/过期 |

- 两者**分别计算**：预约不占用在办名额，在办名额满时也不能靠时段空席建单。
- 每站可配置若干时段：`start`/`end`（UTC epoch 秒，窗口含起点、不含终点）
  与 `max`（该时段最多回拨数）。也写入 `slots.json`，启动时读回。
- 每张工单同时最多一笔**有效**预约（`reserved` / `dialing` /
  `dialing_uncertain` 三种状态算有效）。第二笔预约得到 `CALLBACK_EXISTS`。
- **一次已经拨出的回拨即用掉该时段一个名额，无论接通与否**：`placed_answered`
  与 `placed_no_answer` 都计入 `used`，取消这两类得到 `CALLBACK_DISPATCHED`。
- 取消只对**未拨出**的预约生效（`reserved`），成功后归还该时段名额；工单与
  在办名额不变。取消是幂等的，且**取消成功后迟到的执行请求不能再拨出**。

## 改约（重排时段）

- 只允许在**原时段开始前**（以模拟端时钟为准）改约；开始后为
  `RESCHEDULE_TOO_LATE`。
- 改约原子：在同一把站点锁内检查目标席位、释放旧席位、占用新席位、改绑
  工单。**目标时段满额时整笔拒绝（`CAPACITY_FULL`），原预约与两个时段的
  名额保持原样**（绝不出现“只改一边”）。
- 改约成功后**新预约号唯一有效，旧预约号立即成为终态**
  （`rescheduled`，带 `superseded_by`）；旧号再改约/取消/执行都是无操作，
  旧回执也不会作用到新预约。

## 到期执行与回执

- `execute-due` 一次处理本站当前到时的预约（也可按预约号精确执行一个）。
  “是否到时”**以模拟外呼端接单时间为准**，而非站端本地时钟：站先向端
  取时，端再在自己的窗口 `[start, end)` 内决定是否接单；端拒绝时返回
  `OUT_OF_WINDOW` 且**不留回执**（名额可安全归还），若端的时钟仍早于
  起点则预约保持可拨出。
- 外呼端回执是唯一权威：`accepted_at`（接单时间）、`dispatched`、`answered`
  落盘且只写一次。同一预约号最多拨出一次——端按预约号做幂等，重送返回
  同一回执；同号换内容端与站都拒绝（`CONTENT_MISMATCH`）。
- **接通**（`paired_answered`）：站端完成工单并归还在办名额；时段名额保持已用。
  **无人接听**（`placed_no_answer`）：工单继续待办、在办名额保留，可换到
  稍后的时段再约；旧时段名额仍记为已用（已拨出即消耗）。
- 预约的可拨/未决状态会**锁住该工单的手工完成与转出**（`CALLBACK_ACTIVE`）；
  同站其他工单照常办理。预约到期但从未拨出时可结束（`expired`）并归还
  时段名额，工单仍待办。

## 故障与 exactly-once

- **写入后回包前重启**：站端在拨号前先把预约持久标记为 `dialing`，拿到端
  回执并结清两个名额后才回包；若此时进程被杀（drill 钩子 `os._exit(137)`），
  磁盘上的结清结果是权威，重启后按原预约号续办即收敛。留在 `dialing` 的
  记录在启动时归一为 `dialing_uncertain`（可能已拨出，绝不当作未拨出）。
- **端断联 / 只查不到回执**（`RECEIPT_LOST`）：`execute-due` 与 `resume` 都
  不下结论——不取消、不到期、不判“未拨出”，预约与两个名额原样保留；恢复后
  用**原预约号**继续查清并结清。
- 模拟端在接单写入后、回包前被杀（站收到的是连接中断）：预约记入
  `dialing_uncertain`，端重启后回执仍在，站端用原号查询结清。
- **取消与拨出相撞**：两动作在同一站点锁上串行；拨号先把 `reserved` 改为
  持久 `dialing` 再出网，因此“取消成功 ⇒ 一定没拨出”，此后到达的执行请求
  因状态非 `reserved` 而跳过。未决（`dialing_uncertain`）时取消被
  `DIAL_UNCERTAIN` 拒绝。
- 重送预约/改约/取消/执行均幂等，不重复占放名额；同号换内容被拒；旧回执
  只作用于旧预约号，不影响后续新预约。

## 操作与查询入口（真实服务）

```bash
# 时段配置（UTC epoch 秒，含起点不含终点）
python3 -I run_handoff_cli.py /tmp/cluster slot-set A SLOT-1 \
    --start 1700000000 --end 1700003600 --max 3
python3 -I run_handoff_cli.py /tmp/cluster slots A        # 时段 + 席位占用
# 预约 / 改约 / 取消
python3 -I run_handoff_cli.py /tmp/cluster reserve A T-001 SLOT-1 --id RB-1
python3 -I run_handoff_cli.py /tmp/cluster reschedule A RB-1 SLOT-2 --new-id RB-2
python3 -I run_handoff_cli.py /tmp/cluster cancel A RB-1
# 到期执行 / 续办 / 查询
python3 -I run_handoff_cli.py /tmp/cluster execute-due A [--id RB-1]
python3 -I run_handoff_cli.py /tmp/cluster resume-callback A RB-1
python3 -I run_handoff_cli.py /tmp/cluster reservation A RB-1
python3 -I run_handoff_cli.py /tmp/cluster callbacks A
# 模拟外呼端：状态 / 可控时钟 / 故障注入 / 实际拨出记录
python3 -I run_handoff_cli.py /tmp/cluster endpoint --clock 1700000100 \
    --answered true [--refuse true] [--drop-query RB-1]
python3 -I run_handoff_cli.py /tmp/cluster receipts [--station A]
```

`callbacks A` 返回时段列表（`reserved/used/occupied/remaining` 与 UTC 渲染）、
全部预约（状态、回执、`superseded_by`）、`ticket_bind`、`work_quota` 与
两个账本的汇总；`receipts` 返回模拟端实际拨出的持久回执与同号换内容的
拒绝留痕。显式拒绝（`CAPACITY_FULL`、`CALLBACK_EXISTS`、`CONTENT_MISMATCH`、
`RESCHEDULE_TOO_LATE`、`DIAL_UNCERTAIN`、`CALLBACK_DISPATCHED`、
`CALLBACK_ACTIVE`、`ENDPOINT_UNAVAILABLE` 等）以退出码 1 + `CODE: 说明` 返回。

## 可复跑演示与回归

- `run_callback_demo.py`（73 项断言）在真实多进程集群（A/B/C + `X`，并按需
  启统计机）上演示：时段名额与在办名额分开计算；**可控时钟下重现“目标时段
  满额”的改约——原预约与两边名额原样保留**；有可拨出预约时该工单被锁而
  其他工单照办；到期执行接通完成工单并归还工时名额；**已拨出但回包丢失
  （站端重启）后用原预约号结清两种名额**；**外呼端已写回执后重启，站端查询
  原号恢复**；无人接听再约；取消后迟到执行不拨出；`RECEIPT_LOST` 时不下
  结论、恢复后结清；端断联时什么都不做、恢复后按原号拨出；小时合计仍为
  16 且 S1/S2/M 无任何预约/外呼数据；CLI 子进程入口。
- `run_callback_checks.py`（123 项断言）额外覆盖：进程内 12 轮**取消×拨出**
  barrier 真实并发（取消成功必无回执）与 10 轮**改约×抢末席**并发（无半移/
  超额/双占）；端侧窗口含起点不含终点（起点可拨、恰为终点拒拨且无回执）；
  端幂等重送/同号换内容拒绝留痕；真实服务 CLI 全命令与退出码；写入后回包前
  站重启 / 端重启两种恢复；仅预约未拨出时站重启仍保持预约与席位并可再拨出；
  未决时完成后转出均被 `CALLBACK_ACTIVE` 阻止；过期未拨出的预约结束并归还
  席位；已取消/已过期/已改约的预约号不能复用作新预约；与交接共存（接收工单
  预约、锁与归属）；统计共存与审计链。
- `run_handoff_demo.py`（71 项断言）在真实进程集群上演示题目指定的两个
  关键场景：
  1. 接收站 C 容量=1，用其**最后一个名额**做“C 本地建单 × C 交接
     确认”的竞争：先给两个确定性串行顺序（建单先得/确认先得，败者均
     收到 `CAPACITY_FULL`），再做 10 轮 barrier 同步的真实并发，逐轮
     断言恰好一方成功、败者错误码正确、清理后两站名额归零且账本自洽
     （实测胜负混合）；
  2. B→C 的 `HO-REC-01` 确认在 C 已落盘后、回包发出前用 drill 故障
     钩子 `os._exit(137)` 杀死 C（模拟写入后回包前重启）；核对 C 磁盘
     上 `confirmed`+占 1 名额、B 仍 pending 且保留名额；断联期间 B 继续
     新建/完成其他工单且不能完成在途单；重启 C 后用原交接号 `resume`
     收敛，决定性时刻 **B 占 1（另一张本地单）、C 占 1（T-REC-01）**，
     B 完成被 `NOT_OWNER` 拒、只有 C 能完成；幂等重续/重确认/重申请不
     重复占放，同号换内容被拒。
  演示同时跑了一个完整小时窗口（总数 16）并断言 S1/S2/M 状态中没有
  任何工单/交接号，还用子进程调用了 CLI。
- `run_handoff_checks.py`（126 项断言）额外覆盖：进程内 30 轮名额竞争
  压力与两种确定性顺序；CLI 子进程全生命周期与超容量退出码；显式拒绝/
  撤回成功；A→B→C 多跳与旧交接迟到消息隔离；14 轮接收站 CAS 边界
  确认×撤回真实并发（两种结局都出现）与确定性相撞顺序、陈旧 offer/
  withdraw 重放；杀接收站后 offer 未达、恢复后原号重投续办；同号换
  内容的对端通道拒绝；三站审计链；共存集群的离线检视器全绿。

## 目录

```
mpc_hotline/
  crypto.py         模拟 PSK 信道与公证签名
  pki.py            集群密钥/地址/域参数
  net.py            长度前缀 TCP + 安全信道 RPC（含免锁编排方法防回调死锁）
  state.py          持久化状态、哈希链审计日志、封口验证（审计/落盘加锁）
  hotline.py        热线节点（= 站点）：秘密分享、掩码协商、降级 z、交接/回调挂载
  handoff.py        回拨工单交接：工单/交接持久状态、名额账本、CAS 状态机、
                    幂等与内容绑定、断联续办与账本对账
  callback.py       预约回拨：时段席位账本、有效预约、改约原子性、到期执行、
                    取消/过期、回执结算、断联续办与恢复
  callback_sim.py   模拟外呼端 X：持久回执、端侧时钟与控制、故障注入、幂等
  handoff_drive.py  操作员侧 RPC 封装与三站查询聚合
  stat.py           统计机：份额接收、聚合、发布纪律
  master.py         主站：封口集合与公证
  inspector.py      离线单机视图检查（结构性 + 卡方均匀性 + 后验论证）
  drill.py          集群生命周期与演练编排
run_node.py           真实节点服务入口：python3 -I run_node.py <集群> <A|B|C|S1|S2|M|X>
run_handoff_cli.py    交接 + 回调操作/查询 CLI（init/create/request/confirm/
                      reject/withdraw/resume/complete/ticket/handoff/quota/
                      cap/audit/slot-set/slots/reserve/reschedule/cancel/
                      execute-due/resume-callback/reservation/callbacks/
                      endpoint/receipts）
run_handoff_demo.py   交接场景可复跑演示（71 项断言）
run_handoff_checks.py 交接全规则回归（126 项断言）
run_callback_demo.py  预约回拨场景可复跑演示（73 项断言）
run_callback_checks.py 回调全规则回归（123 项断言）
run_drill.py          主故障演练（A=2,B=5,C=9；丙退出；S1 甲第一轮后崩）
run_extra_checks.py   防篡改与对称崩溃补充测试
run_inspect.py        独立视图检查 CLI
```

## 已验证的关键性质（对应题目逐条）

小时统计（原有，回归保持全绿：`run_drill.py` 550/550、
`run_extra_checks.py` 10/10）：

- 甲2乙5丙9、丙封口前退出、集合{甲,乙}、S1 在甲传完第一轮后崩溃 → 仍
  发布 **7**（`single_machine_fallback`）。
- 迟来的丙消息（同文与异文）封口后均被拒；另一集合请求被主站和公证
  双重拒绝，结果不可改写。
- 重复回包返回同一 `result_id`；热线 z 只生成一次、重复从缓存应答。
- 存活统计机磁盘只有份额与被掩码 z，无任何单热线明文；主站目录无任何
  计数材料。
- 对称场景（S2 死、S1 活、集合{乙,丙}=19）同样成立。
- 审计日志改写/删除可检出。

回拨工单交接（新增，`run_handoff_demo.py` 71/71、
`run_handoff_checks.py` 126/126）：

- 每站名额按容量强制；本地建单与接收确认共用同一账本，任何时刻
  `occupied ≤ capacity`，账本与工单状态逐条一致（进程内 30 轮并发
  压力 + 真实服务多轮竞争均验证）。
- 接收站最后一个名额的“本地建单 × 交接确认”真实并发中恰好一方成功，
  败者收到 `CAPACITY_FULL`；两种串行顺序在真实服务上确定性复现。
- 申请在途时原站不能完成工单且仍占名额；确认成功后原站释放、接收站
  占 1 并可完成或转给第三站；完成即归还本站名额；非当前 owner 的
  完成/发起一律 `NOT_OWNER`/状态拒绝。
- 拒绝（含名额不足的确认拒绝）与撤回成功后工单回原站可办理；接收站
  无残留占用。
- 确认与撤回 14 轮真实并发相撞只有一个 CAS 赢家（实测 4 次确认胜、
  10 次撤回胜），确定性顺序覆盖另一分支；事后迟到的 withdraw/offer
  重放不能复活撤回、不能改变已确认归属，也不影响 A→B→C 的后续转派。
- 同交接号换内容在发起侧与接收侧均 `CONTENT_MISMATCH`；同操作重发
  幂等，不重复占/放。
- 已落定交接在确认写入后、回包前进程被杀（returncode 137），重启后
  用原交接号 `resume` 查清 `confirmed` 并清理原站占位；决定性核对
  B=1、C=1，且只有 C 能完成该工单。
- 断联期间其他工单在本站仍可按名额新建/完成；对端不可达只返回
  pending，绝不被当成拒绝；恢复后原号续办可重投 offer/重驱撤回并
  收敛。
- 发起/确认/拒绝/撤回均可按工单号或交接号查到完整结局与操作轨迹；
  三站审计哈希链在高并发与重启后仍然有效。
- 交接流量与小时统计同集群共存：窗口总数仍为 16，S1/S2/M 磁盘与
  离线检视器均不含任何工单/交接数据。

预约回拨（新增，`run_callback_demo.py` 73/73、
`run_callback_checks.py` 123/123）：

- 每站时段 `[start, end)`（含起点、不含终点）与 `max` 可配置并持久化；
  预约成功即占该时段一个名额，与工单原有的在办名额分别计算：预约不占
  工时名额，工时名额满时也不能靠时段空席建单。
- 每张工单同时最多一笔有效预约；重送同号幂等、同号换内容在站端与模拟
  端均 `CONTENT_MISMATCH`；一次拨出（无论接通）即用掉该时段名额。
- 原时段开始前可改约；目标满额时整笔 `CAPACITY_FULL`，原预约与两边名额
  原样保留（可控时钟复现）；成功后旧预约号 `rescheduled` 失效、新号唯一
  有效；旧号的重送/改约/执行与旧回执都不影响新预约。
- 到期执行以模拟端接单时间为准：起点可拨、恰为终点拒拨且不留回执；
  接通则完成工单并归还在办名额，无人接听则工单待办可再约；同一预约号
  在端上只产生一笔回执（重送幂等），重复执行不再拨号。
- 仍有可拨出预约或结果未决时，本站不能手工完成或转出该工单
  （`CALLBACK_ACTIVE`），其他工单照常办理；未拨出的预约到期可结束
  （`expired`）并归还时段名额，工单仍待办。
- 写入后回包前重启（站端 `os._exit(137)`）：磁盘上已结清的两种名额为权威，
  重启后原号续办收敛；留在 `dialing` 的记录归一为 `dialing_uncertain`。
- 端断联或回执查询丢失：执行与续办都不下结论（不取消、不到期、不判未
  拨出），名额保留；恢复后用原预约号查清并结清。端已写回执但回包前被杀，
  重启后回执仍在、原号可查清。
- 取消与拨出相撞：12 轮真实并发中取消成功必无回执（拨号先持久置
  `dialing` 再出网），取消成功后迟到的执行不拨出；未决时取回
  `DIAL_UNCERTAIN`。取消/执行/改约重送均幂等，不重复占放。
- 两个账本的占用在真实服务与磁盘上分别可见（`callbacks`/`receipts`），
  并可与小时统计共存：窗口总数不受影响，S1/S2/M 状态与审计无任何预约/
  外呼/回执数据。
