# UDP 接收缓冲区按套接字生效：复现记录与实现说明

本目录记录 ChenlongOS（`MF-B/tgoskits`，基线 `ee5248cdf`）普通 IPv4 UDP 套接字
`SO_RCVBUF` 修复的复现材料：Linux 回环对照、修改前后读数与实收统计、缩容用例、
宿主单测结果和实现说明。

## 1. 环境与运行命令

### 1.1 Linux 对照

* WSL2 `Ubuntu 22.04.5 LTS`，内核 `6.18.58.1-microsoft-standard-WSL2`（x86_64）。
* 相关 sysctl：`net.core.rmem_default = 212992`，`net.core.rmem_max = 4194304`，
  `net.core.wmem_default = 212992`。
* 运行：

  ```bash
  cd repro/udp-rcvbuf
  python3 linux_udp_rcvbuf.py
  ```

  输出见 `linux_output.txt`。用例统一为：接收端在回环 `127.0.0.1` 上 `bind` 后设置
  `SO_RCVBUF`，发送端发送 600 个 500 B 的带序号报文，发送结束后接收端才开始读取。

### 1.2 ChenlongOS / ax-net 宿主测试

* 仓库：`MF-B/tgoskits`，基线 `ee5248cdf`，工作分支 `fix/udp-socket-rcvbuf`。
* 工具链：仓库固定的 `nightly-2026-11-13`（`rust-toolchain.toml`）。
* 在 WSL2 Ubuntu 22.04 中运行（仓库根目录）：

  ```bash
  cargo test --locked -p ax-net --features host-test --lib
  ```

  本次运行为了把 Cargo 产物留在 Linux 原生文件系统，额外设置了
  `CARGO_TARGET_DIR=/home/zmyansjtu/tgoskits-target`；命令与判定不变。
* 说明：Windows 宿主无法编译该基线（`ax-cpu`/`cpu-local` 的 x86_64 行内汇编使用
  ELF 汇编语法，MSVC/COFF 目标不支持，与本次改动无关），因此宿主单测在 WSL2
  Linux 中执行。

## 2. Linux 对照结果

### 2.1 `setsockopt(SO_RCVBUF)` 的请求值与 `getsockopt` 读回值

Linux 在 `sock_setsockopt` 中先把请求值按 `net.core.rmem_max` 截断，再乘以 2
（`__sock_set_rcvbuf`，用于抵消 `struct sk_buff` 等开销）并取
`SOCK_MIN_RCVBUF` 下限；`getsockopt` 返回内部保存的这个“翻倍后”的值。
本机实测：

| 请求字节 | 读回字节 | 说明 |
| ---: | ---: | --- |
| 0 / 1 / 1024 | 2304 | 低于下限，读回 `SOCK_MIN_RCVBUF`（2048 + `sizeof(sk_buff)` = 2304） |
| 2048 | 4096 | 翻倍 |
| 4096 | 8192 | 翻倍 |
| 8192 | 16384 | 翻倍 |
| 65536 | 131072 | 翻倍 |
| 131072 | 262144 | 翻倍（本次验收档位） |
| 262144 | 524288 | 翻倍 |
| 3145728 | 6291456 | 未超过 `rmem_max`，翻倍 |
| 8388608 | 8388608 | 请求先被 `rmem_max`(4 MiB) 截断，再翻倍 |

即：`readback = max(2 * min(request, rmem_max), SOCK_MIN_RCVBUF)`；负的 int 请求会先被
转成 `u32` 再参与 `min`，等价于按 `rmem_max` 截断（实测 `-1` 读回 8388608）。

### 2.2 两档接收队列的实收量（发送结束后才开始读）

发送端向两个接收端各发送同一批 600 个 500 B 报文，接收端读空：

| 接收端请求 | 读回 | 实际读出报文数 | 实际读出字节数 | 序号顺序 |
| ---: | ---: | ---: | ---: | :---: |
| 8192 | 16384 | 12 | 6000 | 正常 |
| 131072 | 262144 | 204 | 102000 | 正常 |

大档实收 102000 B，超过原先固定的 64 KiB。Linux 以内核 `sk_buff` 的 `truesize`
记账（每个 500 B 报文约 1.4 KiB），因此相同容量下可容纳的报文数少于按有效载荷记账
的实现。

### 2.3 缩容用例（先排队，再缩小 `SO_RCVBUF`）

| 步骤 | 结果 |
| --- | --- |
| 大档请求 131072，读回 | 262144 |
| 队列中已排队的报文 / 有效载荷 | 204 个 / 102000 B |
| 缩小到请求 8192 后的读回 | 16384 |
| 缩容后读出 | 204 个 / 102000 B，序号与内容保持不变，按原序读出 |
| 读空后重发同一批的实收 | 12 个 / 6000 B（小档容量已生效） |

## 3. ChenlongOS 修改前后对照

本地宿主用例（`net/ax-net` 内存网卡用例）与 Linux 使用同一组参数：600 个 500 B
带序号报文，发送结束后接收端才开始读取；两个接收端分别为 8 KiB / 128 KiB 请求。
完整输出见 `old_red.log`（修改前）与 `new_tests.log`、`full_host_test.log`
（修改后）。

| 环境 | 场景 | 请求字节 | 读回字节 | 实收报文数 | 实收字节数 |
| --- | --- | ---: | ---: | ---: | ---: |
| Linux 回环 | 小档 | 8192 | 16384 | 12 | 6000 |
| Linux 回环 | 大档 | 131072 | 262144 | 204 | 102000 |
| ChenlongOS 修改前 | 小档 | 8192 | 65536 | 131 | 65500 |
| ChenlongOS 修改前 | 大档 | 131072 | 65536 | 131 | 65500 |
| ChenlongOS 修改后 | 小档 | 8192 | 16384 | 32 | 16000 |
| ChenlongOS 修改后 | 大档 | 131072 | 262144 | 524 | 262000 |

修改前两档都读回 65536（固定常量），实收都被 64 KiB 暂存区限制为 131 个 / 65500 B；
修改后两档读回各自的有效容量，大档可一次排队 262000 B（超过原先的 64 KiB）。
ax-net 按有效载荷字节记账，没有 Linux 的 `sk_buff` 开销，因此同等容量下实收报文数
比 Linux 多；读回规则与 Linux 一致。

缩容用例对照：

| 环境 | 缩容前读回 | 缩容后读回 | 已排队（报文/字节） | 缩容后读出（报文/字节） | 顺序/内容 | 读空后重发读出 |
| --- | ---: | ---: | --- | --- | :---: | --- |
| Linux 回环 | 262144 | 16384 | 204 / 102000 | 204 / 102000 | 保持 | 12 / 6000 |
| ChenlongOS 修改前 | 65536 | 65536 | 131 / 65500 | 131 / 65500 | 保持 | 131 / 65500（小档未生效） |
| ChenlongOS 修改后 | 262144 | 16384 | 524 / 262000 | 524 / 262000 | 保持 | 32 / 16000 |

## 4. 完整宿主单测结果

命令：`cargo test --locked -p ax-net --features host-test --lib`

* 修改前（基线）：`test result: ok. 169 passed; 0 failed; ...`（`baseline_test.log`）。
* 修改后：

  ```
  test result: ok. 172 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 2.05s
  ```

  新增的 3 个回归用例：

  * `udp::tests::udp_receive_buffer_readback_matches_linux_rule`
  * `udp::tests::udp_receive_buffer_limits_queued_payload_per_socket`
  * `udp::tests::udp_receive_buffer_shrink_preserves_admitted_datagrams`

完整 172 条用例的逐条输出见 `full_host_test.log`。

Clippy 检查：`cargo xtask clippy --package ax-net` 在 WSL 中无法构建
（宿主机缺少 `libudev-dev`，xtask 依赖链中的 `libudev-sys` 构建脚本失败，
与 ax-net 无关），因此改用与 xtask 相同的原生入口执行：
`cargo clippy --no-deps -p ax-net --features host-test --lib -- -D warnings`
通过（`clippy.log`）。额外对测试目标运行
`cargo clippy --no-deps -p ax-net --features host-test --tests -- -D warnings`
时仅剩 `router.rs` 测试代码中的 `collapsible-if` 告警（基线未改动文件、
既有告警，记录在 `clippy_tests.log`）。

### 4.1 红绿证明

将新增的验收用例（去掉新 API 依赖后）放到修改前的实现上运行（`old_red.log`）：

* `test result: FAILED. 170 passed; 3 failed`；
* 读回用例：`left: 65536, right: 16384`；
* 队列用例：`left: 131, right: 32`；
* 缩容用例：`left: 65536, right: 16384`。

同时 `old_implementation_probe` 直接打印修改前的观测值：

```
PROBE readback small request=8192 -> 65536
PROBE readback big request=131072 -> 65536
PROBE small count=131 bytes=65500
PROBE big count=131 bytes=65500
PROBE after shrink readback=65536
PROBE shrink queued count=131 bytes=65500
PROBE refilled count=131 bytes=65500
```

恢复修复实现后同一组用例全部通过（`new_tests.log`）。

## 5. 实现说明

### 5.1 原先为什么“设置成功但读回不变”

* `net/ax-net/src/general.rs` 的 `GeneralOptions::set_option_inner` 把
  `O::SendBuffer(_) | O::ReceiveBuffer(_)` 当作 no-op：

  ```rust
  O::SendBuffer(_) | O::ReceiveBuffer(_) => {
      // TODO(mivik): implement buffer size options
  }
  ```

  它返回 `Ok(true)`，所以 `setsockopt` 一路成功返回。
* `net/ax-net/src/udp.rs` 的 `UdpSocket::get_option_inner` 对
  `O::ReceiveBuffer` 直接写死常量：

  ```rust
  O::ReceiveBuffer(size) => {
      **size = UDP_RX_BUF_LEN;   // 64 KiB
  }
  ```

  因此任何请求都读回 65536。
* `UdpSocket::new` 创建 smoltcp UDP 套接字时固定分配
  `UDP_RX_BUF_LEN`(64 KiB) 的 `PacketBuffer`；smoltcp 的 `process()` 在接收暂存区满时
  直接丢弃报文，也没有按套接字调整容量的接口。

结论：请求值既没有保存也没有生效，读回值还是常量；真实接收队列固定 64 KiB。

### 5.2 新实现：按套接字记账的接收队列

实现只改 `net/ax-net`，不改依赖（`Cargo.toml`/`Cargo.lock` 不变，仍是
`MF-B/smoltcp` `d02258d`）。

1. **读回规则**（`udp.rs::effective_receive_buffer_capacity`）：

   ```text
   effective = max(2 * min(request, UDP_RCVBUF_MAX_REQUEST), UDP_RCVBUF_MIN)
   ```

   `UDP_RCVBUF_MIN = 2304`（Linux 64 位 `SOCK_MIN_RCVBUF`），
   `UDP_RCVBUF_MAX_REQUEST = 1 MiB`（对应 `net.core.rmem_max` 的请求上限）。
   `setsockopt` 保存该有效值，`getsockopt` 原样读回。8 KiB / 128 KiB 请求分别读回
   16384 / 262144，与 Linux 的翻倍规则一致。

2. **每个套接字一个字节计数队列**（`UdpRxQueue`）：
   * `capacity` 为上面的有效容量，`bytes` 为当前已排队有效载荷字节数；
   * 入队时按到达顺序检查 `bytes + payload_len > capacity`，超出则丢弃该报文
     （对应 Linux `sock_queue_rcv_skb` 的 `sk_rcvbuf` 检查）；
   * 队列按 FIFO 保存完整报文（有效载荷 + 源/目的地址等元数据），供
     `recv/recvfrom/recvmsg` 按原序、原内容读出。

3. **暂存区与用户容量解耦**：smoltcp 的 `UDP_RX_BUF_LEN` 固定暂存区保持 64 KiB，
   但协议轮询在每次 `Interface::poll` 之后立即把 smoltcp 已接收的报文搬进
   `UdpRxQueue`（`service.rs::Service::poll` 调用 `udp::pump_rx_queues`，
   `UdpSocket::try_recv` 也会在读取前补一次）。这样：
   * 单次轮询最多搬走 64 KiB，但多个轮询之间数据累积在队列里，一次排队可超过
     64 KiB（回归用例实测 262000 B）；
   * 队列记账才决定丢弃，固定暂存区不再决定用户可见容量。

4. **缩容时保留已入队报文**：`setsockopt(SO_RCVBUF)` 先按旧容量把暂存区清空入队，
   再更新容量。已经入队的报文不受影响（可能大于新容量），仍按原序读出；此后新到
   报文按新容量丢弃。这与 Linux “缩小 `sk_rcvbuf` 不清空已排队 `sk_buff`”一致。

5. **内存用量上限**：每个 UDP 套接字最多保存 `effective` 字节有效载荷（默认 64 KiB，
   上限 2 MiB），加上固定的 64 KiB smoltcp 暂存区；队列按需增长，不预分配。
   未调用 `setsockopt` 的默认读回保持 65536，与本修改前一致。

6. **并发与生命周期**：全局登记表只保存 `Weak<UdpRxQueue>` 和 smoltcp 句柄，套接字
   析构时先注销再从 socket set 移除，轮询侧不会看到悬空句柄；存在“socket set →
   登记表 → 队列”的统一加锁顺序，避免与 `recv`/`poll` 路径互相死锁。

### 5.3 已知差异与限制

* ax-net 按报文有效载荷字节记账，Linux 按 `sk_buff->truesize`（含内核开销）记账；
  相同读回容量下 ax-net 能容纳更多报文，但不会出现 Linux 中“500 B 报文消耗约
  1.4 KiB 配额”的放大。
* 每次 `Interface::poll` 之间 smoltcp 暂存区仍为 64 KiB；若单次轮询内到达超过
  64 KiB 的 UDP 突发，超出部分在暂存区被丢弃（与修改前一致，非本次回归）。
* `SO_RCVBUFFORCE` 未接入（内核无特权绕过上限语义），仍返回 `ENOPROTOOPT`。
* StarryOS syscall 层通过既有 `Int<usize>` 转换读取 int 请求，负数请求返回 `EINVAL`；
  Linux 对负数是“按 `rmem_max` 截断”的 hint 语义。这是既有转换层的差异，本次未改动
  系统调用层；正数请求（含验收使用的 8 KiB/128 KiB）路径一致。
* 默认 `SO_RCVBUF` 读回仍为 65536（修改前值），未改成 Linux 默认的
  `net.core.rmem_default`。
* 本次按任务要求用 ax-net 宿主用例验证接收路径，未新增 StarryOS QEMU 系统级用例。

### 5.4 改动文件

* `net/ax-net/src/consts.rs`：新增 UDP 接收容量相关常量。
* `net/ax-net/src/udp.rs`：按套接字接收队列、Linux 读回规则、缩容保留、3 个回归用例。
* `net/ax-net/src/service.rs`：`Service::poll` 在 `Interface::poll` 后搬运暂存区。

## 6. Linux 基准源码

* `sock_setsockopt` / `SO_RCVBUF`：
  <https://github.com/torvalds/linux/blob/v6.6/net/core/sock.c#L1185-L1192>
* `__sock_set_rcvbuf`（翻倍与下限）：
  <https://github.com/torvalds/linux/blob/v6.6/net/core/sock.c#L966-L985>
* `SO_RCVBUF` getsockopt 读回：
  <https://github.com/torvalds/linux/blob/v6.6/net/core/sock.c#L1651-L1653>
* 接收队列满丢弃：`__sock_queue_rcv_skb`：
  <https://github.com/torvalds/linux/blob/v6.6/net/core/sock.c#L486-L500>
* `SOCK_MIN_RCVBUF`：
  <https://github.com/torvalds/linux/blob/v6.6/include/net/sock.h#L2554-L2557>
