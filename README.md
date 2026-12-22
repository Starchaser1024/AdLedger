# AdLedger

AdLedger 是用 Java 21 和 Spring Boot 写的广告计费服务。它按广告主和投放计划控制日预算，支持点击和曝光扣费、竞价预占、退款和日终对账。

默认的计费流程分两步。请求进来时先预扣预算，Kafka 消费者随后把计费事件和账户流水写入 MySQL。客户端超时重试时要沿用原来的 `eventId`。

## 本地运行

需要 JDK 21、Maven 3.9 和 Docker Compose v2。示例脚本只用 Python 3 标准库。以下命令在仓库根目录用 Bash 执行。

```bash
read -rsp '本地 MySQL 密码 ' MYSQL_ROOT_PASSWORD && echo
export MYSQL_ROOT_PASSWORD
docker compose -f docker/docker-compose.yml up -d --wait
mvn -DskipTests package
java -jar target/ad-billing-ledger-1.0.0.jar --server.address=127.0.0.1
```

首次启动时设置一个非空密码。Compose 会保留 MySQL 数据卷，以后启动要输入同一个密码。MySQL、Redis 和 Kafka 分别使用本机的 `13306`、`16379` 和 `19092` 端口。服务启动时由 Flyway 建表。

## 重试一次点击

在另一个终端检查服务状态，看到 `UP` 后运行[示例](examples/click.py)。

```bash
curl -fsS http://127.0.0.1:18080/actuator/health
python3 examples/click.py
```

脚本给新账户充值 10 元，创建一个每次点击 0.20 元的计划，然后用同一个 `eventId` 连发两次请求。第一次返回 `ACCEPTED`，第二次返回 `DUPLICATE`。最终应当只有一笔扣款。

```text
AD_DEDUCT  0.20 CNY   CASH  10.00 -> 9.80 CNY
Redis balance: 5.00 CNY
```

`POST /api/v1/billing/events` 返回 `accepted=true` 只表示入口受理了请求。脚本会轮询 `GET /api/v1/advertisers/{id}/ledger`，直到查到这笔流水。金额字段使用整数微元，1 元等于 1,000,000 微元。

## 账本还有 9.80 元，为什么 Redis 里只有 5 元？

默认配置下，节点可以一次从 Redis 领走 5 元预算，在本地逐次扣减。这笔额度叫作租约。上面的例子里，第一次点击用了 0.20 元，节点还持有 4.80 元，Redis 里剩下 5 元可供其他节点领取。两笔加起来就是账本上的 9.80 元。

- [计费入口](src/main/java/com/adledger/application/billing/RealtimeBillingEngine.java) 先检查计划状态和重复事件。本地额度不足时，[Lua 脚本](src/main/resources/lua/acquire_lease_or_deduct.lua) 会一起检查账户余额、广告主日预算和计划日预算。预算接近用完时，脚本按单次费用扣减。
- [Kafka 消费端](src/main/java/com/adledger/application/consumer/BillingKafkaConsumers.java) 按分区组织批次。[结算逻辑](src/main/java/com/adledger/application/account/AccountLedgerService.java) 逐笔保存计费事件，按广告主和子账户汇总流水。赠款先于现金扣除，有到期日的赠款优先扣最早到期的批次。
- 节点失联后，其他节点可以[回收过期租约](src/main/resources/lua/reap_expired_lease.lua)。结算时会检查租约版本，避免旧节点恢复后继续使用已回收的额度。

## 测试与压测

**请使用独立的测试环境。** 完整测试套件和部分[压测脚本](benchmarks/)会清空数据表或执行 Redis `FLUSHALL`。

用 Ctrl+C 正常停止应用，保留 Compose 启动的依赖，在已设置 `MYSQL_ROOT_PASSWORD` 的终端运行集成测试。如果强制结束了 JVM，先等 Kafka 释放旧消费者的分区，否则测试可能在等待结算时超时。

```bash
mvn -Dtest=AdLedgerFullChainIntegrationTest test
```

首次压测前先启动一次应用完成建表，然后停止应用。以下两个脚本会自行启动 JVM，需要 Linux 和 Python 3.10 以上版本。新报告写入 `target/benchmarks/`，[outputs](outputs/) 保留了之前的测试记录。

| 场景 | 命令 |
| --- | --- |
| 观察请求结束后还有多少消息等待结算 | `python3 benchmarks/run_scale_500k_zipf_bench.py` |
| 暂停、恢复和强制终止第二个 JVM，检查预算回收 | `python3 benchmarks/run_multi_node_chaos_bench.py` |

## 压测记录

[50 万次请求的压测](outputs/scale_500k_zipf_steady_state.json)使用了 1,000 个广告主、64 个并发线程。流量最多的 20 个广告主占了一半请求。

| 统计范围 | 结果 |
| --- | --- |
| HTTP 入口，扣除 1 万次预热请求 | 8,574 请求/秒，P99 为 20.04 ms |
| 最后一个请求返回后，等待消费者处理完积压 | 78.71 秒 |
| 从预热开始到 51 万条事件全部结算 | 平均 3,610 条/秒，1,186 次批量事务 |

[双节点故障测试](outputs/v4_multi_node_chaos_report.json)中，一个节点先暂停 4.2 秒，恢复后又被强制终止。压测阶段受理了 4,800 次请求，整场测试最终记录了 4,741 笔结算。对账没有发现余额差异，但报告没有逐个核对受理和结算的 `eventId`，无法据此判断哪些请求最终入账。
