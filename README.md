# 设备灰度发布门禁

配置先发到一个站点。设备确认后，系统还会检查有多少设备提交了遥测、总请求量是否足够，以及合计错误率是否超出阈值。

## 第一次打开

给设备先小范围更新，再看指标决定是否全量发布。 演示：无样本时等待，100 次请求错误率 3% 时拦截，补样本降至 2% 后允许发布。最后执行撤销。

在仓库目录先运行这条命令。

~~~sh
mvn test
~~~

[查看完整运行步骤](#运行与演示)

## 新增功能

- 按批次启用遥测门禁。决策可查询为 WAITING、BLOCKED 或 READY，同时输出各设备的请求数与错误数。
- 只接收已确认试点配置的设备上报。同一编号与相同计数重试时结果相同，同编号换计数返回 409。
- 在持有发布状态锁的事务里完成检查、推进状态和写入 Outbox。被拦截的发布没有 promoted 事件；已发送的事件可以沿用原 Kafka 和 Redis 回执。

## 运行与演示

需要 JDK 17+ 和 Maven。启动后使用本机 H2，默认地址为 `127.0.0.1:8080`。

```sh
mvn test
mvn spring-boot:run
```

在另一个终端运行真实 HTTP 演示，需要 Python 3.10+。

```sh
python demo_gate.py
```

样例按顺序得到 WAITING（回执已齐但没有遥测）、BLOCKED（100 次请求，错误率 3%）、READY（150 次请求，错误率 2%），然后全量发布并撤销。门禁按请求量加权，错误率恰好等于阈值时允许发布。

| 接口 | 用途 |
| --- | --- |
| `POST /rollout` | 传入 `value`、`pilotSite` 和可选 `gate`，创建试点批次 |
| `PUT /rollout/{batch}/receipt` | 设备确认试点配置 |
| `PUT /rollout/{batch}/telemetry/{sampleId}` | 传入 `node`、`requests` 和 `errors`，保存一个独立样本 |
| `GET /rollout/{batch}/gate` | 查看判定和各节点计数 |
| `POST /rollout/{batch}/promote` | 试点回执与门禁同时满足后全量发布 |

样本应来自互不重叠的统计窗口，编号在同一个批次内唯一。发布和撤销后保留历史报告。省略 `gate` 即可按基础版的规则操作。启用实际消息投递和 Broker 回归请看 [Kafka 与 Redis 运行说明](Kafka与Redis运行说明.md)。

代码从原作品集的简历19项目2延伸。参考了 Argo Rollouts 的指标判定思路。 [Argo Rollouts Analysis](https://argo-rollouts.readthedocs.io/en/stable/features/analysis/)
