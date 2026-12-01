# 设备灰度发布事件

沿用原来的试点状态机。全量发布与撤销在同一数据库事务内保存状态和待发送事件。发送任务按序读取 Outbox，收到 Kafka 写入确认后标记已投递。Redis 用带 24 小时过期时间的原子写入记录首次消费，同一事件重复到达时回执保持稳定。原发布状态始终从数据库读取。

## 用本地 Kafka 和 Redis 演示

从本项目目录启动 Docker Compose。Compose 只把 Kafka 与 Redis 映射给本机回环地址。

```powershell
docker compose up -d
$env:ROLLOUT_EVENTS_ENABLED='true'
mvn spring-boot:run
```

也可用已运行的本地服务。通过 ROLLOUT_KAFKA、ROLLOUT_REDIS_HOST、ROLLOUT_REDIS_PORT 配置地址。Compose 使用一次性本地实验实例，建议每次演练使用独立数据库和 Redis 键前缀。

按原《运行说明》提交批次、两条不同设备回执和全量发布，再查询 `GET /rollout/{batch}/delivery`。等状态由 pending 变为 Kafka published、Redis received，再撤销同一批次，观察同批次两条事件。普通 `mvn test` 覆盖原灰度发布和回退。运行真实中间件测试时，Kafka 由 Spring Kafka Test 在本机启动，Redis 使用你启动的实例。

```powershell
$env:RUN_BROKER_TESTS='true'
mvn test
```

测试实际投递推广和撤销，检查重复事件不会改写首次回执，并验证不足两条回执时没有写入 Outbox。可演示数据库已提交、Kafka 尚未确认时 Outbox 仍保留事件。消费侧 Redis 暂时不可用会重试，24 小时后的回执可能过期。数据库仍可查询已投递。该演练的 Redis 记录用于回执展示。

[Spring Kafka 测试文档](https://docs.spring.io/spring-kafka/reference/testing.html) · [Redis SET 命令](https://redis.io/docs/latest/commands/set/)
