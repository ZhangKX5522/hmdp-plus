# 黑马点评 Plus 后端技术栈包级解析

## 1. 项目模块与包结构速览

### 1.1 根模块（按技术栈拆分）
- `hmdp-core-service`：业务主服务，包含 **Controller / Service / Mapper / Kafka / Cache / Init / Config**。
- `hmdp-redis-tool-framework`：Redis 工具能力，含 **redis封装、限流、秒杀令牌**。
- `hmdp-mq-framework`：MQ 抽象层，封装 Kafka **生产者/消费者基类**。
- `hmdp-redisson-framework`：分布式锁、布隆过滤器、延迟队列、幂等组件等。
- `hmdp-sharding`：ShardingSphere 分库分表能力。
- `hmdp-common`：常量、异常、Spring 环境工具。

### 1.2 核心业务包（`hmdp-core-service/src/main/java/org/javaup`）
- `controller`：API 入口。
- `service` / `service.impl`：业务编排与事务。
- `mapper`：MyBatis-Plus 持久层。
- `config`：SpringMVC、Jackson、异常处理配置。
- `kafka`：秒杀下单消息、缓存失效广播消息。
- `cache`：本地缓存与缓存失效发布。
- `init`：启动预热（布隆过滤器、缓存清理、时间滚动）。
- `utils`：登录拦截、Token 刷新、Redis 锁、缓存工具。

---

## 2. Spring 技术栈（Spring Boot / Spring MVC / Spring AOP）

## 2.1 `org.javaup.config` + `org.springframework.*`

### 应用环节
- **登录链路**：`MvcConfig` 注册 `RefreshTokenInterceptor` 与 `LoginInterceptor`，实现“先刷新登录态，再校验是否登录”。
- **统一异常返回**：`WebExceptionAdvice` 将业务异常、参数校验异常统一转换为 `Result`。
- **JSON 序列化一致性**：`JacksonCustom` 统一日期与数值序列化，减少前后端格式歧义。
- **自动装配**：通过 `META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports` 自动加载 `HmdpCommonAutoConfig`。

### 核心作用
- 解决接口层“认证、序列化、异常”三类横切问题，避免污染业务代码。
- 用 **AOP + 自动配置** 把通用能力组件化，提升工程可维护性。

### 关键实现细节
- `MvcConfig#addInterceptors()`：
  - `RefreshTokenInterceptor` 顺序 `order(0)` 全路径生效。
  - `LoginInterceptor` 顺序 `order(1)`，白名单放行 `/shop/**`、`/voucher/**`、`/user/login` 等。
- `RefreshTokenInterceptor`：
  - 从请求头 `authorization` 取 token。
  - 读取 `LOGIN_USER_KEY + token` 的 Redis Hash。
  - 命中后写入 `UserHolder(ThreadLocal)` 并续期。
- `HmDianPingApplication`：
  - `@MapperScan("org.javaup.mapper")`。
  - `@EnableAspectJAutoProxy(exposeProxy = true)`，支持 AOP 自调用场景。

### 面试高频考点
- **SpringMVC 拦截器链顺序设计**：先刷新 token，再做鉴权。
- **ThreadLocal 用户上下文**：请求结束统一 `remove`，避免线程复用导致脏数据。
- **全局异常处理**：把业务错误转成稳定错误码/错误消息返回。

---

## 2.2 `org.javaup.service.impl` 中的 AOP 注解能力（来自 redisson framework）

### 应用环节
- 秒杀券更新、库存更新、缓存删除等关键路径使用 `@ServiceLock`。
- 秒杀下单消费使用 `@RepeatExecuteLimit` 做消息幂等控制。

### 核心作用
- 在高并发下解决 **并发写冲突** 与 **重复消费**。

### 关键实现细节
- `SeckillVoucherServiceImpl#queryByVoucherId()` 使用 `@ServiceLock(Read)`。
- `SeckillVoucherInvalidationConsumer#delCache()` 使用 `@ServiceLock(Write)`。
- `VoucherOrderServiceImpl#createVoucherOrderV2()` 使用 `@RepeatExecuteLimit(name=SECKILL_VOUCHER_ORDER, keys={"#message.uuid"})`。

### 面试高频考点
- **分布式读写锁场景划分**：读路径防并发重建，写路径保证单点更新。
- **幂等键设计**：用消息 UUID 作为幂等键，消费重复时快速短路。

---

## 3. SSM 技术栈（Spring + SpringMVC + MyBatis / MyBatis-Plus）

## 3.1 `controller` 包：接口层

### 应用环节
- `ShopController`：商户查询、分页查询、更新。
- `UserController`：验证码登录、签到。
- `VoucherController`：普通券/秒杀券创建、更新、订阅。
- `VoucherOrderController`：秒杀令牌签发、抢券下单、取消订单、触发对账。

### 核心作用
- 明确 API 边界，把参数校验与业务编排隔离。

### 关键实现细节
- 秒杀入口分两步：
  - `/voucher-order/seckill/token/{id}`：先发令牌并限流。
  - `/voucher-order/seckill/{id}`：校验令牌后执行秒杀。
- Controller 仅做轻编排，核心逻辑下沉至 Service。

### 面试高频考点
- **防刷设计**：先限流 + 动态令牌，再进入扣库存。
- **接口拆分设计**：发令牌与下单分离，降低无效请求直达核心链路。

---

## 3.2 `service.impl` 包：业务层

### 应用环节
- `ShopServiceImpl`：商户缓存查询、缓存更新删除。
- `UserServiceImpl`：短信登录、token会话、签到位图统计。
- `VoucherServiceImpl`：秒杀券创建/更新、库存更新、订阅与提醒调度。
- `VoucherOrderServiceImpl`：秒杀下单核心链路（Lua 预扣 + Kafka 异步落库 + 对账回滚）。
- `BlogServiceImpl` / `FollowServiceImpl`：点赞、关注、粉丝收件箱。

### 核心作用
- 承接复杂业务状态机：**库存、资格、订单状态、订阅状态、补偿回滚**。

### 关键实现细节
- `VoucherOrderServiceImpl#doSeckillVoucherV2()`：
  - 查询秒杀券信息与库存预热。
  - 校验用户等级。
  - 调用 Lua 原子校验并预扣库存。
  - 发送 `SeckillVoucherMessage` 到 Kafka 异步建单。
- `VoucherOrderServiceImpl#createVoucherOrderV2()`：
  - 校验一人一单。
  - DB 扣库存 + 落订单 + 落路由表 + 写对账日志。
- `VoucherServiceImpl#subscribe()/unsubscribe()`：
  - 维护订阅集合 SET、订阅队列 ZSET、状态 HASH。

### 面试高频考点
- **同步改异步**：请求线程仅做资格判定与预扣，建单落库异步化。
- **一人一单双保险**：Lua 集合去重 + DB 查询兜底。
- **订阅候补队列**：取消订单或加库存时自动补发给最早候补用户。

---

## 3.3 `mapper` + `resources/mapper`：持久层

### 应用环节
- 大多数表通过 `BaseMapper<T>` + MyBatis-Plus Lambda 条件构建。
- `VoucherMapper.xml` 自定义 SQL 做券与秒杀券联表查询。
- `SeckillVoucherMapper#rollbackStock()` 注解 SQL 处理库存回滚。

### 核心作用
- 兼顾开发效率（MP）与复杂查询可控性（XML / 注解 SQL）。

### 关键实现细节
- `VoucherMapper#queryVoucherOfShop()`：`tb_voucher LEFT JOIN tb_seckill_voucher`。
- `VoucherOrderRouterMapper#findTopBuyerUserIdsByShop()`：按店铺统计高频购买用户。
- `mybatis-plus` 配置启用分页插件 `PaginationInnerInterceptor(DbType.MYSQL)`。

### 面试高频考点
- **MP 与 XML 混用策略**：简单 CRUD 用 MP，复杂联表走 XML。
- **库存更新 SQL**：`stock = stock - 1 and stock > 0` 避免超卖。

---

## 4. Redis 技术栈（缓存 + 限流 + 令牌 + 分布式数据结构）

## 4.1 Redis 封装包：`hmdp-redis-tool-framework/hmdp-redis-framework`

### 应用环节
- 项目统一通过 `RedisCache`/`RedisCacheImpl` 操作 Redis，减少业务层直接依赖原生命令。

### 核心作用
- 把 String/Hash/Set/ZSet/TTL 等能力抽象成统一 API，降低业务代码复杂度。

### 关键实现细节
- 自动配置：`RedisCacheAutoConfig` 注入 `RedisCacheImpl`。
- `RedisKeyBuild + RedisKeyManage` 统一 Key 生成，避免 Key 散乱。

### 面试高频考点
- **Redis Key 规范化**：集中管理 key 前缀和维度，便于运维排障。
- **封装收益**：易切换、易打点、易统一序列化策略。

---

## 4.2 商户缓存与缓存保护：`ShopServiceImpl` / `CacheClient` / `init`

### 应用环节
- 商户详情查询、秒杀券详情查询。

### 核心作用
- 减少 DB 压力并防御缓存穿透/击穿。

### 关键实现细节
- 商户查询主路径 `queryByIdV4`：
  - 先读 Redis。
  - 布隆过滤器判断是否可能存在。
  - 空值 key 二次判空。
  - 分布式锁重建缓存。
- 启动时 `BloomFilterDataInit` 预热商户/券 id 到布隆过滤器。
- 启动时 `DelCacheDataInit` 清空关键缓存，避免旧数据污染。

### 面试高频考点
- **缓存穿透**：布隆过滤器 + 空值缓存。
- **缓存击穿**：分布式锁 + 双重检查。
- **缓存一致性**：更新 DB 后删除缓存，券更新额外发失效广播。

---

## 4.3 用户登录态与签到：`UserServiceImpl` + 拦截器

### 应用环节
- 手机验证码登录、会话续期、签到统计。

### 核心作用
- 用 Redis 取代 Session，支持无状态扩展；签到统计从表结构转位图，节省存储。

### 关键实现细节
- 登录后 `LOGIN_USER_KEY:{token}` 存 Hash，设置 TTL。
- `RefreshTokenInterceptor` 每次请求续期。
- 签到：`SETBIT`；连续签到统计：`BITFIELD + 位运算`。

### 面试高频考点
- **为什么用 Hash 存登录态**：字段级读取、序列化轻量。
- **位图统计连续签到**：空间 O(n/8)，性能高。

---

## 4.4 秒杀核心 Redis 结构：`VoucherOrderServiceImpl` + Lua

### 应用环节
- 秒杀下单资格校验、库存预扣、一人一单校验、对账日志入 Redis。

### 核心作用
- 把“判定 + 扣减 + 去重”放进 Lua 原子执行，避免并发竞态。

### 关键实现细节
- `seckillVoucher.lua` 关键逻辑：
  - 校验活动时间、状态、库存。
  - `SISMEMBER` 校验是否已购。
  - `INCRBY` 扣库存、`SADD` 记录已购。
  - `HSET` 记录 trace 日志。
- 回滚脚本 `seckillVoucherRollBack.lua`：消费失败时恢复用户集合并重置库存缓存。

### 面试高频考点
- **Lua 原子性优势**：避免多条 Redis 命令中间态。
- **只在 Redis 预扣，不直接 DB 扣减**：先抗流量，再异步落库。

---

## 4.5 限流与动态令牌：`hmdp-redis-rate-limit-framework`

### 应用环节
- 秒杀令牌签发接口、秒杀下单接口的用户/IP 维度限流。

### 核心作用
- 防止刷接口、脚本攻击和突发流量击穿。

### 关键实现细节
- `RedisRateLimitHandler` 支持两种算法：
  - 滑动窗口（`rateLimitSliding.lua`）。
  - 令牌桶（`tokenBucket.lua`）。
- `SeckillAccessTokenServiceImpl`：签发一次性短 TTL token，消费即失效。
- `VoucherOrderController` 先 `RateLimitHandler.execute()` 再校验 accessToken。

### 面试高频考点
- **限流 + 令牌双层保护**：先削峰，再过滤非法请求。
- **仅部分实现说明**：这里实现了 **IP/User 维度限流 + 动态令牌**，未实现多级网关协同限流。

---

## 5. Kafka 技术栈（异步建单 + 缓存失效广播）

## 5.1 MQ 封装层：`hmdp-mq-framework`

### 应用环节
- 统一消息包装、统一发送回调、统一消费模板。

### 核心作用
- 业务代码不直接散落 Kafka API，提升复用性与可观测性。

### 关键实现细节
- `AbstractProducerHandler`：
  - 统一 `sendPayload/sendRecord/sendToDlq`。
  - 统一发送成功/失败回调。
- `AbstractConsumerHandler`：
  - 统一 `beforeConsume/doConsume/afterConsume*` 生命周期。
- `MessageExtend<T>`：封装 `uuid/key/headers/producerTime/messageBody`。

### 面试高频考点
- **模板方法模式在 MQ 的应用**：框架定义流程，业务填充处理。

---

## 5.2 秒杀下单消息链路：`kafka/producer` + `kafka/consumer`

### 应用环节
- 下单请求线程把秒杀消息投递 Kafka，消费者异步创建订单。

### 核心作用
- **削峰解耦**：将创建订单从同步链路剥离，缩短接口 RT。

### 关键实现细节
- 生产者：`SeckillVoucherProducer`。
- 消费者：`SeckillVoucherConsumer`。
  - `beforeConsume` 做延迟消息判定（超阈值回滚）。
  - `doConsume` 调 `createVoucherOrderV2`。
  - `afterConsumeFailure` 触发 Redis 回滚并写对账日志。
- 线程池异步做非关键动作：清订阅队列、Top 买家统计、自动发券通知。

### 面试高频考点
- **最终一致性闭环**：消费失败 -> Redis 回滚 -> 失败日志 -> 对账任务修复。
- **仅部分实现说明**：当前实现了 **生产者/消费者/DLQ 与失败补偿**，但消费端 offset 使用自动提交，未做手动提交精细控制。

---

## 5.3 缓存失效广播链路：`SeckillVoucherInvalidation*`

### 应用环节
- 秒杀券信息更新后，广播缓存失效消息，通知各实例删除本地缓存与 Redis 缓存。

### 核心作用
- 解决多实例部署下本地缓存不一致问题。

### 关键实现细节
- 发布端：`SeckillVoucherCacheInvalidationPublisher#publishInvalidate()`。
- 消费端：`SeckillVoucherInvalidationConsumer#delCache()` 在写锁下删除：
  - 本地 Caffeine。
  - Redis 券详情、库存、空值缓存。
- 失败重试 + DLQ：`SeckillVoucherInvalidationProducer` 支持退避重试与 `.DLQ` 投递。

### 面试高频考点
- **本地缓存一致性**：数据库更新 -> 删除缓存 -> MQ 广播二次失效。
- **DLQ 兜底**：广播失败消息落 DLQ，避免静默丢失。

---

## 6. 业务包与技术栈结合点（面试叙事模板）

## 6.1 商户查询（`ShopController` -> `ShopServiceImpl` -> Redis/DB）
- 做了什么：**Redis 缓存 + 布隆过滤器 + 分布式锁重建**。
- 解决什么问题：高并发下 DB 压力、缓存穿透、缓存击穿。
- 技术亮点：`queryByIdV4` 的多层防护链路。

## 6.2 用户登录（`UserController` -> `UserServiceImpl` -> Interceptor）
- 做了什么：**验证码登录 + Redis Token 会话 + 自动续期**。
- 解决什么问题：无状态会话管理与鉴权性能。
- 技术亮点：双拦截器顺序与 ThreadLocal 用户上下文。

## 6.3 秒杀下单（`VoucherOrderController` -> `VoucherOrderServiceImpl` -> Lua + Kafka）
- 做了什么：**限流 + 动态令牌 + Lua 预扣库存 + Kafka 异步建单**。
- 解决什么问题：高并发场景下超卖、重复下单、同步链路过长。
- 技术亮点：失败回滚与对账补偿闭环。

## 6.4 用户点评与关注（`BlogServiceImpl` / `FollowServiceImpl`）
- 做了什么：点赞用 ZSet，推送收件箱用 ZSet，共同关注用 Set 交集。
- 解决什么问题：社交关系与时间线查询性能。
- 技术亮点：`FEED_KEY` 滚动分页（score + offset）。

## 6.5 优惠券提醒与候补（`VoucherServiceImpl` + `ConsumerDelayedVoucherReminder`）
- 做了什么：订阅队列 + 延迟提醒 + 自动补发。
- 解决什么问题：用户抢券体验与库存释放后再分配。
- 技术亮点：ZSet 最早订阅者优先、通知去重。

---

## 7. SSM + 分库分表整合要点

### 应用环节
- `application.yml` 使用 `ShardingSphereDriver`。
- `shardingsphere.yaml` 对用户、券、订单、对账日志等表分库分表。

### 核心作用
- 在订单与券场景下提升写入吞吐和数据规模上限。

### 关键实现细节
- 订单表：按 `user_id` 分库、按 `voucher_id` 分表。
- 路由表/对账日志：按 `order_id` 路由，便于关联查询与修复。

### 面试高频考点
- **为什么保留路由表**：跨分片快速定位订单。
- **广播表使用场景**：低写高读、全局共享的小表。

---

## 8. 技术亮点总结（可直接背）

- **Redis + Lua 原子预扣库存**，在请求入口完成资格判定与快速失败。
- **Kafka 异步建单 + 回滚补偿 + 对账任务**，形成最终一致性闭环。
- **缓存保护三件套**：布隆过滤器、空值缓存、分布式锁重建。
- **动态秒杀令牌 + IP/User 双维限流**，提升秒杀入口抗刷能力。
- **订阅候补 + 自动发券**，把“库存释放”转化为可运营能力。
- **本地缓存 + MQ 失效广播**，解决多实例缓存一致性问题。

