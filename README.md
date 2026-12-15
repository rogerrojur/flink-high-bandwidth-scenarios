# Flink 实时训练样本流的八类大带宽场景

在短视频推荐中，假设每秒有 50 万次请求，每次返回 20 个视频。每个请求有 38 KB 公共特征，每个视频另有 2 KB 特征。**同样的训练信息，按请求打包要传 39 GB/s，按视频复制公共特征要传 400 GB/s。** 后者持续 30 天，累计约 1.04 EB。

本仓库沿着搜索、广告和推荐的训练链路，分析数据在哪里变大、Flink 需要保留哪些状态，以及怎样用实测判断瓶颈。上述数字和下表都是容量算例，企业披露的数据单独列在[生产案例与原始资料](docs/cases.md)。

## 从在线推理到模型更新

```mermaid
flowchart LR
    A["在线推理特征快照"] --> K["Kafka 特征流"]
    B["曝光、点击、购买"] --> L["Kafka 行为流"]
    K --> J["Flink 按请求和物品关联"]
    L --> J
    J --> S["采样与特征组装"]
    H["历史序列与向量库"] --> S
    S --> T["训练样本流"]
    T --> W["在线训练"]
    T --> D["样本入湖"]
    D --> R["历史回放与追赶训练"]
    R --> W
```

图中 Flink 负责生成样本。训练进程消费样本并更新模型，参数同步和梯度通信另计。实际架构可参考[字节跳动 Monolith 图 4](https://arxiv.org/pdf/2209.07663#page=4)。

## 八类场景速查

| 场景 | 造成压力的操作 | 示例结果 | 观察位置 |
| --- | --- | ---: | --- |
| [01 · 在线特征快照](docs/scenarios.md#snapshot) | 每秒 100 万个请求各记录 250 KB | 250 GB/s | 特征流入口 |
| [02 · 实时样本拼接](docs/scenarios.md#join) | 每秒 100 GB 的特征全部等待 20 分钟 | 120 TB | 单侧驻留数据量 |
| [03 · 用户长序列](docs/scenarios.md#sequence) | 每秒 100 万条样本各附带 1 万次历史行为 | 320 GB/s | 序列组装出口 |
| [04 · 多模态向量](docs/scenarios.md#embedding) | 每秒 100 万次请求各附带 50 个 4096 维 FP16 向量 | 409.6 GB/s | 向量传输边界 |
| [05 · 一次请求展开为多条样本](docs/scenarios.md#expansion) | 对 20 个候选重复写入公共特征 | 39 → 400 GB/s | 展开前后 |
| [06 · 多模型与多实验分发](docs/scenarios.md#fanout) | 10 个消费组各自完整读取 100 GB/s | 1 TB/s | 消息系统聚合读出口 |
| [07 · 历史回放与追赶训练](docs/scenarios.md#replay) | 在 24 小时内读完 1 EB | 11.57 TB/s | 存储读出口 |
| [08 · 用户级延迟拼接](docs/scenarios.md#user-join) | 一个热用户的定时器触发 5,000 次特征读取，每次 32 KB、20 ms | 160 MB，串行 100 秒 | 单次回调与特征服务读出口 |

各行假设独立，不能直接求和。数字采用十进制单位，默认忽略压缩、副本和协议开销。

**排查样本 Joiner 的反压时**，第 02 类看等待反馈期间要保留多少数据，第 08 类看单个用户到期时要集中读取多少特征。可按[热用户对照实验](docs/benchmark.md#user-join)分别验证分块、异步读取、提前预取和灵衢共享缓存的效果。

## 如何判断是否达到 EB 级

先说清楚统计的是**库存、期间新增、累计读取，还是同一份数据的多次传输**。[Primus 论文](https://www.usenix.org/system/files/atc25-shan-jixi.pdf#page=2)披露的 7 EB 是字节跳动深度推荐模型的训练数据总量。要从总量推算带宽，还需知道读取比例、重复次数和完成期限。

| 累计传输 1 EB 所用时间 | 持续有效吞吐 | 对应比特率 |
| --- | ---: | ---: |
| 365 天 | 31.71 GB/s | 253.68 Gbit/s |
| 90 天 | 128.60 GB/s | 1.03 Tbit/s |
| 30 天 | 385.80 GB/s | 3.09 Tbit/s |
| 7 天 | 1.65 TB/s | 13.23 Tbit/s |
| 1 天 | 11.57 TB/s | 92.59 Tbit/s |

## 用自己的参数复算

在仓库根目录运行 [Python 脚本](capacity.py)，只使用 Python 3.9+ 标准库。以下命令依次计算样本展开、窗口驻留、历史回放和热用户的特征读取耗时。

```sh
python capacity.py expansion --qps 500000 --items 20 --shared-kb 38 --item-kb 2
python capacity.py join --gb-per-sec 100 --minutes 20
python capacity.py replay --pb 1000 --hours 24
python capacity.py joiner --rpcs 5000 --latency-ms 20 --concurrency 64 --prefetch-seconds 1
```

运行 `python capacity.py` 可依次查看八个默认算例。脚本只做理论估算，不连接 Kafka、Flink 或特征服务。

- [八类场景详解](docs/scenarios.md)给出每个公式、替换参数的方法及对应的优化代价。
- [生产案例与原始资料](docs/cases.md)列出可追溯的论文与工程文章，标明每个数字的测量位置。
- [压测和瓶颈定位](docs/benchmark.md)从小规模对照实验开始，检查数据正确性、反压、状态和故障恢复。
