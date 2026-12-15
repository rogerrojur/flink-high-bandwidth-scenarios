"""估算样本流量和突发特征读取耗时，直接运行可查看所有默认算例。"""

import argparse
import math


KB = 10**3
MB = 10**6
GB = 10**9
TB = 10**12
PB = 10**15
EB = 10**18
DAY = 86_400


def positive(value):
    number = float(value)
    if not math.isfinite(number) or number <= 0:
        raise argparse.ArgumentTypeError("请输入有限的正数")
    return number


def nonnegative(value):
    number = float(value)
    if not math.isfinite(number) or number < 0:
        raise argparse.ArgumentTypeError("请输入有限的非负数")
    return number


def count(value):
    number = int(value)
    if number <= 0:
        raise argparse.ArgumentTypeError("请输入正整数")
    return number


def amount(size):
    for unit, scale in (("EB", EB), ("PB", PB), ("TB", TB), ("GB", GB),
                        ("MB", MB), ("KB", KB)):
        if size >= scale:
            return f"{size / scale:.8g} {unit}"
    return f"{size:.8g} B"


def flow(label, per_second):
    print(f"{label}  {amount(per_second)}/s  |  1 天 {amount(per_second * DAY)}"
          f"  |  30 天 {amount(per_second * DAY * 30)}")


def snapshot(args):
    flow("快照输入", args.qps * args.kb * KB)


def join(args):
    size = args.gb_per_sec * GB * args.minutes * 60
    print(f"单侧逻辑驻留量  {amount(size)}  |  假设全量保留 {args.minutes:g} 分钟")


def sequence(args):
    row = args.length * args.event_bytes
    flow(f"完整序列（每条 {amount(row)}）", args.qps * row)


def embedding(args):
    vector = args.dims * args.bytes_per_dim
    flow(f"内联向量（每个 {amount(vector)}）", args.qps * args.items * vector)


def expansion(args):
    packed = args.qps * (args.shared_kb + args.items * args.item_kb) * KB
    expanded = args.qps * args.items * (args.shared_kb + args.item_kb) * KB
    flow("按请求打包", packed)
    flow("逐候选展开", expanded)
    print(f"展开倍数 {expanded / packed:.2f}  |  共享字段可节省 {1 - packed / expanded:.2%}")


def fanout(args):
    flow("写入", args.gb_per_sec * GB)
    flow("消费组合计读取", args.gb_per_sec * GB * args.groups)


def replay(args):
    rate = args.pb * PB / (args.hours * 3600)
    print(f"读取 {amount(args.pb * PB)}，限时 {args.hours:g} 小时"
          f"  |  平均需要 {amount(rate)}/s（{rate * 8 / GB:.8g} Gbit/s）")


def joiner(args):
    size = args.rpcs * args.response_kb * KB
    latency = args.latency_ms / 1000
    rounds = (args.rpcs + args.concurrency - 1) // args.concurrency
    qps_time = args.rpcs / args.qps
    read_time = size / (args.read_mb_per_sec * MB)
    # 三项约束可以重叠，取最大值估算取数下限。
    serial = max(args.rpcs * latency, qps_time, read_time)
    parallel = max(rounds * latency, qps_time, read_time)
    remaining = max(0, parallel - args.prefetch_seconds)
    print(f"单用户单次触发  {args.rpcs} 次 RPC  |  响应合计 {amount(size)}")
    print(f"耗时下限  并发 {args.concurrency} 分 {rounds} 轮 {rounds * latency:.8g} s"
          f"  |  服务配额 {qps_time:.8g} s  |  响应带宽 {read_time:.8g} s")
    print(f"理想取数耗时  串行 {serial:.8g} s  |  并发 {parallel:.8g} s"
          f"  |  提前 {args.prefetch_seconds:g} s 预取，到期后剩余 {remaining:.8g} s")


def main():
    parser = argparse.ArgumentParser(
        description="估算十进制逻辑载荷和突发特征读取耗时。省略子命令时展示全部默认算例。"
    )
    commands = parser.add_subparsers(dest="scenario")
    scenarios = []

    def scenario(func, title, *options):
        sub = commands.add_parser(
            func.__name__, help=title, description=title,
            formatter_class=argparse.ArgumentDefaultsHelpFormatter,
        )
        for flag, dtype, default, description in options:
            sub.add_argument(flag, type=dtype, default=default, help=description)
        sub.set_defaults(run=func)
        scenarios.append(func.__name__)

    requests = ("--qps", positive, 1_000_000, "每秒请求数")
    stream = ("--gb-per-sec", positive, 100, "输入速率，单位 GB/s")
    scenario(snapshot, "在线特征快照", requests, ("--kb", positive, 250, "每请求 KB 数"))
    scenario(join, "单侧窗口驻留", stream, ("--minutes", positive, 20, "驻留分钟数"))
    scenario(sequence, "用户历史序列",
             ("--qps", positive, 1_000_000, "每秒样本数"),
             ("--length", count, 10_000, "每个序列的行为数"),
             ("--event-bytes", count, 32, "每次行为的字节数"))
    scenario(embedding, "候选向量", requests,
             ("--items", count, 50, "每请求的向量数"),
             ("--dims", count, 4096, "向量维度"),
             ("--bytes-per-dim", count, 2, "每维字节数"))
    scenario(expansion, "请求级与候选级布局对比",
             ("--qps", positive, 500_000, "每秒请求数"),
             ("--items", count, 20, "每请求的候选数"),
             ("--shared-kb", positive, 38, "每请求公共特征 KB 数"),
             ("--item-kb", positive, 2, "每候选独有特征 KB 数"))
    scenario(fanout, "多组全量订阅", stream, ("--groups", count, 10, "独立消费组数"))
    scenario(replay, "历史回放",
             ("--pb", positive, 1000, "实际读取的 PB 数"),
             ("--hours", positive, 24, "要求完成的小时数"))
    scenario(joiner, "用户级延迟拼接，估算一次触发的特征读取耗时下限",
             ("--rpcs", count, 5000, "去重、合批后需发出的 RPC 数"),
             ("--response-kb", positive, 32, "每次 RPC 返回的 KB 数"),
             ("--latency-ms", positive, 20, "单次 RPC 固定延迟，单位 ms"),
             ("--concurrency", count, 64, "该批跨实例合计可用的在途 RPC 数"),
             ("--qps", positive, 5000, "特征服务可供该批使用的每秒请求数"),
             ("--read-mb-per-sec", positive, 200, "该批可用的响应带宽，单位 MB/s"),
             ("--prefetch-seconds", nonnegative, 1, "可提前取数的秒数，0 表示不预取"))

    args = parser.parse_args()
    if args.scenario:
        args.run(args)
    else:
        for name in scenarios:
            print(f"\n[{name}]")
            example = parser.parse_args([name])
            example.run(example)


if __name__ == "__main__":
    main()
