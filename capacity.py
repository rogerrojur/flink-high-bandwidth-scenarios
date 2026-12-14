"""按十进制单位估算样本流量，直接运行可查看所有默认算例。"""

import argparse
import math


KB = 10**3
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


def count(value):
    number = int(value)
    if number <= 0:
        raise argparse.ArgumentTypeError("请输入正整数")
    return number


def amount(size):
    for unit, scale in (("EB", EB), ("PB", PB), ("TB", TB), ("GB", GB),
                        ("MB", 10**6), ("KB", KB)):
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


def main():
    parser = argparse.ArgumentParser(
        description="估算十进制逻辑载荷。省略子命令时展示全部默认算例。"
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
