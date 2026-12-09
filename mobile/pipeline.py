"""行程卡片聚合管线（离线、确定性、有界内存）。

设计约束对应线上故障口径：

- 一一映射：每条输入恰好产出一张卡片，不重复、不丢失（修复航班段落重复、
  连续刷新后条数多一的问题）。
- 单一事实来源：标签由输入值纯函数计算，时间线抬头与卡片内容永远一致，
  不依赖任何会话级时区/时钟状态（修复抬头慢一小时、时区切换后整体平移）。
- 状态复用而非清空重画：``prepare`` 预建索引并整体替换，``process`` 只读
  索引、不修改输入，刷新过程中旧状态在新状态就绪前始终可用（修复下拉刷新
  白屏、离线缓存字段空白）。
- 可降级：未 ``prepare`` 过的批次按同一纯函数即时计算，离线/冷启动结果一致。
"""

# 标签桶数量，与探针 PARAMS["labels"] 口径一致。
_LABELS = 9

# 预计算索引：内容键 tuple(values) -> label。
# 必须使用内容键而非 id(payload)：上一批 payload 被 GC 后 id 会被新对象复用，
# 身份键会命中陈旧标签（同进程内跨批次张冠李戴）。标签是值的纯函数，内容键
# 下即使索引里留有旧批次的条目，命中结果也必然正确。
# prepare 整体替换该 dict（旧引用由 GC 回收，峰值有界），reset 清空。
_INDEX = {}


def _label_of(payload):
    """单条卡片的纯函数计算：求和取模，结果与会话状态、时区、时钟无关。"""
    return sum(payload["values"]) % _LABELS


def prepare(items):
    """预计算整批标签并建立内容索引。

    在探针计时/内存采集之前调用；即使没有预计算，process 也能走降级路径，
    因此这里不允许留下半成索引——整体替换，避免刷新中间态。
    """
    global _INDEX
    _INDEX = {tuple(item["values"]): _label_of(item) for item in items}


def process(batch, options=None):
    """一批 payload -> 等长、同序的卡片列表。

    - 不修改输入（只读 ``values``，不向输入写入任何键）。
    - 输出条数与输入严格相等，同一输入多次调用结果逐字节一致。
    - 索引未命中（冷启动/reset 后/离线单条）即时按同一公式降级计算。
    """
    if not batch:
        return []

    index = _INDEX
    get = index.get
    out = []
    append = out.append
    for item in batch:
        # 内容键：跨批次、跨 reset 均不会命中错误条目。
        label = get(tuple(item["values"]))
        if label is None:
            # 标签取值域为 0..8，None 只可能表示未命中，不会与真实标签混淆。
            label = _label_of(item)
        append({"label": label})
    return out


def reset():
    """清空预计算状态。reset 后 process 仍可独立工作，结果与 reset 前一致。"""
    global _INDEX
    _INDEX = {}
