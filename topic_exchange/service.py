"""本地主题交换服务。

核心语义
========

* ``queue`` 记录声明一个队列代次，``uid`` 不可复用；同名重建必须换新 uid，
  旧发布欠下的写入只能由旧 uid 结清。
* ``rule`` 记录是一份完整快照：交换机、绑定、备用交换机都按修订版保存。发布
  在提交时按当时已接纳的快照和仍存活的队列计算目标，之后的修订不会改变它。
* 绑定可以指向交换机，也可以指向队列 uid；同一队列经多条合法路径命中时只
  产生一条写入义务。路径上的环路被切除，不会反复转发。
* 交换机完全没有命中目标时才启用备用交换机；备用可以继续指向备用，但环路
  被切断。备用也没有命中时，只有 ``mandatory`` 发布才退件。
* ``store`` 分别按 uid 回报 stored / denied / unknown。发布会一直未决到所有
  义务都有终局证据；审计类别（``audit``）是隐含必达类别，普通队列成功不足以
  宣告完整。已入队与明确拒收并存时给出部分交付，而不是退件或抹掉已入队内容。
* ``restart`` 不改变服务状态：绑定快照、队列代次、路径与未结清义务都保留。

仅使用 Python 标准库。
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterable

#: 审计必达类别；路由到该类队列时自动成为必达目标。
AUDIT = "audit"

#: 单条写入义务的状态。
WAITING = "waiting"
STORED = "stored"
DENIED = "denied"
UNKNOWN = "unknown"

#: 对外结论。
DELIVERED = "delivered"
DENIED_RESULT = "denied"
PARTIAL = "partial"
RETURNED = "returned"
UNROUTABLE = "unroutable"
PENDING = "pending"


class ScenarioError(ValueError):
    """输入记录或配置不可接受。"""


# ---------------------------------------------------------------------------
# 主题模式


def topic_segments(topic: str) -> tuple[str, ...]:
    if not isinstance(topic, str) or not topic:
        raise ScenarioError("主题应为非空字符串")
    segments = topic.split(".")
    if any(not segment for segment in segments):
        raise ScenarioError(f"主题含空段：{topic!r}")
    return tuple(segments)


def validate_pattern(pattern: str) -> str:
    """校验按点分段的模式：``*`` 独占一段，``#`` 只能作为最后一段。"""
    if not isinstance(pattern, str) or not pattern:
        raise ScenarioError("模式应为非空字符串")
    segments = pattern.split(".")
    for index, segment in enumerate(segments):
        if segment == "*":
            continue
        if segment == "#":
            if index != len(segments) - 1:
                raise ScenarioError(f"# 只能作为最后一段：{pattern!r}")
            continue
        if not segment or "*" in segment or "#" in segment:
            raise ScenarioError(f"模式段只能是字面量、* 或末段 #：{pattern!r}")
    return pattern


def topic_matches(pattern: str, topic: str) -> bool:
    """主题模式匹配：``*`` 匹配一段，``#`` 匹配零到多段。"""
    words = pattern.split(".")
    parts = topic.split(".")
    word_index = part_index = 0
    while True:
        if word_index == len(words):
            return part_index == len(parts)
        word = words[word_index]
        if word == "#":
            return True
        if part_index == len(parts):
            return False
        if word != "*" and word != parts[part_index]:
            return False
        word_index += 1
        part_index += 1


# ---------------------------------------------------------------------------
# 路由快照


@dataclass(frozen=True)
class Binding:
    source: str
    target: str
    pattern: str


@dataclass(frozen=True)
class RuleSnapshot:
    rev: int
    exchanges: frozenset[str]
    bindings: tuple[Binding, ...]
    alternate: dict[str, str]


def resolve_targets(
    snapshot: RuleSnapshot,
    exchange: str,
    topic: str,
    live_queues: set[str],
) -> dict[str, tuple[tuple[str, ...], ...]]:
    """在快照与存活队列上解析主题，返回 uid -> 合法注入路径列表。

    * 绑定目标若是本快照声明的交换机，则继续转发；若是存活队列 uid，则形成
      写入义务；两者都不是时忽略该绑定。
    * 环路只切断当前路径，不会因此丢掉其它分支。
    * 不同路径命中同一队列只保留一条义务，但所有合法路径都记录以便追溯。
    """
    if exchange not in snapshot.exchanges:
        return {}

    routes: dict[str, list[tuple[str, ...]]] = {}
    seen_routes: set[tuple[str, ...]] = set()
    trail = [exchange]

    def walk(current: str, used: frozenset[str]) -> None:
        for binding in snapshot.bindings:
            if binding.source != current:
                continue
            if not topic_matches(binding.pattern, topic):
                continue
            if binding.target in snapshot.exchanges:
                if binding.target in used:
                    continue
                trail.append(binding.target)
                walk(binding.target, used | {binding.target})
                trail.pop()
            elif binding.target in live_queues:
                route = tuple(trail + [f"queue:{binding.target}"])
                if route in seen_routes:
                    continue
                seen_routes.add(route)
                routes.setdefault(binding.target, []).append(route)
            # 目标既不是该修订版声明的交换机，也不是存活队列：忽略。

    walk(exchange, frozenset({exchange}))
    return {uid: tuple(paths) for uid, paths in routes.items()}


# ---------------------------------------------------------------------------
# 状态对象


@dataclass
class QueueGeneration:
    uid: str
    name: str
    category: str
    destroyed: bool = False
    outbox: list[tuple[str, object]] = field(default_factory=list)


@dataclass
class Obligation:
    uid: str
    category: str
    name: str = ""
    status: str = WAITING
    detail: str = ""
    destroyed_generation: bool = False

    @property
    def settled(self) -> bool:
        return self.status in (STORED, DENIED)

    @property
    def open(self) -> bool:
        return not self.settled


@dataclass
class Publication:
    id: str
    exchange: str
    topic: str
    body: object
    mandatory: bool
    required: tuple[str, ...]
    rev: int | None
    paths: dict[str, tuple[tuple[str, ...], ...]]
    obligations: dict[str, Obligation]
    alternate_chain: tuple[str, ...] = ()
    ignored_evidence: list[dict] = field(default_factory=list)

    def required_categories(self) -> tuple[str, ...]:
        """发布声明的必达类别，外加路由到的审计类别。"""
        categories = list(self.required)
        if any(item.category == AUDIT for item in self.obligations.values()):
            if AUDIT not in categories:
                categories.append(AUDIT)
        return tuple(categories)

    def missing_required(self) -> list[str]:
        return [
            category
            for category in self.required_categories()
            if not any(
                item.category == category and item.status == STORED
                for item in self.obligations.values()
            )
        ]

    def outcome(self) -> str:
        obligations = list(self.obligations.values())
        if not obligations:
            return RETURNED if self.mandatory else UNROUTABLE
        if any(item.open for item in obligations):
            return PENDING
        stored = [item for item in obligations if item.status == STORED]
        denied = [item for item in obligations if item.status == DENIED]
        if stored:
            # 有内容真的进入队列；再少也不能退件或抹掉，只能是部分交付或完整。
            if denied or self.missing_required():
                return PARTIAL
            return DELIVERED
        # 没有一个队列收下：强制投递拿回退件，否则只是被明确拒收。
        return RETURNED if self.mandatory else DENIED_RESULT

    def describe(self, queues: dict[str, QueueGeneration]) -> dict:
        status = self.outcome()
        obligations = list(self.obligations.values())
        pending = [item.uid for item in obligations if item.open]
        awaiting_destroyed = [
            item.uid for item in obligations if item.open and item.destroyed_generation
        ]
        denied = [item.uid for item in obligations if item.status == DENIED]
        stored = [item.uid for item in obligations if item.status == STORED]
        missing = self.missing_required()
        # 退件只针对“一个队列都没有收下”；已有入队内容一律按部分交付回报。
        returned = status == RETURNED
        return {
            "id": self.id,
            "exchange": self.exchange,
            "topic": self.topic,
            "rev": self.rev,
            "mandatory": self.mandatory,
            "required": list(self.required),
            "status": status,
            "complete": status == DELIVERED,
            "returned": returned,
            "delivered": stored,
            "denied": denied,
            "pending": pending,
            "awaiting_destroyed": awaiting_destroyed,
            "missing_required": missing,
            "missing_audit": AUDIT in missing,
            "uids": list(self.obligations),
            "alternate": list(self.alternate_chain),
            "paths": [
                {"uid": uid, "routes": [list(route) for route in routes]}
                for uid, routes in self.paths.items()
            ],
            "obligations": [
                {
                    "uid": item.uid,
                    "name": queues[item.uid].name
                    if item.uid in queues
                    else item.name or item.uid,
                    "category": item.category,
                    "status": item.status,
                    "detail": item.detail,
                    "destroyed_generation": item.destroyed_generation,
                    "open": item.open,
                }
                for item in obligations
            ],
            "ignored_evidence": [dict(entry) for entry in self.ignored_evidence],
        }


# ---------------------------------------------------------------------------
# 服务


class TopicExchangeService:
    """可由 JSONL 记录驱动的本地主题交换实例。"""

    def __init__(self) -> None:
        self.exchanges: set[str] = set()
        self.bindings: tuple[Binding, ...] = ()
        self.alternate: dict[str, str] = {}
        self.rules: dict[int, RuleSnapshot] = {}
        self.current_rev: int | None = None
        self.queues: dict[str, QueueGeneration] = {}
        self.publications: dict[str, Publication] = {}

    # -- 输入 -------------------------------------------------------------

    def apply(self, message: dict):
        if not isinstance(message, dict):
            raise ScenarioError("消息应为对象")
        kind = message.get("kind")
        record = message.get("record")
        if not isinstance(kind, str) or not isinstance(record, dict):
            raise ScenarioError("消息需要 kind 与 record")
        handler = getattr(self, f"_on_{kind}", None)
        if handler is None:
            raise ScenarioError(f"未登记的消息名称：{kind!r}")
        return handler(record)

    def _live_queues(self) -> set[str]:
        return {uid for uid, queue in self.queues.items() if not queue.destroyed}

    # queue -----------------------------------------------------------------

    def _on_queue(self, record: dict) -> None:
        name = _text(record, "name")
        uid = _text(record, "uid")
        category = _text(record, "category")
        existing = self.queues.get(uid)
        if existing is None:
            self.queues[uid] = QueueGeneration(uid=uid, name=name, category=category)
            return
        if existing.destroyed:
            raise ScenarioError(f"已销毁的队列 uid 不可复用：{uid}")
        # 同一 uid 是同一队列身份；允许更新显示名与类别，旧义务保留原类别。
        existing.name = name
        existing.category = category

    # rule ------------------------------------------------------------------

    def _on_rule(self, record: dict) -> None:
        rev = record.get("rev")
        if type(rev) is not int or rev < 1:
            raise ScenarioError("rule.rev 应为正整数")
        if rev in self.rules:
            raise ScenarioError(f"rule.rev 重复：{rev}")
        if self.current_rev is not None and rev <= self.current_rev:
            raise ScenarioError(f"rule.rev 必须递增：{rev}")

        exchanges = record.get("exchanges")
        if not isinstance(exchanges, list) or not exchanges:
            raise ScenarioError("rule 需要 exchanges 列表")
        names = [_text({"v": value}, "v") for value in exchanges]
        if len(set(names)) != len(names):
            raise ScenarioError("exchanges 含重复名称")
        declared = set(names)

        raw_bindings = record.get("bindings", [])
        if not isinstance(raw_bindings, list):
            raise ScenarioError("bindings 应为列表")
        bindings: list[Binding] = []
        for raw in raw_bindings:
            if not isinstance(raw, dict):
                raise ScenarioError("bindings 元素应为对象")
            source = _text(raw, "from")
            target = _text(raw, "to")
            pattern = validate_pattern(_text(raw, "pattern"))
            if source not in declared:
                raise ScenarioError(f"绑定源交换机未在本次修订声明：{source}")
            if target in declared and target in self.queues:
                raise ScenarioError(f"绑定目标同时是交换机与队列 uid：{target}")
            bindings.append(Binding(source, target, pattern))

        raw_alternate = record.get("alternate", {})
        if not isinstance(raw_alternate, dict):
            raise ScenarioError("alternate 应为对象")
        alternate: dict[str, str] = {}
        for source, target in raw_alternate.items():
            if not isinstance(source, str) or not isinstance(target, str) or not target:
                raise ScenarioError("alternate 应为交换机名到名称的映射")
            if source not in declared:
                raise ScenarioError(f"备用交换机的源未在本次修订声明：{source}")
            if target not in declared:
                raise ScenarioError(f"备用交换机未在本次修订声明：{target}")
            if source == target:
                raise ScenarioError(f"备用交换机不能指向自身：{source}")
            alternate[source] = target
        _check_alternate_cycles(alternate)

        snapshot = RuleSnapshot(rev, frozenset(declared), tuple(bindings), alternate)
        self.rules[rev] = snapshot
        self.current_rev = rev
        self.exchanges = set(declared)
        self.bindings = tuple(bindings)
        self.alternate = dict(alternate)

    # publish ---------------------------------------------------------------

    def _on_publish(self, record: dict) -> dict:
        pid = _text(record, "id")
        exchange = _text(record, "exchange")
        topic = _text(record, "topic")
        topic_segments(topic)
        mandatory = record.get("mandatory", False)
        if not isinstance(mandatory, bool):
            raise ScenarioError("publish.mandatory 应为布尔值")
        required = record.get("required", [])
        if not isinstance(required, list) or not all(
            isinstance(item, str) and item for item in required
        ):
            raise ScenarioError("publish.required 应为非空字符串列表")
        body = record.get("body")

        previous = self.publications.get(pid)
        if previous is not None:
            same = (
                previous.exchange == exchange
                and previous.topic == topic
                and previous.body == body
                and previous.mandatory == mandatory
                and previous.required == tuple(required)
            )
            if not same:
                raise ScenarioError(f"重发的发布 {pid} 不能改变或扩大目标")
            return previous.describe(self.queues)

        snapshot = self.rules[self.current_rev] if self.current_rev is not None else None
        live = self._live_queues()
        paths: dict[str, tuple[tuple[str, ...], ...]] = {}
        alternate_chain: tuple[str, ...] = ()
        if snapshot is not None:
            paths = resolve_targets(snapshot, exchange, topic, live)
            if not paths:
                chain: list[str] = []
                alternate = snapshot.alternate.get(exchange)
                visited = {exchange}
                while alternate is not None and alternate not in visited:
                    chain.append(alternate)
                    visited.add(alternate)
                    paths = resolve_targets(snapshot, alternate, topic, live)
                    if paths:
                        break
                    alternate = snapshot.alternate.get(alternate)
                alternate_chain = tuple(chain) if paths else ()

        obligations: dict[str, Obligation] = {}
        for uid in sorted(paths):
            queue = self.queues[uid]
            obligations[uid] = Obligation(uid, queue.category, queue.name)

        publication = Publication(
            id=pid,
            exchange=exchange,
            topic=topic,
            body=body,
            mandatory=mandatory,
            required=tuple(required),
            rev=snapshot.rev if snapshot is not None else None,
            paths=paths,
            obligations=obligations,
            alternate_chain=alternate_chain,
        )
        self.publications[pid] = publication
        return publication.describe(self.queues)

    # store -----------------------------------------------------------------

    def _on_store(self, record: dict) -> None:
        pid = _text(record, "id")
        uid = _text(record, "uid")
        result = record.get("outcome")
        if result not in (STORED, DENIED, UNKNOWN):
            raise ScenarioError(f"未知的 store.outcome：{result!r}")
        publication = self.publications.get(pid)
        if publication is None:
            raise ScenarioError(f"store 引用了未登记的发布：{pid}")
        queue = self.queues.get(uid)
        if queue is None:
            raise ScenarioError(f"回报引用了未声明队列：{uid}")

        obligation = publication.obligations.get(uid)
        if obligation is None:
            # 该 uid 对这笔发布没有写入义务：例如同名重建的新代次。留作证据，
            # 不记入结果，也绝不让它替旧代次结清。
            publication.ignored_evidence.append(
                {
                    "uid": uid,
                    "outcome": result,
                    "reason": "not-an-obligation-of-this-publication",
                }
            )
            return
        if obligation.settled:
            if obligation.status == result:
                return  # 重复送达同一证据，幂等。
            raise ScenarioError(f"队列 {uid} 的义务已有结论，不能被 {result} 改写")
        if result == STORED and not queue.destroyed:
            queue.outbox.append((pid, publication.body))
        obligation.status = result
        if queue.destroyed:
            obligation.destroyed_generation = True
            obligation.detail = "destroyed-generation-evidence"

    # drop ------------------------------------------------------------------

    def _on_drop(self, record: dict) -> None:
        uid = _text(record, "uid")
        queue = self.queues.get(uid)
        if queue is None:
            raise ScenarioError(f"drop 引用了未声明队列：{uid}")
        if queue.destroyed:
            return
        queue.destroyed = True
        queue.outbox.clear()
        for publication in self.publications.values():
            obligation = publication.obligations.get(uid)
            if obligation is not None and obligation.open:
                # 不替队列下结论：该代次仍可能送来 stored/denied 证据，但只有
                # 这个 uid 的证据有效；同名新 uid 的证据会被忽略。
                obligation.destroyed_generation = True
                obligation.detail = "awaiting-destroyed-generation-evidence"

    # poll ------------------------------------------------------------------

    def _on_poll(self, record: dict) -> list[dict]:
        uid = _text(record, "uid")
        queue = self.queues.get(uid)
        if queue is None:
            raise ScenarioError(f"poll 引用了未声明队列：{uid}")
        if queue.destroyed:
            raise ScenarioError(f"队列已销毁：{uid}")
        messages = [
            {"id": pid, "body": body, "uid": uid} for pid, body in queue.outbox
        ]
        queue.outbox.clear()
        return messages

    # restart ---------------------------------------------------------------

    def _on_restart(self, record: dict) -> None:
        # 快照、代次、路径与未结清义务都在内存中持续保留；重启不是状态重置。
        return None

    # inspect ---------------------------------------------------------------

    def _on_inspect(self, record: dict) -> dict:
        return self.describe(_text(record, "id"))

    # -- 查询 -------------------------------------------------------------

    def describe(self, pid: str) -> dict:
        publication = self.publications.get(pid)
        if publication is None:
            raise ScenarioError(f"inspect 引用了未登记的发布：{pid}")
        return publication.describe(self.queues)

    def pending_writes(self, pid: str) -> list[dict]:
        """该发布仍欠下的写入（含等待旧代次证据的义务）。"""
        publication = self.publications.get(pid)
        if publication is None:
            raise ScenarioError(f"查询了未登记的发布：{pid}")
        return [
            {
                "uid": item.uid,
                "category": item.category,
                "status": item.status,
                "detail": item.detail,
            }
            for item in publication.obligations.values()
            if item.open
        ]

    def routes(self, pid: str) -> dict[str, list[list[str]]]:
        """该发布在提交时接纳的每条有效路径。"""
        publication = self.publications.get(pid)
        if publication is None:
            raise ScenarioError(f"查询了未登记的发布：{pid}")
        return {
            uid: [list(route) for route in routes]
            for uid, routes in publication.paths.items()
        }


# ---------------------------------------------------------------------------
# 输入校验辅助


def _check_alternate_cycles(alternate: dict[str, str]) -> None:
    for start in alternate:
        seen = {start}
        current = alternate.get(start)
        while current is not None:
            if current in seen:
                raise ScenarioError(f"备用交换机形成环路：{start}")
            seen.add(current)
            current = alternate.get(current)


def _text(record: dict, key: str) -> str:
    value = record.get(key)
    if not isinstance(value, str) or not value:
        raise ScenarioError(f"{key} 应为非空字符串")
    return value


# ---------------------------------------------------------------------------
# 回放


SUPPORTED_KINDS = frozenset(
    {"drop", "inspect", "poll", "publish", "queue", "restart", "rule", "store"}
)


def run_messages(messages: Iterable[dict]) -> tuple[TopicExchangeService, list[dict]]:
    """按到达顺序执行消息，返回服务与 publish/poll/inspect 的回执。"""
    service = TopicExchangeService()
    output: list[dict] = []
    for message in messages:
        reply = service.apply(message)
        if message["kind"] in ("inspect", "poll", "publish"):
            output.append(
                {
                    "at": message.get("at"),
                    "kind": message["kind"],
                    "record": message["record"],
                    "reply": reply,
                }
            )
    return service, output


def load_scenario(path: Path) -> list[dict]:
    """用项目根目录的读取器加载 JSONL，沿用其到达顺序校验。"""
    import sys

    root = Path(__file__).resolve().parent.parent
    if str(root) not in sys.path:
        sys.path.insert(0, str(root))
    from scenario_reader import iter_messages

    return list(iter_messages(path, SUPPORTED_KINDS))


def discover_scenarios(directory: Path) -> list[Path]:
    paths = sorted(directory.glob("*.jsonl"))
    if not paths:
        raise ScenarioError(f"目录中没有场景：{directory}")
    return paths


def explain(service: TopicExchangeService, pid: str) -> dict:
    """查看某发布的结论、路径与欠下的写入，不改变状态。"""
    description = service.describe(pid)
    return description


def dump(service: TopicExchangeService, pid: str, *, indent: int = 2) -> str:
    return json.dumps(explain(service, pid), ensure_ascii=False, indent=indent)
