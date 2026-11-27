"""主题交换服务的语义测试。

覆盖：模式匹配、多条路径只记一份义务、环路、备用交换机与退件、审计必达、
部分交付、未知与重试、销毁代次与同名重建、绑定快照与重发、重启。
"""

import json
import tempfile
import unittest
from pathlib import Path

from topic_exchange import (
    DELIVERED,
    DENIED_RESULT,
    PARTIAL,
    PENDING,
    RETURNED,
    UNROUTABLE,
    ScenarioError,
    TopicExchangeService,
    run_messages,
    topic_matches,
)
from topic_exchange.service import load_scenario


def replay(*messages):
    service, output = run_messages(
        [{"at": index, "kind": kind, "record": record} for index, (kind, record) in enumerate(messages)]
    )
    return service, output


def queue(name, uid, category="main"):
    return ("queue", {"name": name, "uid": uid, "category": category})


def rule(rev, exchanges, bindings, alternate=None):
    return (
        "rule",
        {
            "rev": rev,
            "exchanges": exchanges,
            "bindings": [
                {"from": s, "to": t, "pattern": p} for s, t, p in bindings
            ],
            "alternate": alternate or {},
        },
    )


def publish(pid, exchange, topic, mandatory=True, required=(), body="x"):
    return (
        "publish",
        {
            "id": pid,
            "exchange": exchange,
            "topic": topic,
            "body": body,
            "mandatory": mandatory,
            "required": list(required),
        },
    )


def store(pid, uid, outcome):
    return ("store", {"id": pid, "uid": uid, "outcome": outcome})


class PatternTests(unittest.TestCase):
    def test_wildcards(self):
        cases = [
            ("a.b", "a.b", True),
            ("a.*", "a.b", True),
            ("a.*", "a.b.c", False),
            ("a.#", "a", True),
            ("a.#", "a.b.c", True),
            ("*.b.#", "a.b.c.d", True),
            ("a.*.c", "a.c", False),
        ]
        for pattern, topic, expected in cases:
            with self.subTest(pattern=pattern, topic=topic):
                self.assertEqual(topic_matches(pattern, topic), expected)

    def test_invalid_pattern_rejected(self):
        for bad in ("a.#.b", "a..b", "a.b*", ""):
            with self.subTest(pattern=bad):
                with self.assertRaises(ScenarioError):
                    replay(
                        queue("q", "q1"),
                        rule(1, ["root"], [("root", "q1", bad)]),
                    )


class RoutingTests(unittest.TestCase):
    def test_duplicate_paths_make_one_obligation_and_cycle_stops(self):
        service, _ = replay(
            queue("main", "m1", "main"),
            rule(
                1,
                ["root", "left", "right"],
                [
                    ("root", "left", "lab.#"),
                    ("root", "right", "lab.*"),
                    ("right", "root", "#"),
                    ("left", "m1", "#"),
                    ("right", "m1", "#"),
                ],
            ),
            publish("p", "root", "lab.data"),
        )
        publication = service.publications["p"]
        self.assertEqual(list(publication.obligations), ["m1"])
        routes = publication.paths["m1"]
        self.assertEqual(len(routes), 2)

    def test_binding_to_unlisted_exchange_is_ignored(self):
        service, _ = replay(
            queue("main", "m1"),
            rule(
                1,
                ["root"],
                [("root", "ghost", "#"), ("root", "m1", "a.#")],
            ),
            publish("p", "root", "a.b"),
        )
        self.assertEqual(list(service.publications["p"].obligations), ["m1"])
        self.assertEqual(service.publications["p"].outcome(), PENDING)

    def test_all_stored_is_delivered(self):
        service, _ = replay(
            queue("main", "m1"),
            rule(1, ["root"], [("root", "m1", "#")]),
            publish("p", "root", "a"),
            store("p", "m1", "stored"),
        )
        self.assertEqual(service.describe("p")["status"], DELIVERED)
        self.assertTrue(service.describe("p")["complete"])

    def test_denied_everywhere_returns_to_sender(self):
        service, _ = replay(
            queue("main", "m1"),
            rule(1, ["root"], [("root", "m1", "#")]),
            publish("p", "root", "a"),
            store("p", "m1", "denied"),
        )
        description = service.describe("p")
        self.assertEqual(description["status"], RETURNED)
        self.assertTrue(description["returned"])
        self.assertEqual(description["denied"], ["m1"])
        self.assertEqual(description["delivered"], [])


class AlternateTests(unittest.TestCase):
    def test_alternate_used_when_nothing_matches(self):
        service, _ = replay(
            queue("fallback", "f1", "other"),
            rule(
                1,
                ["root", "spare"],
                [("spare", "f1", "safe.#")],
                {"root": "spare"},
            ),
            publish("ok", "root", "safe.data"),
            store("ok", "f1", "stored"),
            publish("none", "root", "data"),
        )
        self.assertEqual(service.describe("ok")["status"], DELIVERED)
        self.assertEqual(service.publications["ok"].alternate_chain, ("spare",))
        self.assertEqual(service.describe("none")["status"], RETURNED)
        self.assertTrue(service.describe("none")["returned"])

    def test_matched_but_downstream_unknown_never_uses_alternate(self):
        service, _ = replay(
            queue("main", "m1"),
            queue("fallback", "f1", "other"),
            rule(
                1,
                ["root", "spare"],
                [("root", "m1", "a.#"), ("spare", "f1", "#")],
                {"root": "spare"},
            ),
            publish("p", "root", "a.b"),
            store("p", "m1", "unknown"),
        )
        description = service.describe("p")
        self.assertEqual(description["status"], PENDING)
        self.assertEqual(description["uids"], ["m1"])
        self.assertFalse(description["returned"])

    def test_matched_but_all_denied_does_not_fall_back(self):
        service, _ = replay(
            queue("main", "m1"),
            queue("fallback", "f1", "other"),
            rule(
                1,
                ["root", "spare"],
                [("root", "m1", "a.#"), ("spare", "f1", "#")],
                {"root": "spare"},
            ),
            publish("p", "root", "a.b"),
            store("p", "m1", "denied"),
        )
        description = service.describe("p")
        self.assertEqual(description["status"], RETURNED)
        self.assertEqual(description["uids"], ["m1"])
        self.assertEqual(description["denied"], ["m1"])

    def test_mandatory_false_without_route_is_unroutable_not_returned(self):
        service, _ = replay(
            queue("fallback", "f1", "other"),
            rule(1, ["root", "fallback"], [("fallback", "f1", "#")]),
            publish("p", "root", "a", mandatory=False),
        )
        description = service.describe("p")
        self.assertEqual(description["status"], UNROUTABLE)
        self.assertFalse(description["returned"])

    def test_alternate_cycle_rejected(self):
        with self.assertRaises(ScenarioError):
            replay(
                queue("q", "q1"),
                rule(
                    1,
                    ["a", "b"],
                    [],
                    {"a": "b", "b": "a"},
                ),
            )


class AuditTests(unittest.TestCase):
    def test_audit_required_blocks_complete(self):
        service, _ = replay(
            queue("main", "m1", "main"),
            queue("audit", "a1", "audit"),
            rule(1, ["root"], [("root", "m1", "#"), ("root", "a1", "#")]),
            publish("p", "root", "a", required=["audit"]),
            store("p", "m1", "stored"),
            store("p", "a1", "unknown"),
        )
        description = service.describe("p")
        self.assertEqual(description["status"], PENDING)
        self.assertEqual(description["delivered"], ["m1"])
        self.assertIn("audit", description["missing_required"])
        self.assertTrue(description["missing_audit"])

    def test_audit_category_is_implicit_requirement(self):
        service, _ = replay(
            queue("main", "m1", "main"),
            queue("audit", "a1", "audit"),
            rule(1, ["root"], [("root", "m1", "#"), ("root", "a1", "#")]),
            publish("p", "root", "a"),
            store("p", "m1", "stored"),
            store("p", "a1", "denied"),
        )
        description = service.describe("p")
        self.assertEqual(description["status"], PARTIAL)
        self.assertTrue(description["missing_audit"])

    def test_ordinary_success_without_audit_is_partial(self):
        service, _ = replay(
            queue("main", "m1", "main"),
            queue("audit", "a1", "audit"),
            rule(1, ["root"], [("root", "m1", "#"), ("root", "a1", "#")]),
            publish("p", "root", "a", required=["audit"]),
            store("p", "m1", "stored"),
            store("p", "a1", "unknown"),
            ("drop", {"uid": "a1"}),
        )
        description = service.describe("p")
        self.assertEqual(description["status"], PENDING)
        self.assertEqual(description["awaiting_destroyed"], ["a1"])
        # 普通队列已入队，消费继续；整体结论仍是未决。
        polled = service.apply({"kind": "poll", "record": {"uid": "m1"}})
        self.assertEqual([message["id"] for message in polled], ["p"])
        self.assertEqual(service.describe("p")["status"], PENDING)


class PartialDeliveryTests(unittest.TestCase):
    def test_stored_plus_denied_is_partial_not_returned(self):
        service, _ = replay(
            queue("main", "m1", "main"),
            queue("audit", "a1", "audit"),
            rule(1, ["root"], [("root", "m1", "#"), ("root", "a1", "#")]),
            publish("p", "root", "a", required=["audit"]),
            store("p", "m1", "stored"),
            store("p", "a1", "denied"),
        )
        description = service.describe("p")
        self.assertEqual(description["status"], PARTIAL)
        self.assertFalse(description["returned"])
        self.assertEqual(description["delivered"], ["m1"])
        self.assertEqual(description["denied"], ["a1"])
        self.assertEqual(
            [message["id"] for message in service._on_poll({"uid": "m1"})], ["p"]
        )

    def test_settled_obligation_cannot_be_rewritten(self):
        # 同一义务已经入队后不允许再被拒收改写。
        with self.assertRaises(ScenarioError):
            replay(
                queue("main", "m1"),
                rule(1, ["root"], [("root", "m1", "#")]),
                publish("p", "root", "a"),
                store("p", "m1", "stored"),
                store("p", "m1", "denied"),
            )


class DestructionTests(unittest.TestCase):
    def build(self):
        return replay(
            queue("audit", "a1", "audit"),
            queue("main", "m1"),
            rule(1, ["root"], [("root", "a1", "#"), ("root", "m1", "#")]),
            publish("p", "root", "a", required=["audit"]),
            store("p", "m1", "stored"),
            store("p", "a1", "unknown"),
            ("drop", {"uid": "a1"}),
            queue("audit", "a2", "audit"),
            ("restart", {}),
            store("p", "a2", "stored"),
        )

    def test_rebuilt_queue_cannot_settle_old_obligation(self):
        service, _ = self.build()
        description = service.describe("p")
        self.assertEqual(description["status"], PENDING)
        self.assertEqual(description["pending"], ["a1"])
        self.assertEqual(description["awaiting_destroyed"], ["a1"])
        self.assertEqual(description["delivered"], ["m1"])
        self.assertEqual(
            description["ignored_evidence"][0]["uid"], "a2"
        )

    def test_old_generation_evidence_settles_after_restart(self):
        service, _ = self.build()
        service.apply({"kind": "store", "record": {"id": "p", "uid": "a1", "outcome": "denied"}})
        description = service.describe("p")
        self.assertEqual(description["status"], PARTIAL)
        self.assertEqual(description["denied"], ["a1"])
        self.assertEqual(description["delivered"], ["m1"])
        obligation = description["obligations"][0]
        self.assertTrue(obligation["destroyed_generation"])

    def test_old_generation_stored_after_restart_delivers(self):
        service, _ = self.build()
        service.apply({"kind": "store", "record": {"id": "p", "uid": "a1", "outcome": "stored"}})
        self.assertEqual(service.describe("p")["status"], DELIVERED)
        # 旧代次已销毁，不再产生可领取的消息。
        with self.assertRaises(ScenarioError):
            service.apply({"kind": "poll", "record": {"uid": "a1"}})

    def test_recreated_uid_rejected(self):
        with self.assertRaises(ScenarioError):
            replay(
                queue("audit", "a1", "audit"),
                ("drop", {"uid": "a1"}),
                queue("audit", "a1", "audit"),
            )


class SnapshotTests(unittest.TestCase):
    def test_late_rule_does_not_change_old_publication(self):
        service, _ = replay(
            queue("main", "m1"),
            queue("other", "o1"),
            rule(1, ["root"], [("root", "m1", "#"), ("root", "o1", "a.#")]),
            publish("p", "root", "a"),
            rule(2, ["root"], [("root", "other", "#")]),
            queue("other", "o2"),
        )
        description = service.describe("p")
        self.assertEqual(description["uids"], ["m1", "o1"])
        self.assertEqual(description["rev"], 1)

    def test_republish_same_id_is_idempotent(self):
        service, _ = replay(
            queue("main", "m1"),
            rule(1, ["root"], [("root", "m1", "#")]),
            publish("p", "root", "a"),
            publish("p", "root", "a"),
        )
        publication = service.publications["p"]
        self.assertEqual(list(publication.obligations), ["m1"])
        self.assertEqual(publication.paths["m1"], (("root", "queue:m1"),))

    def test_republish_cannot_add_targets(self):
        with self.assertRaises(ScenarioError):
            replay(
                queue("main", "m1"),
                queue("other", "o1"),
                rule(1, ["root"], [("root", "m1", "#"), ("root", "o1", "#")]),
                publish("p", "root", "a"),
                publish("p", "root", "a", required=["audit"]),
            )

    def test_new_queue_binding_only_applies_to_later_publications(self):
        service, _ = replay(
            queue("main", "m1"),
            queue("other", "o1"),
            rule(1, ["root"], [("root", "m1", "#")]),
            publish("old", "root", "a"),
            rule(2, ["root"], [("root", "o1", "#")]),
        )
        self.assertEqual(service.describe("old")["uids"], ["m1"])

    def test_evidence_for_non_obligation_is_ignored(self):
        service, _ = replay(
            queue("main", "m1"),
            queue("other", "o1"),
            rule(1, ["root"], [("root", "m1", "#")]),
            publish("p", "root", "a"),
            store("p", "o1", "stored"),
        )
        description = service.describe("p")
        self.assertEqual(description["delivered"], [])
        self.assertEqual(description["ignored_evidence"][0]["uid"], "o1")


class ExampleTests(unittest.TestCase):
    def test_examples_replay(self):
        root = Path(__file__).resolve().parent / "examples"
        expected = {
            "alternate-versus-return.jsonl": {
                "ok": DELIVERED,
                "none": RETURNED,
            },
        }
        service = TopicExchangeService()
        for path in sorted(root.glob("*.jsonl")):
            messages = load_scenario(path)
            service, _ = run_messages(messages)
            if path.name in expected:
                for pid, status in expected[path.name].items():
                    self.assertEqual(service.describe(pid)["status"], status)

    def test_duplicate_example_partial(self):
        root = Path(__file__).resolve().parent / "examples"
        service, output = run_messages(
            load_scenario(root / "duplicate-path-and-partial-completion.jsonl")
        )
        description = service.describe("p")
        self.assertEqual(description["status"], PARTIAL)
        self.assertEqual(description["delivered"], ["m1"])
        self.assertEqual(description["denied"], ["a1"])
        self.assertEqual(len(description["paths"][0]["routes"]), 2)
        polls = [entry["reply"] for entry in output if entry["kind"] == "poll"]
        self.assertEqual([item["id"] for item in polls[0]], ["p"])


if __name__ == "__main__":
    unittest.main()
