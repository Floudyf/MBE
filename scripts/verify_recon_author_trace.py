"""Replay an offline Go trace against the pinned upstream ReCon functions.

The user supplies the GPL-3.0 reference file separately. This harness loads
only the headless definitions and replaces SciPy distributions with a fixed
inverse-CDF sample stream. It does not run the upstream GUI.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
from pathlib import Path
from types import SimpleNamespace


UPSTREAM_SHA256 = "e3c09f662e5488fc6206800320b0cb7fa7009636915382f8fb8ba87d5905c4c1"
UPSTREAM_COMMIT = "3390611f2219d964c0adf538bb155ae46aef6a25"


class Ranks:
    def __init__(self, distribution: str) -> None:
        self.distribution = distribution
        self.scale = 0.0
        self.expected_draws: list[dict] = []
        self.next_draw = 0

    def load(self, scale: float, draws: list[dict]) -> None:
        self.scale = scale
        self.expected_draws = draws
        self.next_draw = 0

    def rvs(self, *shape: int, scale: float, loc: float = 0.0) -> float:
        assert math.isclose(scale, self.scale, abs_tol=1e-12)
        assert loc == 0
        uniform = self.expected_draws[self.next_draw]["uniform"]
        if self.distribution == "exp":
            assert not shape
            raw = -scale * math.log1p(-uniform)
        else:
            assert shape == (0,)
            raw = -scale * math.expm1(0.5 * math.log1p(-uniform))
        assert int(raw) == self.expected_draws[self.next_draw]["sampled_rank"]
        self.next_draw += 1
        return raw


def verify(upstream: Path, trace: Path, distribution: str, initial: str) -> dict:
    raw = upstream.read_bytes()
    if hashlib.sha256(raw).hexdigest() != UPSTREAM_SHA256:
        raise ValueError("not the pinned upstream ReCon source")
    references = raw.decode("utf-8").splitlines(keepends=True)
    # Translate the two integer-only scale calculations for Python 3.
    headless = "".join(references[419:610]).replace("round(M/5)", "round(M//5)").replace("round(M/10)", "round(M//10)")
    ranks = Ranks(distribution)
    source = {"data": SimpleNamespace(sel=distribution), "math": math, "expon": ranks, "triang": ranks}
    exec(compile(headless, str(upstream), "exec"), source)

    success_window: list[int] = []
    observed = 0
    counts = {"normal_success": 0, "forged_outcome": 0, "failure": 0}
    with trace.open(encoding="utf-8") as records:
        for line in records:
            record = json.loads(line)
            members = set(record["members"])
            ranking = record["input_ranking"]
            if not observed:
                nodes = []
                for candidate in ranking:
                    node = source["reconNode"](candidate["reputation"], False)
                    node.identity = candidate["id"]
                    nodes.append(node)
            assert record["round"] == observed + 1
            for node, candidate in zip(nodes, ranking, strict=True):
                assert node.identity == candidate["id"]
                assert math.isclose(node.repu, candidate["reputation"], abs_tol=1e-12)
            # Only the current truth count is needed to exercise the official
            # outcome. The rank sampler never sees these flags.
            risky = record["risky_members"]
            for node in nodes:
                node.malicious = risky > 0 and node.identity in members
                risky -= int(node.malicious)
            assert risky == 0
            ranks.load(record["selection_scale"], record["draws"])
            prior_counts = {node.identity: node.nrmember for node in nodes}
            honest, forged, nodes = source["RBRound"](
                nodes, len(nodes), len(members), observed, sum(success_window), distribution, initial,
            )
            assert ranks.next_draw == len(ranks.expected_draws)
            assert {node.identity for node in nodes if node.nrmember != prior_counts[node.identity]} == members
            outcome = "normal_success" if honest else "forged_outcome" if forged else "failure"
            assert record["outcome"] == outcome
            counts[outcome] += 1
            feedback = record["feedback"]
            assert feedback["successes_before"] == sum(success_window)
            success_window = (success_window + [int(honest)])[-100:]
            assert feedback["successes_after"] == sum(success_window)
            scores = {node.identity: node.repu for node in nodes}
            for change in feedback["changes"]:
                assert math.isclose(scores[change["node_id"]], change["after"], abs_tol=1e-12)
            observed += 1
    assert observed
    return {
        "schema": "mbe_recon_author_parity_v1",
        "upstream_commit": UPSTREAM_COMMIT,
        "upstream_sha256": UPSTREAM_SHA256,
        "coverage": "headless upstream round and rank functions with fixed inverse-CDF stream",
        "rounds": observed,
        "outcomes": counts,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("upstream", type=Path)
    parser.add_argument("trace", type=Path)
    parser.add_argument("--distribution", choices=("exp", "triang"), default="exp")
    parser.add_argument("--initial", choices=("no", "norm", "exp"), default="no")
    args = parser.parse_args()
    print(json.dumps(verify(args.upstream, args.trace, args.distribution, args.initial), indent=2))
