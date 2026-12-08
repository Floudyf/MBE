"""Business node placements shared by preflight and the real plan compiler."""

from dataclasses import dataclass

from backend.app.models.v5_experiment_spec import V5Topology


GLOBAL_BUSINESS_DOMAINS = {
    "porygon_block_executor": "porygon-global",
    "calvin_block_executor": "calvin-global",
    "stateless_calvin_block_executor": "calvin-global",
    "optme_block_executor": "optme-global",
    "stateless_optme_block_executor": "optme-global",
}


@dataclass(frozen=True)
class NodePlacement:
    id: str
    consensus_domain: str
    execution_domain: str
    validators: list[str]
    leader: bool

    @property
    def role(self) -> str:
        return "leader" if self.leader else "validator"

    def preview(self) -> dict:
        return {
            "id": self.id,
            "consensus_domain": self.consensus_domain,
            "execution_domain": self.execution_domain,
            "storage_domain": self.id,
            "role": self.role,
        }


def business_layout(topology: V5Topology, block_executor_id: str | None) -> list[NodePlacement]:
    global_domain = GLOBAL_BUSINESS_DOMAINS.get(block_executor_id)
    ids = [f"n{index}" for index in range(topology.nodes)]
    nodes = []
    for index, node_id in enumerate(ids):
        shard_index = index // topology.validators_per_shard
        execution_domain = f"s{shard_index}"
        start = shard_index * topology.validators_per_shard
        validators = ids.copy() if global_domain else ids[start:start + topology.validators_per_shard]
        nodes.append(NodePlacement(
            node_id, global_domain or execution_domain, execution_domain,
            validators, node_id == validators[0],
        ))
    return nodes
