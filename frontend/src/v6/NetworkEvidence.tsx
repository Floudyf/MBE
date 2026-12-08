import { useState } from "react";
import { v5RealClusterArtifactURL, type V5FormalChildRun } from "../api";
import { useEventLog } from "./useEventLog";

export function hasBusinessNetworkEvents(child: V5FormalChildRun): boolean {
  return Boolean(child.v6?.scenario?.events.some(({ type }) => type === "business_network_delay"));
}

export default function NetworkEvidence({ groupId, child }: { groupId: string; child: V5FormalChildRun }) {
  const [node, setNode] = useState("n0");
  const nodes = Array.from({ length: child.topology_point.nodes ?? 1 }, (_, index) => "n" + index);
  const current = nodes.includes(node) ? node : nodes[0] ?? "n0";

  return <section className="v6-evidence" data-testid="v6-network-evidence">
    <div className="section-heading"><h3>业务网络事件</h3>
      <label><span>业务节点</span><select value={current} onChange={(event) => setNode(event.target.value)}>
        {nodes.map((id) => <option key={id} value={id}>{id}</option>)}
      </select></label>
    </div>
    <NodeEvents key={current} child={child} groupId={groupId} node={current} />
  </section>;
}

function NodeEvents({ groupId, child, node }: { groupId: string; child: V5FormalChildRun; node: string }) {
  const { events, available, error } = useEventLog(groupId, child, node);
  const artifact = child.result?.artifacts?.find(({ name }) => name.endsWith(`nodes/${node}/v6_network_events.jsonl`));
  return <>
    {error && <p role="alert" className="file-error">{error}</p>}
    {!error && !events.length && <p className="muted">{available ? "当前节点尚无业务网络事件。" : "当前节点未提供业务网络事件记录。"}</p>}
    {artifact && <a href={v5RealClusterArtifactURL(artifact.download_url)} download>下载路径证据 · {node}</a>}
    {events.length > 0 && <div className="table-wrap"><table aria-label="业务网络事件记录">
      <thead><tr><th>事件</th><th>状态</th><th>记录时间</th><th>节点证据</th></tr></thead>
      <tbody>{events.map((event, index) => {
        const when = event.timestamp_ms ?? event.at_unix_ms;
        return <tr key={String(event.id ?? event.event_id ?? "network") + index}>
          <td>{String(event.id ?? event.event_id ?? event.type ?? "—")}</td>
          <td>{String(event.status ?? event.stage ?? event.phase ?? "—")}</td>
          <td>{typeof when === "number" ? new Date(when).toLocaleString() : "—"}</td>
          <td><details><summary>事件记录</summary><pre>{JSON.stringify(event, null, 2)}</pre></details></td>
        </tr>;
      })}</tbody>
    </table></div>}
  </>;
}
