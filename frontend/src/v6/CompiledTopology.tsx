import { useState } from "react";
import type { V5FormalMatrixRow } from "../api";

export default function CompiledTopology({ rows, busy, onPreview }: {
  rows?: V5FormalMatrixRow[];
  busy: boolean;
  onPreview: () => void;
}) {
  const [selection, setSelection] = useState("");
  const effective = rows?.filter((row) => row.v6?.topology) ?? [];
  const current = effective.find(({ child_run_id }) => child_run_id === selection) ?? effective[0];
  const topology = current?.v6?.topology;
  const businessDomains = new Map<string, NonNullable<typeof topology>["business_nodes"]>();
  topology?.business_nodes.forEach((node) => {
    const group = businessDomains.get(node.consensus_domain) ?? [];
    group.push(node);
    businessDomains.set(node.consensus_domain, group);
  });
  return <article className="final-card wide mbe-composer-topology" data-testid="v6-effective-topology">
    <div className="section-heading"><h4>已编译拓扑</h4>
      <button className="ghost-button" type="button" disabled={busy} onClick={onPreview}>检查实际编译拓扑</button>
    </div>
    {topology ? <>
      {effective.length > 1 && <label><span>矩阵子实验</span><select value={current.child_run_id} onChange={(event) => setSelection(event.target.value)}>
        {effective.map((row) => <option key={row.child_run_id} value={row.child_run_id}>{row.method.display_name} · {row.scan_value} · Seed {row.seed} · 第 {row.repeat_index + 1} 次</option>)}
      </select></label>}
      <p className="muted">业务 {topology.processes.business} · 管理 {topology.processes.management} · 辅助 {topology.processes.auxiliary} 个进程</p>
      <div className="mbe-composer-domain-grid" aria-label="编译后的共识域">
        {[...businessDomains].map(([domain, nodes]) => <section className="mbe-composer-domain" key={domain}>
          <h5>业务共识域 {domain}</h5>
          <ul>{nodes.map(({ id }) => <li key={id}>{id}</li>)}</ul>
        </section>)}
        {topology.management_candidates.length > 0 && <section className="mbe-composer-domain mbe-composer-domain--management">
          <h5>管理域 · 初始成员与候选</h5>
          <ul>{topology.management_candidates.map(({ id, role }) => <li key={id} data-member={role === "member"}>{id} · {role === "member" ? "成员" : "候选"}</li>)}</ul>
        </section>}
      </div>
      <div className="table-wrap"><table aria-label="业务节点角色与物理域">
        <thead><tr><th>业务节点</th><th>共识域</th><th>执行域</th><th>存储域</th><th>角色</th></tr></thead>
        <tbody>{topology.business_nodes.map((node) => <tr key={node.id}>
          <td>{node.id}</td><td>{node.consensus_domain}</td><td>{node.execution_domain}</td><td>{node.storage_domain}</td><td>{node.role}</td>
        </tr>)}</tbody>
      </table></div>
      {topology.management_candidates.length > 0 && <div className="table-wrap"><table aria-label="管理候选节点">
        <thead><tr><th>管理节点</th><th>角色</th></tr></thead>
        <tbody>{topology.management_candidates.map((node) => <tr key={node.id}><td>{node.id}</td><td>{node.role}</td></tr>)}</tbody>
      </table></div>}
    </> : <p className="muted">{rows?.length ? "当前矩阵没有返回已编译的拓扑。" : "填写实验条件并请求预检后可查看具体节点及其域。"}</p>}
  </article>;
}
