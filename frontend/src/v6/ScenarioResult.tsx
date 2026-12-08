import type { V5FormalChildRun } from "../api";
import ManagementEvidence from "./ManagementEvidence";
import ManagementResearchEvidence, { managementMethodLabel } from "./ManagementResearchEvidence";
import NetworkEvidence, { hasBusinessNetworkEvents } from "./NetworkEvidence";
import type { ManagementResearchSummary } from "./api";

function researchSummary(child: V5FormalChildRun) {
  const management = child.result?.summary?.management as { research?: ManagementResearchSummary } | undefined;
  return management?.research?.schema_version === "mbe_v6_management_research_summary_v1" ? management.research : undefined;
}

export default function ScenarioResult({ child, peers = [] }: { child: V5FormalChildRun | null; peers?: V5FormalChildRun[] }) {
  if (!child?.v6) return null;
  const metadata = child.v6;
  const management = metadata.research_object === "management_committee";
  const configuration = [
    ["有效配置摘要", metadata.effective_config_digest],
    ["插件解析摘要", metadata.resolved_plugins_digest],
    ["扫描取值", Object.entries(metadata.scan_values ?? {}).map(([key, value]) => key + "=" + value).join(" · ")],
    ["管理比较条件摘要", metadata.management_comparison?.conditions_digest],
    ["管理安全模型", metadata.management_comparison?.safety_model],
  ];

  return <article className="final-card wide" data-testid="v6-scenario-result">
    <h2>V6 场景结果</h2>
    <details className="v6-evidence">
      <summary>有效配置与比较条件</summary>
      <dl className="stage-flow-kpis">{configuration.map(([label, value]) => value && <div key={label}><dt>{label}</dt><dd>{value}</dd></div>)}</dl>
      {metadata.management_comparison?.fixed_is_performance_reference && <p className="muted">固定委员会作为性能参照组。</p>}
    </details>
    {management && <>
      <ManagementComparison child={child} peers={peers} />
      <ManagementResearchEvidence key={"research/" + child.child_run_id + "/" + child.attempt} child={child} summary={researchSummary(child)} />
      <ManagementEvidence key={"management/" + child.child_run_id + "/" + child.attempt} groupId={child.run_group_id} child={child} />
    </>}
    {hasBusinessNetworkEvents(child) && <NetworkEvidence key={"network/" + child.child_run_id + "/" + child.attempt} groupId={child.run_group_id} child={child} />}
  </article>;
}

function ManagementComparison({ child, peers }: { child: V5FormalChildRun; peers: V5FormalChildRun[] }) {
  const digest = child.v6?.management_comparison?.conditions_digest;
  if (!digest || peers.length < 2) return null;
  const matching = peers.filter((row) => row.v6?.management_comparison?.conditions_digest === digest
    && row.method_config_id === child.method_config_id
    && row.v6?.resolved_plugins_digest === child.v6?.resolved_plugins_digest);
  if (matching.length < 2) return <p className="muted">当前子实验没有同条件的管理对照。</p>;
  const research = matching.some((row) => row.v6?.effective_management?.research);
  const metric = (value: unknown) => typeof value === "number" && Number.isFinite(value)
    ? value.toLocaleString(undefined, { maximumFractionDigits: 2 }) : "—";
  return <section className="v6-evidence">
    <h3>同条件管理对照</h3>
    <p className="muted">{research ? "固定、周期部分轮换和动态方法按相同到达条件对照。研究列保留失败和未完成请求，业务速率仍按正式门禁展示。"
      : "固定委员会提供性能参照。只对已通过正式与管理域正确性门禁的同条件子实验展示速率。"}</p>
    <div className="table-wrap"><table aria-label="同条件管理对照">
      <thead><tr><th>业务方法</th><th>种子 / 重复</th><th>成员选择</th><th>每轮替换数</th><th>比较证据</th><th>管理发布 次/s</th><th>管理发布 P99 ms</th>
        {research && <th>已认证 / 已发出</th>}<th>业务端到端 TPS</th></tr></thead>
      <tbody>{matching.map((row) => {
        const configuration = row.v6?.effective_management;
        const summary = row.result?.summary;
        const management = summary?.management as { correctness_passed?: boolean; metrics?: Record<string, unknown> } | undefined;
        const qualified = row.status === "completed" && (row.formal_eligibility ?? summary?.formal_eligibility) === true
          && management?.correctness_passed === true && row.individual_result_valid !== false;
        const metadata = row.v6?.management_comparison;
        const researchResult = researchSummary(row);
        const methodId = metadata?.management_method_id ?? configuration?.method?.id;
        const dynamic = configuration?.method !== undefined;
        return <tr key={row.child_run_id}>
          <th scope="row">{row.method.display_name}</th><td>{row.seed} / {row.repeat_index + 1}</td>
          <td>{methodId ? managementMethodLabel(methodId) : configuration?.replace_count === 0 ? "固定参照" : configuration?.member_selection_policy ?? "sha256_seeded_v1"}</td>
          <td>{dynamic ? "按实际决策" : configuration?.replace_count ?? "—"}</td><td>{qualified ? "通过" : "待核对或未通过"}</td>
          <td>{metric(research ? researchResult?.service?.certified_tps : qualified ? management?.metrics?.publication_ops_per_second : undefined)}</td>
          <td>{metric(research ? researchResult?.service?.latency_p99_ms : qualified ? management?.metrics?.publication_latency_p99_ms : undefined)}</td>
          {research && <td>{metric(researchResult?.request_counts?.certified)} / {metric(researchResult?.request_counts?.offered)}</td>}
          <td>{metric(qualified ? summary?.finality_evidence?.end_to_end_tps : undefined)}</td>
        </tr>;
      })}</tbody>
    </table></div>
  </section>;
}
