import type { ManagementFault, ManagementResearch, ManagementResearchSchema } from "./api";

const researchLabels = {
  arrival_interval_ms: "请求到达间隔（ms）",
  queue_capacity: "管理请求队列上限",
  drain_timeout_ms: "末次到达后排空窗口（ms）",
  request_timeout_ms: "管理请求超时（ms）",
} satisfies Record<Exclude<keyof ManagementResearch, "faults">, string>;

const faultLabels: Record<ManagementFault["behavior"], string> = {
  withhold: "拒绝响应",
  invalid_signature: "无效测试签名",
  slow: "延迟响应",
};
const faultFields = {
  start_round: "起始到达轮次",
  end_round: "结束到达轮次",
  every: "注入间隔（轮）",
  delay_ms: "响应延迟（ms）",
} satisfies Record<Exclude<keyof ManagementFault, "node_id" | "behavior">, string>;
const researchKeys = Object.keys(researchLabels) as Array<keyof typeof researchLabels>;
const faultKeys = Object.keys(faultFields) as Array<keyof typeof faultFields>;

type Props = {
  value?: ManagementResearch;
  defaults?: ManagementResearch;
  schema?: ManagementResearchSchema;
  candidateCount: number;
  operations: number;
  required: boolean;
  onChange: (value?: ManagementResearch) => void;
};

export default function ManagementResearchEditor({ value, defaults, schema, candidateCount, operations, required, onChange }: Props) {
  if (!defaults) return null;
  const faultsSchema = schema?.properties?.faults;
  const definition = faultsSchema?.items?.$ref?.split("/").pop();
  const ranges = definition ? schema?.$defs?.[definition]?.properties : undefined;
  const behaviors = (Object.keys(faultLabels) as Array<keyof typeof faultLabels>)
    .filter((behavior) => !ranges?.behavior?.enum || ranges.behavior.enum.includes(behavior));
  const candidates = Array.from({ length: Math.max(0, Math.min(candidateCount, 64)) }, (_, index) => "m" + String(index).padStart(2, "0"));
  function patchFault(index: number, patch: Partial<ManagementFault>) {
    if (value) onChange({ ...value, faults: value.faults.map((fault, row) => row === index ? { ...fault, ...patch } : fault) });
  }
  return <section className="wb-stack" aria-label="管理请求与观察">
    <div className="section-heading"><div><h4>管理请求与观察</h4>
      <p className="muted">到达轮次按发出的请求计数，与认证结果无关。配对实验共用这些条件。</p></div>
      {value && !required && <button type="button" className="ghost-button" onClick={() => onChange(undefined)}>停用到达队列</button>}
      {!value && <button type="button" className="ghost-button" onClick={() => onChange(defaults)}>启用到达队列</button>}
    </div>
    {value && <>
      <div className="v6-field-grid">
        {researchKeys.map((id) => <label key={id}><span>{researchLabels[id]}</span>
          <input type="number" min={schema?.properties?.[id]?.minimum} max={schema?.properties?.[id]?.maximum} step={1}
            value={Number.isFinite(value[id]) ? value[id] : ""} onChange={(event) => onChange({ ...value, [id]: event.target.valueAsNumber })} />
        </label>)}
      </div>
      <div className="section-heading"><div><h4>受控节点行为</h4><p className="muted">行为计划用于隔离实验，方法只接收实际观测。</p></div>
        <button type="button" className="ghost-button" disabled={!candidates.length || value.faults.length >= (faultsSchema?.maxItems ?? 32)}
          onClick={() => onChange({ ...value, faults: [...value.faults, { node_id: candidates[0], start_round: 1, end_round: operations, behavior: "withhold", delay_ms: 0, every: 1 }] })}>添加节点行为</button>
      </div>
      {!value.faults.length && <p className="muted">未设置节点异常。</p>}
      {value.faults.map((fault, index) => <fieldset className="wb-panel wb-management-fault" key={index}>
        <legend>节点行为 {index + 1}</legend>
        <div className="v6-field-grid">
          <label><span>管理候选节点</span><select value={fault.node_id} onChange={(event) => patchFault(index, { node_id: event.target.value })}>
            {!candidates.includes(fault.node_id) && <option value={fault.node_id}>{fault.node_id}（超出候选池）</option>}
            {candidates.map((node) => <option key={node} value={node}>{node}</option>)}</select></label>
          <label><span>行为</span><select value={fault.behavior} onChange={(event) => {
            const behavior = event.target.value as ManagementFault["behavior"];
            patchFault(index, { behavior, delay_ms: behavior === "slow" ? 100 : 0 });
          }}>{behaviors.map((behavior) => <option key={behavior} value={behavior}>{faultLabels[behavior]}</option>)}</select></label>
          {faultKeys.filter((id) => id !== "delay_ms" || fault.behavior === "slow").map((id) => <label key={id}><span>{faultFields[id]}</span>
            <input type="number" min={ranges?.[id]?.minimum ?? (id === "delay_ms" ? 0 : 1)} max={id === "start_round" || id === "end_round" ? operations : ranges?.[id]?.maximum}
              value={Number.isFinite(fault[id]) ? fault[id] : ""} step={1} onChange={(event) => patchFault(index, { [id]: event.target.valueAsNumber })} />
          </label>)}
        </div>
        <button type="button" className="ghost-button" onClick={() => onChange({ ...value, faults: value.faults.filter((_, item) => item !== index) })}>移除行为</button>
      </fieldset>)}
    </>}
  </section>;
}
