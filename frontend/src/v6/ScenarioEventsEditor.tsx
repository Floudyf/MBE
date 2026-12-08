import type { EventDefinition, NetworkDelayEvent, RotationEvent, ScenarioEvent, TriggerDefinition, TriggerKind } from "./api";

const triggerLabels: Record<TriggerKind, string> = {
  management_operations: "已完成管理操作数",
  elapsed_ms: "业务客户端启动后的时间（ms）",
  business_height: "业务提交高度",
  management_epoch: "管理纪元",
};

type Props = {
  definitions: EventDefinition[];
  allowRotation: boolean;
  events: ScenarioEvent[];
  onChange: (events: ScenarioEvent[]) => void;
};

function triggerChoice(definition: EventDefinition | undefined, kind: TriggerKind): TriggerDefinition {
  return definition?.trigger_definitions?.find((choice) => choice.kind === kind)
    ?? { kind, title: triggerLabels[kind], minimum: 1, maximum: kind === "management_operations" ? 100 : 120000, requires_domain: kind === "business_height" };
}

export default function ScenarioEventsEditor({ definitions, allowRotation, events, onChange }: Props) {
  const rotation = definitions.find(({ id }) => id === "management_rotation");
  const network = definitions.find(({ id }) => id === "business_network_delay");

  function replace(event: ScenarioEvent) {
    onChange(events.map((current) => current.id === event.id ? event : current));
  }

  function nextId(prefix: string) {
    const ids = new Set(events.map(({ id }) => id));
    let index = 1;
    while (ids.has(prefix + index)) index++;
    return prefix + index;
  }

  function addRotation() {
    if (!rotation?.trigger_types.length) return;
    const kind = rotation.trigger_types[0];
    const thresholds = events.filter((event) => event.type === "management_rotation" && event.trigger.kind === kind).map(({ trigger }) => trigger.value);
    const value = Math.max(0, ...thresholds) + 2;
    const timeout = rotation.parameters?.some(({ id }) => id === "timeout_ms") ? { timeout_ms: 10000 } : {};
    onChange([...events, { id: nextId("rotation-"), type: "management_rotation", trigger: { kind, value }, ...timeout }]);
  }

  function addNetworkDelay() {
    const lastEnd = Math.max(0, ...events.flatMap((event) => event.type === "business_network_delay" ? [event.trigger.value + event.duration_ms] : []));
    onChange([...events, { id: nextId("delay-"), type: "business_network_delay", trigger: { kind: "elapsed_ms", value: lastEnd + 100 }, delay_ms: 10, duration_ms: 250 }]);
  }

  return <>
    <ScenarioTimeline events={events} />
    <div className="section-heading"><div><h4>动态事件</h4><p className="muted">运行中心从协议和节点记录读取实际发生的事件。</p></div>
      <div className="button-row">
        {allowRotation && rotation && <button type="button" className="ghost-button" disabled={events.length >= 32} onClick={addRotation}>添加轮换事件</button>}
        {network && <button type="button" className="ghost-button" disabled={events.length >= 32} onClick={addNetworkDelay}>添加网络延迟事件</button>}
      </div>
    </div>
    {!events.length && <p className="muted">暂无动态事件。</p>}
    {events.length > 0 && <div className="table-wrap"><table className="v6-event-editor" aria-label="计划动态事件">
      <thead><tr><th>事件</th><th>触发条件</th><th>参数</th><th>操作</th></tr></thead>
      <tbody>{events.map((event) => {
        const definition = definitions.find(({ id }) => id === event.type);
        const trigger = triggerChoice(definition, event.trigger.kind);
        return <tr key={event.id}>
          <td>{definition?.title ?? event.type} · {event.id}</td>
          <td><div className="v6-event-fields">
            {event.type === "management_rotation" && (definition?.trigger_types.length ?? 0) > 1 && <label><span>触发方式</span>
              <select value={event.trigger.kind} onChange={(input) => {
                const next = triggerChoice(definition, input.target.value as TriggerKind);
                replace({ ...event, trigger: { kind: next.kind, value: next.kind === "elapsed_ms" ? 500 : next.minimum, ...(next.requires_domain ? { domain: "s0" } : {}) } });
              }}>
                {definition?.trigger_types.map((kind) => <option key={kind} value={kind}>{triggerLabels[kind]}</option>)}
              </select>
            </label>}
            <label><span>{triggerLabels[trigger.kind]}</span><input type="number" min={trigger.minimum} max={trigger.maximum} step={1} value={event.trigger.value} onChange={(input) => {
              const value = Number(input.target.value);
              if (event.type === "management_rotation") replace({ ...event, trigger: { ...event.trigger, value } });
              else replace({ ...event, trigger: { kind: event.trigger.kind, value } });
            }} /></label>
            {event.type === "management_rotation" && trigger.requires_domain && <label><span>业务共识域</span><input placeholder="s0" value={event.trigger.domain ?? ""} onChange={(input) => replace({ ...event, trigger: { ...event.trigger, domain: input.target.value } })} /></label>}
          </div></td>
          <td><div className="v6-event-fields">
            {event.type === "management_rotation" ? <RotationParameters event={event} definition={definition} update={replace} /> : <NetworkParameters event={event} definition={definition} update={replace} />}
          </div></td>
          <td><button type="button" className="ghost-button" aria-label={"移除 " + event.id} onClick={() => onChange(events.filter(({ id }) => id !== event.id))}>移除</button></td>
        </tr>;
      })}</tbody>
    </table></div>}
  </>;
}

function ScenarioTimeline({ events }: { events: ScenarioEvent[] }) {
  if (!events.length) return null;
  const timeEvents = events.filter(({ trigger }) => trigger.kind === "elapsed_ms");
  const conditions = events.filter(({ trigger }) => trigger.kind !== "elapsed_ms");
  const end = Math.max(1, ...timeEvents.map((event) => event.trigger.value + (event.type === "business_network_delay" ? event.duration_ms : 0)));
  return <div className="mbe-composer-timeline" aria-label="计划动态时间线">
    <h4>计划时间线</h4>
    {timeEvents.length > 0 && <div>
      <div className="mbe-composer-timeline-axis"><span>业务启动 · 0 ms</span><span>{end} ms</span></div>
      {timeEvents.map((event) => {
        const delay = event.type === "business_network_delay";
        const start = Math.max(0, Math.min(100, event.trigger.value / end * 100));
        const width = delay ? Math.max(1, event.duration_ms / end * 100) : 0;
        return <div key={event.id} className="mbe-composer-timeline-row">
          <div><strong>{event.id}</strong> <small>{delay ? `${event.trigger.value}–${event.trigger.value + event.duration_ms} ms · 延迟 ${event.delay_ms} ms` : `${event.trigger.value} ms · 轮换`}</small></div>
          <div className="mbe-composer-timeline-track" aria-hidden="true"><span data-interval={delay} style={{ left: start + "%", width: width + "%" }} /></div>
        </div>;
      })}
    </div>}
    {conditions.length > 0 && <div>
      <h5>条件触发</h5>
      <ul>{conditions.map((event) => <li key={event.id}><strong>{event.id}</strong> · {triggerLabels[event.trigger.kind]} ≥ {event.trigger.value}{event.type === "management_rotation" && event.trigger.domain ? `（${event.trigger.domain}）` : ""}</li>)}</ul>
    </div>}
  </div>;
}

function RotationParameters({ event, definition, update }: { event: RotationEvent; definition?: EventDefinition; update: (event: RotationEvent) => void }) {
  const range = definition?.parameters?.find(({ id }) => id === "timeout_ms");
  return range ? <label><span>等待上限（ms）</span><input type="number" min={range.minimum} max={range.maximum} step={1} value={event.timeout_ms ?? 10000} onChange={(input) => update({ ...event, timeout_ms: Number(input.target.value) })} /></label> : null;
}

function NetworkParameters({ event, definition, update }: { event: NetworkDelayEvent; definition?: EventDefinition; update: (event: NetworkDelayEvent) => void }) {
  return <>{(["delay_ms", "duration_ms"] as const).map((field) => {
    const range = definition?.parameters?.find(({ id }) => id === field);
    return <label key={field}><span>{field === "delay_ms" ? "消息延迟（ms）" : "持续时间（ms）"}</span>
      <input type="number" min={range?.minimum} max={range?.maximum} step={1} value={event[field]} onChange={(input) => update({ ...event, [field]: Number(input.target.value) })} />
    </label>;
  })}</>;
}
