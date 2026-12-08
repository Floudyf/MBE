import { useState, type ReactNode } from "react";
import "./composer.css";

const steps = [
  { id: "object", label: "研究对象", title: "选择研究对象", description: "选择研究问题并标识计划。后端能力目录决定可以执行的研究对象。" },
  { id: "method", label: "方案选择", title: "选择基础系统和机制", description: "选择业务基础方法。管理类研究可以叠加独立的管理域。" },
  { id: "workload", label: "负载配置", title: "应用负载", description: "选择由方法实际处理的合成负载或真实数据回放，并核对预览结果。" },
  { id: "topology", label: "网络拓扑", title: "网络拓扑与资源", description: "配置物理节点和节点内并发，并核对编译后的实际排序与执行域。" },
  { id: "scenario", label: "动态场景", title: "事件编排", description: "按时钟和协议条件编排事件，区分计划时间与实际应用时间。" },
  { id: "design", label: "对照与变量", title: "实验设计与参数扫描", description: "明确对照、重复、变量及共享条件。" },
  { id: "review", label: "预检与运行", title: "预检与冻结矩阵", description: "核对后端返回的有效矩阵、阻塞和资源预算后启动实验。" },
] as const;

export type ComposerStep = (typeof steps)[number]["id"];
export type ComposerSections = Record<ComposerStep, ReactNode>;

type Props = {
  sections: ComposerSections;
  summary: ReadonlyArray<readonly [label: string, value: ReactNode]>;
  status: ReactNode;
  tools?: ReactNode;
  history?: ReactNode;
  onExit?: () => void;
  initialStep?: ComposerStep;
};

export default function ComposerShell({ sections, summary, status, tools, history, onExit, initialStep = "object" }: Props) {
  const [active, setActive] = useState(() => Math.max(0, steps.findIndex(({ id }) => id === initialStep)));
  const step = steps[active];

  return <div className="mbe-composer" data-testid="v6-composer">
    <header className="mbe-composer-heading">
      <div><h2>实验编排 / {step.label}</h2><p>{step.description}</p></div>
      <div className="button-row">
        {history}
        {onExit && <button className="ghost-button" type="button" onClick={onExit}>退出</button>}
      </div>
    </header>
    <nav className="mbe-composer-steps" aria-label="实验编排步骤">
      {steps.map(({ id, label }, index) => <button
        key={id}
        type="button"
        data-testid={`v6-composer-step-${id}`}
        aria-current={active === index ? "step" : undefined}
        className={active === index ? "is-current" : index < active ? "is-previous" : undefined}
        onClick={() => setActive(index)}
      ><span aria-hidden="true">{index < active ? "✓" : index + 1}</span>{label}</button>)}
    </nav>
    {status}
    <div className="mbe-composer-layout">
      <section className="mbe-composer-body" aria-labelledby="v6-composer-panel-title">
        <h3 id="v6-composer-panel-title">{String(active + 1).padStart(2, "0")} {step.title}</h3>
        {sections[step.id]}
      </section>
      <aside aria-label="实验摘要" className="mbe-composer-summary">
        <h3>实验摘要</h3>
        <dl>{summary.map(([label, value]) => <div key={label}><dt>{label}</dt><dd>{value ?? "未配置"}</dd></div>)}</dl>
        <p className="mbe-composer-note">修改计划参数后需要重新预检。</p>
        {tools && <div className="mbe-composer-summary-tools">{tools}</div>}
      </aside>
    </div>
    <footer className="mbe-composer-footer">
      <div>{active > 0 ? <button className="ghost-button" type="button" onClick={() => setActive(active - 1)}>上一步</button>
        : onExit && <button className="ghost-button" type="button" onClick={onExit}>返回项目</button>}</div>
      <span>步骤 {active + 1} / {steps.length}</span>
      <div>{active < steps.length - 1 && <button type="button" onClick={() => setActive(active + 1)}>下一步 →</button>}</div>
    </footer>
  </div>;
}
