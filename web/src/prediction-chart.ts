import { Component, computed, effect, input, signal } from '@angular/core';
import { FormsModule } from '@angular/forms';
import { DagGraph } from './dag-graph';
import { Distribution, Plan, Port, Prediction } from './types';

const PALETTE = ['#0d6d62', '#2563eb', '#d97706', '#9333ea', '#dc2626', '#475569'];
const numFmt = new Intl.NumberFormat(undefined, { maximumSignificantDigits: 5 });
const axisFmt = new Intl.NumberFormat(undefined, { maximumSignificantDigits: 4 });

interface OutputEntry {
  index: number;
  key: string;
  port: Port;
  unit: string;
  values: number[];
  lower?: number[];
  upper?: number[];
  distributions?: Distribution[];
}

interface PlottedPoint {
  key: string;
  outputKey: string;
  stage: string;
  portName: string;
  unit: string;
  batchIndex: number;
  batch: string;
  color: string;
  x: number;
  yMean: number;
  meanVal: number;
  lowerVal?: number;
  upperVal?: number;
  yLower?: number;
  yUpper?: number;
  violinPath?: string;
  rawMean: number;
  rawLower?: number;
  rawUpper?: number;
}

interface PlottedLine {
  key: string;
  batch: string;
  color: string;
  dashed: boolean;
  points: string;
}

interface ChartLane {
  id: string;
  title: string;
  unit: string;
  ticks: { value: number; y: number; label: string }[];
  zeroY: number | null;
  points: PlottedPoint[];
  lines: PlottedLine[];
  stagePorts: { stage: string; x: number; y: number; label: string }[];
}

@Component({
  selector: 'cadts-prediction-chart',
  imports: [FormsModule, DagGraph],
  template: `
    <div class="pchart-shell">
      <div class="pchart-controls">
        <div class="pchart-group">
          <label class="pchart-inline-label" for="pchart-focus">Focus</label>
          <select id="pchart-focus" class="pchart-select" [ngModel]="focusMode()" (ngModelChange)="onFocusChange($event)">
            <option value="__all__">All predicted outputs ({{ allOutputs().length }})</option>
            @for (out of allOutputs(); track out.key) {
              <option [value]="out.key">Causal chain -> {{ out.key }}</option>
            }
          </select>

          @if (plan(); as compiled) {
            <span class="btn-with-tip">
              <button type="button" class="quiet dag-btn" (click)="showGraphPicker.set(!showGraphPicker())">
                {{ showGraphPicker() ? 'Hide graph picker' : 'Pick from graph' }}
              </button>
              <span class="tip" tabindex="0" role="note" data-tip="Open the compiled process graph to click stages and toggle their outputs on the chart.">?</span>
            </span>
          }
        </div>

        <div class="pchart-group">
          @if (result().IDs.length >= 2) {
            <span class="btn-with-tip">
              <div class="pchart-seg" role="group" aria-label="Scale mode">
                <button type="button" class="quiet dag-btn" [class.seg-active]="!relativeMode()" (click)="relativeMode.set(false)">Absolute</button>
                <button type="button" class="quiet dag-btn" [class.seg-active]="relativeMode()" (click)="relativeMode.set(true)">Relative (%)</button>
              </div>
              <span class="tip tip-right" tabindex="0" role="note" data-tip="Absolute plots each unit in its own lane; Relative (%) overlays all metrics as percent change vs a baseline scenario.">?</span>
            </span>
            @if (relativeMode()) {
              <label class="pchart-inline-label" for="pchart-base">vs</label>
              <select id="pchart-base" class="pchart-select" [ngModel]="baselineIndex()" (ngModelChange)="baselineIndex.set(+$event)">
                @for (id of result().IDs; track id; let i = $index) {
                  <option [value]="i">{{ id }}</option>
                }
              </select>
            }
          }
        </div>
      </div>

      @if (showGraphPicker() && plan(); as compiled) {
        <div class="pchart-graph-wrap">
          <cadts-dag-graph
            [plan]="compiled"
            [pickerMode]="true"
            [pinnedStageIds]="activeStageSet()"
            [availableStageIds]="availableStageSet()"
            (stageClicked)="toggleStage($event)"
          ></cadts-dag-graph>
        </div>
      }

      <div class="pchart-filters">
        <div class="pchart-filter-row">
          <span class="pchart-filter-title">Metrics</span>
          <div class="pchart-pills">
            @for (out of allOutputs(); track out.key) {
              <button
                type="button"
                class="pchart-pill"
                [class.pill-on]="selectedOutputKeys().has(out.key)"
                (click)="toggleOutput(out.key)"
              >
                {{ out.key }}@if (out.unit) { <span class="pill-unit">{{ out.unit }}</span> }
              </button>
            }
          </div>
        </div>

        <div class="pchart-filter-row">
          <span class="pchart-filter-title">Scenarios</span>
          <div class="pchart-pills">
            @for (batch of result().IDs; track batch; let i = $index) {
              <button
                type="button"
                class="pchart-pill"
                [class.pill-on]="selectedBatches().has(i)"
                (click)="toggleBatch(i)"
              >
                <i class="pill-dot" [style.background]="colorFor(i)"></i>{{ batch }}
              </button>
            }
          </div>
        </div>
      </div>

      @if (lanes().length === 0) {
        <p class="muted pchart-empty">Select at least one metric and scenario above to plot.</p>
      } @else {
        <div class="pchart-readout" aria-live="polite">
          @if (hoveredPoint(); as pt) {
            <span class="readout-dot" [style.background]="pt.color"></span>
            <strong>{{ pt.outputKey }}</strong>
            <span class="muted">· {{ pt.batch }}</span>
            <span>Mean <strong>{{ fmt(pt.rawMean) }}</strong>@if (pt.unit) { {{ pt.unit }} }</span>
            @if (pt.rawLower !== undefined && pt.rawUpper !== undefined) {
              <span>
                {{ fmt(result().Level * 100) }}% PI
                <strong>[{{ fmt(pt.rawLower) }}, {{ fmt(pt.rawUpper) }}]</strong>&#32;<span class="muted">(width {{ fmt(pt.rawUpper - pt.rawLower) }})</span>
              </span>
            }
            @if (relativeMode()) {
              <span class="muted">· {{ pt.meanVal >= 0 ? '+' : '' }}{{ fmt(pt.meanVal) }}% vs {{ result().IDs[baselineIndex()] }}</span>
            }
          } @else {
            <span class="muted">
              Hover any dot or half-violin to inspect exact values.
              @if (result().Level) {
                Dots show initial mean predictions; vertical bars show {{ fmt(result().Level * 100) }}% intervals; right-side half-violins show predictive density.
              } @else {
                Dots show initial mean predictions (set interval level > 0 for uncertainty half-violins).
              }
            </span>
          }
        </div>

        <div class="pchart-scroll">
          <div class="pchart-lanes" [style.min-width.px]="svgWidth()">
            @for (lane of lanes(); track lane.id; let isLast = $last) {
              <div class="pchart-lane">
                <div class="pchart-lane-head">
                  <strong>{{ lane.title }}</strong>
                  @if (lane.unit) { <span class="pchart-unit-badge">{{ lane.unit }}</span> }
                </div>
                <svg
                  class="pchart-svg"
                  [attr.viewBox]="'0 0 ' + svgWidth() + ' ' + (isLast ? laneHeight + axisFooter : laneHeight)"
                  [attr.height]="isLast ? laneHeight + axisFooter : laneHeight"
                  role="img"
                  [attr.aria-label]="lane.title + ' prediction plot'"
                >
                  <!-- Vertical stage guides -->
                  @for (st of visibleStages(); track st.id) {
                    <rect
                      class="stage-hover-band"
                      [class.stage-active]="hoveredStage() === st.id"
                      [attr.x]="st.x - stageStep() / 2"
                      [attr.y]="padTop"
                      [attr.width]="stageStep()"
                      [attr.height]="plotHeight"
                      (mouseenter)="hoveredStage.set(st.id)"
                      (mouseleave)="hoveredStage.set(null)"
                    />
                    <line
                      class="stage-guide"
                      [class.stage-guide-active]="hoveredStage() === st.id"
                      [attr.x1]="st.x"
                      [attr.y1]="padTop"
                      [attr.x2]="st.x"
                      [attr.y2]="padTop + plotHeight"
                    />
                  }

                  <!-- Horizontal grid & y-axis ticks -->
                  @for (tick of lane.ticks; track tick.value) {
                    <line class="y-grid" [attr.x1]="padLeft" [attr.y1]="tick.y" [attr.x2]="svgWidth() - padRight" [attr.y2]="tick.y" />
                    <text class="y-tick-label" [attr.x]="padLeft - 10" [attr.y]="tick.y + 3.5" text-anchor="end">{{ tick.label }}</text>
                  }

                  @if (lane.zeroY !== null) {
                    <line class="zero-line" [attr.x1]="padLeft" [attr.y1]="lane.zeroY" [attr.x2]="svgWidth() - padRight" [attr.y2]="lane.zeroY" />
                  }

                  <!-- Port name sub-labels inside lane -->
                  @for (sp of lane.stagePorts; track sp.stage + ':' + sp.label) {
                    <text class="port-caption" [attr.x]="sp.x" [attr.y]="sp.y" text-anchor="middle">{{ sp.label }}</text>
                  }

                  <!-- Connecting mean lines -->
                  @for (line of lane.lines; track line.key) {
                    <polyline
                      class="mean-line"
                      [class.mean-line-dashed]="line.dashed"
                      [attr.points]="line.points"
                      [attr.stroke]="line.color"
                    />
                  }

                  <!-- Right-side half-violins, PI bars, and mean dots -->
                  @for (pt of lane.points; track pt.key) {
                    <g
                      class="violin-point"
                      [class.point-hovered]="hoveredPoint()?.key === pt.key"
                      (mouseenter)="hoveredPoint.set(pt); hoveredStage.set(pt.stage)"
                      (mouseleave)="hoveredPoint.set(null); hoveredStage.set(null)"
                    >
                      @if (pt.violinPath) {
                        <path
                          class="half-violin"
                          [attr.d]="pt.violinPath"
                          [attr.fill]="pt.color"
                          [attr.stroke]="pt.color"
                        />
                      }
                      @if (pt.yLower !== undefined && pt.yUpper !== undefined) {
                        <line
                          class="pi-stem"
                          [attr.x1]="pt.x"
                          [attr.y1]="pt.yUpper"
                          [attr.x2]="pt.x"
                          [attr.y2]="pt.yLower"
                          [attr.stroke]="pt.color"
                        />
                        <line class="pi-cap" [attr.x1]="pt.x - 4" [attr.y1]="pt.yUpper" [attr.x2]="pt.x + 4" [attr.y2]="pt.yUpper" [attr.stroke]="pt.color" />
                        <line class="pi-cap" [attr.x1]="pt.x - 4" [attr.y1]="pt.yLower" [attr.x2]="pt.x + 4" [attr.y2]="pt.yLower" [attr.stroke]="pt.color" />
                      }
                      <circle class="mean-dot-hit" [attr.cx]="pt.x" [attr.cy]="pt.yMean" r="11" />
                      <circle class="mean-dot" [attr.cx]="pt.x" [attr.cy]="pt.yMean" r="4.8" [attr.fill]="pt.color" />
                    </g>
                  }

                  <!-- Shared stage x-axis on bottom lane -->
                  @if (isLast) {
                    <line class="x-axis" [attr.x1]="padLeft" [attr.y1]="padTop + plotHeight" [attr.x2]="svgWidth() - padRight" [attr.y2]="padTop + plotHeight" />
                    @for (st of visibleStages(); track st.id) {
                      <line class="x-tick" [attr.x1]="st.x" [attr.y1]="padTop + plotHeight" [attr.x2]="st.x" [attr.y2]="padTop + plotHeight + 6" />
                      <text class="x-tick-label" [attr.x]="st.x" [attr.y]="padTop + plotHeight + 22" text-anchor="middle">{{ st.id }}</text>
                    }
                  }
                </svg>
              </div>
            }
          </div>
        </div>
      }
    </div>
  `,
})
export class PredictionChart {
  readonly result = input.required<Prediction>();
  readonly plan = input<Plan | null>(null);

  readonly focusMode = signal<string>('__all__');
  readonly selectedOutputKeys = signal<ReadonlySet<string>>(new Set());
  readonly selectedBatches = signal<ReadonlySet<number>>(new Set());
  readonly relativeMode = signal(false);
  readonly baselineIndex = signal(0);
  readonly showGraphPicker = signal(false);
  readonly hoveredStage = signal<string | null>(null);
  readonly hoveredPoint = signal<PlottedPoint | null>(null);

  readonly padLeft = 72;
  readonly padRight = 64;
  readonly padTop = 24;
  readonly plotHeight = 164;
  readonly laneHeight = 200;
  readonly axisFooter = 34;

  private lastSignature = '';

  readonly allOutputs = computed<OutputEntry[]>(() => {
    const res = this.result();
    return res.Outputs.map((out, index) => ({
      index,
      key: `${out.Port.stage}.${out.Port.port}`,
      port: out.Port,
      unit: out.Unit || '',
      values: out.Values,
      lower: res.Bounds?.[index]?.Lower,
      upper: res.Bounds?.[index]?.Upper,
      distributions: res.Bounds?.[index]?.Distributions,
    }));
  });

  readonly stageOrder = computed<string[]>(() => {
    const compiled = this.plan();
    const order: string[] = [];
    const seen = new Set<string>();
    if (compiled?.steps) {
      for (const step of compiled.steps) {
        if (step.stage && !seen.has(step.stage.id)) {
          seen.add(step.stage.id);
          order.push(step.stage.id);
        }
      }
    }
    for (const out of this.allOutputs()) {
      if (!seen.has(out.port.stage)) {
        seen.add(out.port.stage);
        order.push(out.port.stage);
      }
    }
    return order;
  });

  readonly availableStageSet = computed(() => new Set(this.allOutputs().map(o => o.port.stage)));

  readonly activeOutputs = computed(() => {
    const keys = this.selectedOutputKeys();
    return this.allOutputs().filter(o => keys.has(o.key));
  });

  readonly activeStageSet = computed(() => new Set(this.activeOutputs().map(o => o.port.stage)));

  readonly visibleStageIds = computed<string[]>(() => {
    const active = this.activeStageSet();
    const ordered = this.stageOrder().filter(id => active.has(id));
    return ordered.length ? ordered : this.stageOrder();
  });

  readonly svgWidth = computed(() => {
    const n = Math.max(2, this.visibleStageIds().length);
    return Math.max(540, this.padLeft + this.padRight + n * 195);
  });

  readonly stageStep = computed(() => {
    const ids = this.visibleStageIds();
    const span = this.svgWidth() - this.padLeft - this.padRight;
    return ids.length <= 1 ? span : span / ids.length;
  });

  readonly visibleStages = computed(() => {
    const ids = this.visibleStageIds();
    const step = this.stageStep();
    return ids.map((id, i) => ({
      id,
      x: this.padLeft + step * (i + 0.5),
    }));
  });

  readonly stageXMap = computed(() => new Map(this.visibleStages().map(s => [s.id, s.x])));

  readonly lanes = computed<ChartLane[]>(() => {
    const outputs = this.activeOutputs();
    const batches = [...this.selectedBatches()].sort((a, b) => a - b);
    if (!outputs.length || !batches.length) return [];

    const stageX = this.stageXMap();
    const stageRank = new Map(this.visibleStageIds().map((id, i) => [id, i]));
    const isRel = this.relativeMode() && this.result().IDs.length >= 2;
    const baseIdx = Math.min(this.baselineIndex(), Math.max(0, this.result().IDs.length - 1));

    // Group outputs into lanes: one unified lane in Relative (%) mode, or one lane per unit in Absolute mode.
    const groups = new Map<string, OutputEntry[]>();
    if (isRel) {
      groups.set('%', outputs);
    } else {
      for (const out of outputs) {
        const groupKey = out.unit || '__unitless__';
        if (!groups.has(groupKey)) groups.set(groupKey, []);
        groups.get(groupKey)!.push(out);
      }
    }

    const res: ChartLane[] = [];
    const maxViolinWidth = Math.min(46, Math.max(22, this.stageStep() * 0.24));

    for (const [groupKey, groupOutputs] of groups.entries()) {
      const sorted = [...groupOutputs].sort(
        (a, b) => (stageRank.get(a.port.stage) ?? 0) - (stageRank.get(b.port.stage) ?? 0) || a.port.port.localeCompare(b.port.port)
      );

      // Count multiple ports in the same stage inside this lane for horizontal spacing.
      const portsAtStage = new Map<string, OutputEntry[]>();
      for (const out of sorted) {
        if (!portsAtStage.has(out.port.stage)) portsAtStage.set(out.port.stage, []);
        portsAtStage.get(out.port.stage)!.push(out);
      }

      // Compute domain across all active batches and distributions in this lane.
      let yMin = Infinity;
      let yMax = -Infinity;
      const toDisplay = (out: OutputEntry, v: number): number => {
        if (!isRel) return v;
        const base = out.values[baseIdx];
        if (!base) return 0;
        return ((v - base) / Math.abs(base)) * 100;
      };

      for (const out of sorted) {
        for (const b of batches) {
          const m = toDisplay(out, out.values[b]);
          yMin = Math.min(yMin, m);
          yMax = Math.max(yMax, m);
          if (out.lower && out.upper) {
            yMin = Math.min(yMin, toDisplay(out, out.lower[b]));
            yMax = Math.max(yMax, toDisplay(out, out.upper[b]));
          }
          const dist = out.distributions?.[b];
          if (dist && dist.Max > dist.Min) {
            yMin = Math.min(yMin, toDisplay(out, dist.Min));
            yMax = Math.max(yMax, toDisplay(out, dist.Max));
          }
        }
      }
      if (isRel) {
        yMin = Math.min(yMin, 0);
        yMax = Math.max(yMax, 0);
      }
      if (!Number.isFinite(yMin) || !Number.isFinite(yMax)) continue;
      if (yMax === yMin) {
        const pad = Math.max(Math.abs(yMin) * 0.1, 1);
        yMin -= pad;
        yMax += pad;
      } else {
        const pad = (yMax - yMin) * 0.08;
        yMin -= pad;
        yMax += pad;
      }

      const tickVals = niceTicks(yMin, yMax, 4);
      const domMin = Math.min(yMin, tickVals[0]);
      const domMax = Math.max(yMax, tickVals[tickVals.length - 1]);
      const yOf = (v: number) => this.padTop + this.plotHeight - ((v - domMin) / (domMax - domMin)) * this.plotHeight;

      const ticks = tickVals.map(value => ({
        value,
        y: yOf(value),
        label: isRel ? `${value > 0 ? '+' : ''}${axisFmt.format(value)}%` : axisFmt.format(value),
      }));

      const zeroY = isRel && domMin < 0 && domMax > 0 ? yOf(0) : null;

      // Position dots, PI bars, and right-side half-violins.
      const points: PlottedPoint[] = [];
      const stagePorts: { stage: string; x: number; y: number; label: string }[] = [];
      const byBatch = new Map<number, PlottedPoint[]>();

      const batchSpread = batches.length <= 1 ? 0 : Math.min(12, Math.max(6, 22 / batches.length));

      for (const [stageId, stageOutputs] of portsAtStage.entries()) {
        const baseStageX = stageX.get(stageId) ?? this.padLeft;
        const portSpread = stageOutputs.length <= 1 ? 0 : Math.min(92, this.stageStep() * 0.44);

        stageOutputs.forEach((out, pIdx) => {
          const portCenterX =
            stageOutputs.length <= 1
              ? baseStageX
              : baseStageX + (pIdx - (stageOutputs.length - 1) / 2) * portSpread;

          const maxChars = stageOutputs.length <= 1 ? 24 : Math.max(10, Math.floor((portSpread - 8) / 6.3));
          stagePorts.push({
            stage: stageId,
            x: portCenterX,
            y: stageOutputs.length > 1 && pIdx % 2 === 1 ? this.padTop + 4 : this.padTop - 8,
            label: out.port.port.length > maxChars ? out.port.port.slice(0, maxChars - 1) + '…' : out.port.port,
          });

          batches.forEach((b, bi) => {
            const cx = portCenterX + (bi - (batches.length - 1) / 2) * batchSpread;
            const meanVal = toDisplay(out, out.values[b]);
            const rawLower = out.lower?.[b];
            const rawUpper = out.upper?.[b];
            const lowerVal = rawLower !== undefined ? toDisplay(out, rawLower) : undefined;
            const upperVal = rawUpper !== undefined ? toDisplay(out, rawUpper) : undefined;
            const dist = out.distributions?.[b];
            let violinPath: string | undefined;
            if (dist && dist.Densities.length >= 2 && dist.Max > dist.Min) {
              violinPath = buildHalfViolin(cx, dist, maxViolinWidth, v => yOf(toDisplay(out, v)));
            }
            const pt: PlottedPoint = {
              key: `${out.key}:${b}`,
              outputKey: out.key,
              stage: stageId,
              portName: out.port.port,
              unit: out.unit,
              batchIndex: b,
              batch: this.result().IDs[b],
              color: this.colorFor(b),
              x: cx,
              yMean: yOf(meanVal),
              meanVal,
              lowerVal,
              upperVal,
              yLower: lowerVal !== undefined ? yOf(lowerVal) : undefined,
              yUpper: upperVal !== undefined ? yOf(upperVal) : undefined,
              violinPath,
              rawMean: out.values[b],
              rawLower,
              rawUpper,
            };
            points.push(pt);
            if (!byBatch.has(b)) byBatch.set(b, []);
            byBatch.get(b)!.push(pt);
          });
        });
      }

      // Connect dots across stages when there is at most one point per stage in this lane.
      const singlePortPerStage = [...portsAtStage.values()].every(list => list.length === 1);
      const lines: PlottedLine[] = [];
      if (singlePortPerStage) {
        for (const [b, pts] of byBatch.entries()) {
          if (pts.length < 2) continue;
          const orderedPts = [...pts].sort((a, c) => a.x - c.x);
          lines.push({
            key: `line:${groupKey}:${b}`,
            batch: this.result().IDs[b],
            color: this.colorFor(b),
            dashed: isRel,
            points: orderedPts.map(p => `${p.x},${p.yMean}`).join(' '),
          });
        }
      }

      const uniquePorts = [...new Set(sorted.map(o => o.port.port))];
      const title = isRel
        ? `Relative change vs ${this.result().IDs[baseIdx]}`
        : uniquePorts.length === 1
          ? uniquePorts[0]
          : groupKey === '__unitless__'
            ? 'Dimensionless outputs'
            : `Outputs in ${groupKey}`;

      res.push({
        id: groupKey,
        title,
        unit: isRel ? '%' : groupKey === '__unitless__' ? '' : groupKey,
        ticks,
        zeroY,
        points,
        lines,
        stagePorts,
      });
    }
    return res;
  });

  constructor() {
    effect(() => {
      const res = this.result();
      const sig = `${res.Method}:${res.IDs.join(',')}:${res.Outputs.map(o => `${o.Port.stage}.${o.Port.port}`).join(',')}`;
      if (sig === this.lastSignature) return;
      this.lastSignature = sig;

      const outputs = this.allOutputs();
      // If many outputs (>6), default to the final output's causal chain so the plot stays clean.
      if (outputs.length > 6 && this.plan()) {
        const last = outputs[outputs.length - 1];
        this.focusMode.set(last.key);
        this.selectedOutputKeys.set(this.causalOutputsFor(last.key));
      } else {
        this.focusMode.set('__all__');
        this.selectedOutputKeys.set(new Set(outputs.map(o => o.key)));
      }

      // Default to at most 4 scenarios active to avoid overlapping violin clutter.
      const defaultBatchCount = Math.min(res.IDs.length, 4);
      this.selectedBatches.set(new Set(Array.from({ length: defaultBatchCount }, (_, i) => i)));
      this.baselineIndex.set(0);
      this.relativeMode.set(false);
      this.hoveredPoint.set(null);
      this.hoveredStage.set(null);
    });
  }

  colorFor(batchIndex: number): string {
    return PALETTE[batchIndex % PALETTE.length];
  }

  fmt(value: number): string {
    return numFmt.format(value);
  }

  onFocusChange(mode: string) {
    this.focusMode.set(mode);
    if (mode === '__all__') {
      this.selectedOutputKeys.set(new Set(this.allOutputs().map(o => o.key)));
    } else {
      this.selectedOutputKeys.set(this.causalOutputsFor(mode));
    }
  }

  toggleOutput(key: string) {
    const next = new Set(this.selectedOutputKeys());
    if (next.has(key)) next.delete(key);
    else next.add(key);
    this.selectedOutputKeys.set(next);
  }

  toggleStage(stageId: string) {
    const stageOutputs = this.allOutputs().filter(o => o.port.stage === stageId);
    if (!stageOutputs.length) return;
    const next = new Set(this.selectedOutputKeys());
    const allSelected = stageOutputs.every(o => next.has(o.key));
    for (const out of stageOutputs) {
      if (allSelected) next.delete(out.key);
      else next.add(out.key);
    }
    this.selectedOutputKeys.set(next);
  }

  toggleBatch(index: number) {
    const next = new Set(this.selectedBatches());
    if (next.has(index)) {
      if (next.size > 1) next.delete(index);
    } else {
      next.add(index);
    }
    this.selectedBatches.set(next);
  }

  private causalOutputsFor(targetKey: string): Set<string> {
    const outputs = this.allOutputs();
    const compiled = this.plan();
    if (!compiled?.steps) {
      return new Set([targetKey]);
    }
    const target = outputs.find(o => o.key === targetKey);
    if (!target) return new Set();

    const neededPorts = new Set<string>([targetKey]);
    const neededTransforms = new Set<string>();
    for (let i = compiled.steps.length - 1; i >= 0; i--) {
      const step = compiled.steps[i];
      if (step.stage) {
        for (const model of step.stage.models ?? []) {
          const writesNeeded = (model.results ?? []).some(r => neededPorts.has(`${r.port.stage}.${r.port.port}`));
          if (!writesNeeded) continue;
          for (const arg of model.arguments ?? []) {
            if (arg.source.transform) neededTransforms.add(arg.source.transform);
          }
        }
      } else if (step.transform && neededTransforms.has(step.transform.id)) {
        for (const arg of step.transform.arguments ?? []) {
          neededPorts.add(`${arg.port.stage}.${arg.port.port}`);
        }
      }
    }
    return new Set(outputs.filter(o => neededPorts.has(o.key)).map(o => o.key));
  }
}

function buildHalfViolin(x: number, dist: Distribution, maxWidth: number, yOf: (v: number) => number): string {
  const n = dist.Densities.length;
  const step = (dist.Max - dist.Min) / (n - 1);
  const pts: string[] = [];
  const yStart = yOf(dist.Min);
  pts.push(`M ${x.toFixed(1)} ${yStart.toFixed(1)}`);
  for (let k = 0; k < n; k++) {
    const y = yOf(dist.Min + k * step);
    const w = dist.Densities[k] * maxWidth;
    pts.push(`L ${(x + w).toFixed(1)} ${y.toFixed(1)}`);
  }
  const yEnd = yOf(dist.Max);
  pts.push(`L ${x.toFixed(1)} ${yEnd.toFixed(1)} Z`);
  return pts.join(' ');
}

function niceTicks(minVal: number, maxVal: number, targetCount: number): number[] {
  const span = maxVal - minVal;
  if (!(span > 0)) return [minVal];
  const rawStep = span / targetCount;
  const mag = Math.pow(10, Math.floor(Math.log10(rawStep)));
  const norm = rawStep / mag;
  const step = (norm <= 1.5 ? 1 : norm <= 3 ? 2 : norm <= 7 ? 5 : 10) * mag;
  const start = Math.floor(minVal / step) * step;
  const end = Math.ceil(maxVal / step) * step;
  const ticks: number[] = [];
  for (let v = start; v <= end + step * 0.25 && ticks.length < 10; v += step) {
    ticks.push(Math.abs(v) < step * 1e-9 ? 0 : Number(v.toPrecision(10)));
  }
  return ticks;
}
