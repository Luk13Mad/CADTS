import { Component, ElementRef, HostListener, computed, effect, input, output, signal, viewChild } from '@angular/core';
import { FormsModule } from '@angular/forms';
import { GraphEdge, GraphLayout, GraphNode, layoutPlan } from './dag-layout';
import { Plan } from './types';

@Component({
  selector: 'cadts-dag-graph',
  imports: [FormsModule],
  template: `
    <div class="dag-shell" [class.dag-tall]="tall()" [class.dag-compact]="pickerMode()">
      <div class="dag-toolbar">
        <div class="dag-search-wrap">
          <input
            type="search"
            class="dag-search"
            placeholder="Find stage, model, transform, or port…"
            [ngModel]="query()"
            (ngModelChange)="onQueryChange($event)"
            (keydown.enter)="focusNextMatch()"
            aria-label="Search compiled graph"
          >
          @if (query().trim()) {
            <span class="dag-match-count">
              {{ matches().length }} {{ matches().length === 1 ? 'match' : 'matches' }}
            </span>
            @if (matches().length > 0) {
              <button type="button" class="quiet dag-btn" (click)="focusNextMatch()" title="Jump to next match">Next</button>
            }
          }
        </div>
        <div class="dag-controls">
          <span class="btn-with-tip">
            <button type="button" class="quiet dag-btn" (click)="toggleExpandAll()">
              {{ expandAllPorts() ? 'Auto-compact' : 'All ports' }}
            </button>
            <span class="tip tip-right" tabindex="0" role="note" [attr.data-tip]="expandAllPorts() ? 'Auto-collapse nodes with more than 6 ports to save canvas space.' : 'Expand every input and output port on all nodes.'">?</span>
          </span>
          <div class="dag-zoom-group" role="group" aria-label="Zoom controls">
            <button type="button" class="quiet dag-btn" (click)="zoomBy(1 / 1.25)" aria-label="Zoom out" title="Zoom out">−</button>
            <button type="button" class="quiet dag-btn dag-zoom-readout" (click)="setZoom(1)" title="Reset zoom to 100%">
              {{ zoomPercent() }}%
            </button>
            <button type="button" class="quiet dag-btn" (click)="zoomBy(1.25)" aria-label="Zoom in" title="Zoom in">+</button>
          </div>
          <span class="btn-with-tip">
            <button type="button" class="quiet dag-btn" (click)="fitToView()">Fit</button>
            <span class="tip tip-right" tabindex="0" role="note" data-tip="Center and scale the entire graph to fit the viewport.">?</span>
          </span>
          <span class="btn-with-tip">
            <button type="button" class="quiet dag-btn" (click)="toggleTall()">
              {{ tall() ? 'Compact view' : 'Expand view' }}
            </button>
            <span class="tip tip-right" tabindex="0" role="note" data-tip="Toggle a taller canvas for inspecting large multi-stage graphs.">?</span>
          </span>
        </div>
      </div>

      <div class="dag-meta">
        <span class="dag-stats">
          {{ layout().stats.externalInputs }} external ·
          {{ layout().stats.stages }} {{ layout().stats.stages === 1 ? 'stage' : 'stages' }} ·
          {{ layout().stats.models }} {{ layout().stats.models === 1 ? 'model' : 'models' }} ·
          {{ layout().stats.transforms }} {{ layout().stats.transforms === 1 ? 'transform' : 'transforms' }} ·
          {{ layout().stats.edges }} edges
        </span>
        <span class="dag-legend">
          <span><i class="swatch swatch-ext"></i>External</span>
          <span><i class="swatch swatch-stage"></i>Stage</span>
          <span><i class="swatch swatch-transform"></i>Transform</span>
          @if (selectedNode()) {
            <span><i class="swatch swatch-up"></i>Upstream</span>
            <span><i class="swatch swatch-down"></i>Downstream</span>
          }
        </span>
      </div>

      <div class="dag-workspace" [class.has-inspector]="!pickerMode() && selectedNode() !== null">
        <div
          #viewport
          class="dag-viewport"
          [class.dragging]="dragging()"
          (wheel)="onWheel($event)"
          (pointerdown)="onPointerDown($event)"
          (pointermove)="onPointerMove($event)"
          (pointerup)="onPointerUp($event)"
          (pointercancel)="onPointerUp($event)"
          (dblclick)="fitToView()"
        >
          <svg
            class="dag-svg"
            role="img"
            aria-label="Compiled process DAG"
          >
            <defs>
              <pattern id="cadts-grid" width="24" height="24" patternUnits="userSpaceOnUse">
                <circle cx="2" cy="2" r="1" fill="#cedae6" />
              </pattern>
              <marker id="arrow-flow" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
                <path d="M 0 1.5 L 10 5 L 0 8.5 z" fill="#7c96ad" />
              </marker>
              <marker id="arrow-ext" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
                <path d="M 0 1.5 L 10 5 L 0 8.5 z" fill="#9a8455" />
              </marker>
              <marker id="arrow-up" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6.5" markerHeight="6.5" orient="auto-start-reverse">
                <path d="M 0 1.5 L 10 5 L 0 8.5 z" fill="#2b6cb0" />
              </marker>
              <marker id="arrow-down" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6.5" markerHeight="6.5" orient="auto-start-reverse">
                <path d="M 0 1.5 L 10 5 L 0 8.5 z" fill="#0d6d62" />
              </marker>
              <marker id="arrow-hover" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6.5" markerHeight="6.5" orient="auto-start-reverse">
                <path d="M 0 1.5 L 10 5 L 0 8.5 z" fill="#14283a" />
              </marker>
            </defs>

            <rect width="100%" height="100%" fill="url(#cadts-grid)" />

            <g [attr.transform]="svgTransform()">
              <!-- Edges -->
              @for (edge of layout().edges; track edge.id) {
                <g
                  class="dag-edge-group"
                  [class.edge-external]="edge.kind === 'external'"
                  [class.edge-upstream]="edgeRole(edge) === 'upstream'"
                  [class.edge-downstream]="edgeRole(edge) === 'downstream'"
                  [class.edge-dim]="edgeRole(edge) === 'dim'"
                  [class.edge-hover]="hoveredEdgeId() === edge.id"
                  (mouseenter)="hoveredEdgeId.set(edge.id)"
                  (mouseleave)="hoveredEdgeId.set(null)"
                  (click)="onEdgeClick($event, edge)"
                >
                  <path class="dag-edge-hit" [attr.d]="edge.path" />
                  <path
                    class="dag-edge"
                    [attr.d]="edge.path"
                    [attr.marker-end]="edgeMarker(edge)"
                  />
                  <title>{{ edge.label }}</title>
                </g>
              }

              <!-- Nodes -->
              @for (node of layout().nodes; track node.id) {
                <g
                  class="dag-node"
                  [class.node-external]="node.kind === 'external'"
                  [class.node-stage]="node.kind === 'stage'"
                  [class.node-transform]="node.kind === 'transform'"
                  [class.node-selected]="pickerMode() ? isStagePinned(node) : selectedId() === node.id"
                  [class.node-upstream]="nodeRole(node.id) === 'upstream'"
                  [class.node-downstream]="nodeRole(node.id) === 'downstream'"
                  [class.node-dim]="nodeRole(node.id) === 'dim'"
                  [class.node-match]="matchSet().has(node.id)"
                  [attr.transform]="'translate(' + node.x + ',' + node.y + ')'"
                  (click)="onNodeClick($event, node)"
                >
                  <title>{{ node.label }} — {{ node.subtitle }}</title>

                  @if (node.kind === 'external') {
                    <rect
                      class="node-card"
                      [attr.width]="node.width"
                      [attr.height]="node.height"
                      rx="23"
                      ry="23"
                    />
                    <text class="node-title" x="16" y="21">{{ trunc(node.label, 24) }}</text>
                    <text class="node-sub" x="16" y="36">external · {{ node.subtitle }}</text>
                    <circle class="port-dot port-dot-out" [attr.cx]="node.width" [attr.cy]="node.height / 2" r="4" />
                  } @else {
                    <rect
                      class="node-card"
                      [attr.width]="node.width"
                      [attr.height]="node.height"
                      rx="10"
                      ry="10"
                    />
                    <path
                      class="node-header-bg"
                      [attr.d]="headerPath(node.width, 48, 10)"
                    />
                    <line class="node-divider" x1="0" y1="48" [attr.x2]="node.width" y2="48" />

                    @if (node.stepIndex !== undefined) {
                      <rect class="step-badge" [attr.x]="node.width - 36" y="9" width="26" height="18" rx="5" />
                      <text class="step-badge-text" [attr.x]="node.width - 23" y="21.5" text-anchor="middle">#{{ node.stepIndex }}</text>
                    }

                    <text class="node-title" x="12" y="22">{{ trunc(node.label, Math.max(12, Math.floor((node.width - 56) / 8))) }}</text>
                    <text class="node-sub" x="12" y="38">{{ trunc(node.subtitle, Math.max(16, Math.floor((node.width - 24) / 6.7))) }}</text>

                    @if (node.collapsed) {
                      <text class="node-collapsed-note" [attr.x]="node.width / 2" y="69" text-anchor="middle">
                        {{ node.totalInputs }} in · {{ node.totalOutputs }} out (click to inspect)
                      </text>
                      @if (node.totalInputs > 0) {
                        <circle class="port-dot port-dot-in" cx="0" [attr.cy]="52 + (node.height - 52) / 2" r="4" />
                      }
                      @if (node.totalOutputs > 0) {
                        <circle class="port-dot port-dot-out" [attr.cx]="node.width" [attr.cy]="52 + (node.height - 52) / 2" r="4" />
                      }
                    } @else {
                      @for (port of node.inputs; track port.name) {
                        <circle class="port-dot port-dot-in" cx="0" [attr.cy]="port.y" r="3.6" />
                        <text class="port-label" x="10" [attr.y]="port.y + 3.5">{{ trunc(port.name, portMaxChars(node, 'in')) }}</text>
                      }
                      @for (port of node.outputs; track port.name) {
                        <circle class="port-dot port-dot-out" [attr.cx]="node.width" [attr.cy]="port.y" r="3.6" />
                        <text class="port-label" [attr.x]="node.width - 10" [attr.y]="port.y + 3.5" text-anchor="end">{{ trunc(port.name, portMaxChars(node, 'out')) }}</text>
                      }
                    }
                  }
                </g>
              }

              <!-- Hovered edge label rendered on top -->
              @if (hoveredEdge(); as edge) {
                <g class="edge-tooltip" [attr.transform]="'translate(' + edge.labelX + ',' + edge.labelY + ')'">
                  <rect
                    [attr.x]="-(edge.label.length * 3.6 + 8)"
                    y="-12"
                    [attr.width]="edge.label.length * 7.2 + 16"
                    height="20"
                    rx="5"
                  />
                  <text y="1.5" text-anchor="middle">{{ edge.label }}</text>
                </g>
              }
            </g>
          </svg>

          <div class="dag-hint">
            @if (pickerMode()) {
              Click any predicted stage to toggle it on the chart · Scroll to zoom · Drag to pan
            } @else {
              Scroll to zoom · Drag to pan · Click node to trace lineage · Double-click to fit
            }
          </div>
        </div>

        @if (!pickerMode() && selectedNode(); as node) {
          <aside class="dag-inspector" aria-label="Selected node details">
            <div class="inspector-head">
              <div>
                <span class="inspector-kind" [attr.data-kind]="node.kind">
                  {{ node.kind }}@if (node.stepIndex !== undefined) { · step #{{ node.stepIndex }} }
                </span>
                <h4>{{ node.label }}</h4>
              </div>
              <button type="button" class="quiet dag-btn" (click)="clearSelection()" aria-label="Close inspector">×</button>
            </div>

            <div class="inspector-lineage">
              <div>
                <span class="inspector-label">Upstream ({{ upstreamNodes().length }})</span>
                <div class="chip-list">
                  @for (up of upstreamNodes(); track up.id) {
                    <button type="button" class="chip chip-up" (click)="focusNode(up.id)">{{ up.label }}</button>
                  } @empty {
                    <span class="muted">None</span>
                  }
                </div>
              </div>
              <div>
                <span class="inspector-label">Downstream ({{ downstreamNodes().length }})</span>
                <div class="chip-list">
                  @for (down of downstreamNodes(); track down.id) {
                    <button type="button" class="chip chip-down" (click)="focusNode(down.id)">{{ down.label }}</button>
                  } @empty {
                    <span class="muted">None (terminal)</span>
                  }
                </div>
              </div>
            </div>

            @if (node.stage; as stage) {
              <div class="inspector-section">
                <h5>Models ({{ stage.models.length }})</h5>
                @for (m of stage.models; track m.id) {
                  <div class="inspector-model">
                    <div class="inspector-model-head">
                      <strong>{{ m.id }}</strong>
                      <code>{{ m.reference }}&#64;{{ m.version }}</code>
                    </div>
                    <div class="inspector-ports">
                      <div>
                        <span class="inspector-label">Inputs</span>
                        <ul>
                          @for (arg of m.arguments; track arg.name) {
                            <li>
                              <code>{{ arg.name }}</code> ← <span class="port-ref">{{ arg.port }}</span>
                              <small class="muted">
                                @if (arg.source.externalInput) {
                                  (external: {{ arg.source.externalInput }})
                                } @else {
                                  ({{ arg.source.transform }}.{{ arg.source.result }})
                                }
                              </small>
                            </li>
                          }
                        </ul>
                      </div>
                      <div>
                        <span class="inspector-label">Outputs</span>
                        <ul>
                          @for (res of m.results; track res.name) {
                            <li><code>{{ res.name }}</code> → <span class="port-ref">{{ res.port.port }}</span></li>
                          }
                        </ul>
                      </div>
                    </div>
                  </div>
                }
              </div>
            }

            @if (node.transform; as tr) {
              <div class="inspector-section">
                <h5>Operation</h5>
                <p class="inspector-op"><code>{{ tr.operation }}&#64;{{ tr.version }}</code></p>
                <span class="inspector-label">Arguments</span>
                <ul class="inspector-list">
                  @for (arg of tr.arguments; track arg.name) {
                    <li><code>{{ arg.name }}</code> ← <span class="port-ref">{{ arg.port.stage }}.{{ arg.port.port }}</span></li>
                  }
                </ul>
                <span class="inspector-label">Results & fan-out</span>
                <ul class="inspector-list">
                  @for (res of tr.results; track res.name) {
                    <li>
                      <code>{{ res.name }}</code> →
                      @for (t of res.targets; track t.stage + '.' + t.port; let last = $last) {
                        <span class="port-ref">{{ t.stage }}.{{ t.port }}</span>@if (!last) {, }
                      }
                    </li>
                  }
                </ul>
              </div>
            }

            @if (node.external; as ext) {
              <div class="inspector-section">
                <h5>Feeds stage inputs ({{ ext.targets.length }})</h5>
                <ul class="inspector-list">
                  @for (t of ext.targets; track t.stage + '.' + t.port) {
                    <li>
                      <button type="button" class="link-btn" (click)="focusNode('stage:' + t.stage)">{{ t.stage }}</button>.<span class="port-ref">{{ t.port }}</span>
                    </li>
                  }
                </ul>
              </div>
            }
          </aside>
        }
      </div>
    </div>
  `,
})
export class DagGraph {
  readonly Math = Math;
  readonly plan = input.required<Plan>();
  readonly pickerMode = input(false);
  readonly pinnedStageIds = input<ReadonlySet<string>>(new Set());
  readonly availableStageIds = input<ReadonlySet<string> | null>(null);
  readonly stageClicked = output<string>();
  readonly viewport = viewChild<ElementRef<HTMLDivElement>>('viewport');

  readonly expandAllPorts = signal(false);
  readonly expandedNodes = signal<ReadonlySet<string>>(new Set());
  readonly selectedId = signal<string | null>(null);
  readonly hoveredEdgeId = signal<string | null>(null);
  readonly query = signal('');
  readonly matchIndex = signal(0);
  readonly tall = signal(false);

  readonly zoom = signal(1);
  readonly panX = signal(0);
  readonly panY = signal(0);
  readonly dragging = signal(false);

  private dragStartX = 0;
  private dragStartY = 0;
  private panStartX = 0;
  private panStartY = 0;
  private dragged = false;
  private lastDigest = '';

  readonly layout = computed<GraphLayout>(() =>
    layoutPlan(this.plan(), this.expandAllPorts(), this.expandedNodes())
  );

  readonly zoomPercent = computed(() => Math.round(this.zoom() * 100));
  readonly svgTransform = computed(() => `translate(${this.panX()}, ${this.panY()}) scale(${this.zoom()})`);

  readonly selectedNode = computed<GraphNode | null>(() => {
    const id = this.selectedId();
    return id ? this.layout().nodeMap.get(id) ?? null : null;
  });

  readonly hoveredEdge = computed<GraphEdge | null>(() => {
    const id = this.hoveredEdgeId();
    return id ? this.layout().edges.find(e => e.id === id) ?? null : null;
  });

  readonly matches = computed<GraphNode[]>(() => {
    const q = this.query().trim().toLowerCase();
    if (!q) return [];
    return this.layout().nodes.filter(n => n.searchText.includes(q));
  });

  readonly matchSet = computed(() => new Set(this.matches().map(n => n.id)));

  readonly upstreamSet = computed(() => {
    const id = this.selectedId();
    return id ? this.layout().upstream.get(id) ?? new Set<string>() : new Set<string>();
  });

  readonly downstreamSet = computed(() => {
    const id = this.selectedId();
    return id ? this.layout().downstream.get(id) ?? new Set<string>() : new Set<string>();
  });

  readonly upstreamNodes = computed(() => {
    const map = this.layout().nodeMap;
    return [...this.upstreamSet()].map(id => map.get(id)!).filter(Boolean).sort((a, b) => a.layer - b.layer || a.label.localeCompare(b.label));
  });

  readonly downstreamNodes = computed(() => {
    const map = this.layout().nodeMap;
    return [...this.downstreamSet()].map(id => map.get(id)!).filter(Boolean).sort((a, b) => a.layer - b.layer || a.label.localeCompare(b.label));
  });

  constructor() {
    effect(() => {
      const plan = this.plan();
      const digest = plan.digest || JSON.stringify(plan.steps?.length ?? 0);
      if (digest !== this.lastDigest) {
        this.lastDigest = digest;
        this.selectedId.set(null);
        this.expandedNodes.set(new Set());
        this.query.set('');
        this.matchIndex.set(0);
        // Fit once the viewport has laid out.
        requestAnimationFrame(() => this.fitToView());
      }
    });
  }

  @HostListener('window:keydown.escape')
  onEscape() {
    if (this.selectedId()) this.clearSelection();
  }

  toggleExpandAll() {
    this.expandAllPorts.set(!this.expandAllPorts());
    requestAnimationFrame(() => this.fitToView());
  }

  toggleTall() {
    this.tall.set(!this.tall());
    requestAnimationFrame(() => this.fitToView());
  }

  onQueryChange(value: string) {
    this.query.set(value);
    this.matchIndex.set(0);
  }

  focusNextMatch() {
    const list = this.matches();
    if (!list.length) return;
    const idx = this.matchIndex() % list.length;
    this.focusNode(list[idx].id);
    this.matchIndex.set((idx + 1) % list.length);
  }

  focusNode(id: string) {
    this.selectNode(id);
    requestAnimationFrame(() => {
      const node = this.layout().nodeMap.get(id);
      const el = this.viewport()?.nativeElement;
      if (!node || !el) return;
      const rect = el.getBoundingClientRect();
      const targetZoom = Math.max(this.zoom(), 0.85);
      this.zoom.set(targetZoom);
      this.panX.set(rect.width / 2 - (node.x + node.width / 2) * targetZoom);
      this.panY.set(rect.height / 2 - (node.y + node.height / 2) * targetZoom);
    });
  }

  selectNode(id: string) {
    this.selectedId.set(id);
    const node = this.layout().nodeMap.get(id);
    if (node?.collapsed) {
      const next = new Set(this.expandedNodes());
      next.add(id);
      this.expandedNodes.set(next);
    }
  }

  clearSelection() {
    this.selectedId.set(null);
  }

  isStagePinned(node: GraphNode): boolean {
    return node.kind === 'stage' && !!node.stage && this.pinnedStageIds().has(node.stage.id);
  }

  onNodeClick(event: MouseEvent, node: GraphNode) {
    event.stopPropagation();
    if (this.dragged) return;
    if (this.pickerMode()) {
      if (node.kind === 'stage' && node.stage) {
        const avail = this.availableStageIds();
        if (!avail || avail.has(node.stage.id)) {
          this.stageClicked.emit(node.stage.id);
        }
      }
      return;
    }
    if (this.selectedId() === node.id) {
      this.clearSelection();
    } else {
      this.selectNode(node.id);
    }
  }

  onEdgeClick(event: MouseEvent, edge: GraphEdge) {
    event.stopPropagation();
    if (this.dragged || this.pickerMode()) return;
    this.selectNode(edge.toNode);
  }

  nodeRole(id: string): 'selected' | 'upstream' | 'downstream' | 'dim' | 'normal' {
    if (this.pickerMode()) {
      const node = this.layout().nodeMap.get(id);
      const avail = this.availableStageIds();
      if (this.query().trim() && !this.matchSet().has(id)) return 'dim';
      if (node?.kind === 'stage' && node.stage) {
        if (avail && !avail.has(node.stage.id)) return 'dim';
        if (this.pinnedStageIds().has(node.stage.id)) return 'selected';
      }
      return 'normal';
    }
    const selected = this.selectedId();
    if (!selected) {
      if (this.query().trim() && !this.matchSet().has(id)) return 'dim';
      return 'normal';
    }
    if (id === selected) return 'selected';
    if (this.upstreamSet().has(id)) return 'upstream';
    if (this.downstreamSet().has(id)) return 'downstream';
    return 'dim';
  }

  edgeRole(edge: GraphEdge): 'upstream' | 'downstream' | 'dim' | 'normal' {
    const selected = this.selectedId();
    if (!selected) {
      if (this.query().trim()) {
        return this.matchSet().has(edge.fromNode) || this.matchSet().has(edge.toNode) ? 'normal' : 'dim';
      }
      return 'normal';
    }
    const up = this.upstreamSet();
    const down = this.downstreamSet();
    if ((up.has(edge.fromNode) || edge.fromNode === selected) && (up.has(edge.toNode) || edge.toNode === selected) && edge.fromNode !== selected) {
      return 'upstream';
    }
    if ((down.has(edge.toNode) || edge.toNode === selected) && (down.has(edge.fromNode) || edge.fromNode === selected) && edge.toNode !== selected) {
      return 'downstream';
    }
    return 'dim';
  }

  edgeMarker(edge: GraphEdge): string {
    if (this.hoveredEdgeId() === edge.id) return 'url(#arrow-hover)';
    const role = this.edgeRole(edge);
    if (role === 'upstream') return 'url(#arrow-up)';
    if (role === 'downstream') return 'url(#arrow-down)';
    return edge.kind === 'external' ? 'url(#arrow-ext)' : 'url(#arrow-flow)';
  }

  fitToView() {
    const el = this.viewport()?.nativeElement;
    if (!el) return;
    const rect = el.getBoundingClientRect();
    if (rect.width <= 0 || rect.height <= 0) return;
    const graph = this.layout();
    const scale = Math.min(1.15, Math.max(0.15, Math.min(rect.width / graph.width, rect.height / graph.height) * 0.94));
    this.zoom.set(scale);
    this.panX.set((rect.width - graph.width * scale) / 2);
    this.panY.set((rect.height - graph.height * scale) / 2);
  }

  setZoom(nextZoom: number) {
    const el = this.viewport()?.nativeElement;
    if (!el) {
      this.zoom.set(nextZoom);
      return;
    }
    const rect = el.getBoundingClientRect();
    this.zoomAt(nextZoom, rect.width / 2, rect.height / 2);
  }

  zoomBy(factor: number) {
    this.setZoom(this.zoom() * factor);
  }

  onWheel(event: WheelEvent) {
    event.preventDefault();
    const el = this.viewport()?.nativeElement;
    if (!el) return;
    const rect = el.getBoundingClientRect();
    const factor = event.deltaY < 0 ? 1.12 : 1 / 1.12;
    this.zoomAt(this.zoom() * factor, event.clientX - rect.left, event.clientY - rect.top);
  }

  private zoomAt(target: number, cx: number, cy: number) {
    const clamped = Math.min(2.5, Math.max(0.15, target));
    const current = this.zoom();
    if (clamped === current) return;
    const ratio = clamped / current;
    this.panX.set(cx - (cx - this.panX()) * ratio);
    this.panY.set(cy - (cy - this.panY()) * ratio);
    this.zoom.set(clamped);
  }

  onPointerDown(event: PointerEvent) {
    if (event.button !== 0) return;
    const target = event.target as Element | null;
    if (target?.closest('.dag-node, .dag-edge-group')) {
      this.dragged = false;
      return;
    }
    const el = this.viewport()?.nativeElement;
    el?.setPointerCapture(event.pointerId);
    this.dragging.set(true);
    this.dragged = false;
    this.dragStartX = event.clientX;
    this.dragStartY = event.clientY;
    this.panStartX = this.panX();
    this.panStartY = this.panY();
  }

  onPointerMove(event: PointerEvent) {
    if (!this.dragging()) return;
    const dx = event.clientX - this.dragStartX;
    const dy = event.clientY - this.dragStartY;
    if (Math.abs(dx) > 4 || Math.abs(dy) > 4) this.dragged = true;
    this.panX.set(this.panStartX + dx);
    this.panY.set(this.panStartY + dy);
  }

  onPointerUp(event: PointerEvent) {
    if (!this.dragging()) return;
    const el = this.viewport()?.nativeElement;
    if (el?.hasPointerCapture(event.pointerId)) el.releasePointerCapture(event.pointerId);
    this.dragging.set(false);
    if (!this.dragged && this.selectedId()) {
      this.clearSelection();
    }
  }

  headerPath(w: number, h: number, r: number): string {
    return `M 0 ${r} Q 0 0 ${r} 0 L ${w - r} 0 Q ${w} 0 ${w} ${r} L ${w} ${h} L 0 ${h} Z`;
  }

  portMaxChars(node: GraphNode, side: 'in' | 'out'): number {
    const usable = node.width - 28;
    const totalChars = Math.max(12, Math.floor(usable / 6.8));
    if (node.inputs.length === 0 || node.outputs.length === 0) return totalChars;
    const maxIn = node.inputs.reduce((m, p) => Math.max(m, p.name.length), 1);
    const maxOut = node.outputs.reduce((m, p) => Math.max(m, p.name.length), 1);
    const budget = totalChars - 3;
    if (maxIn + maxOut <= budget) return Math.max(maxIn, maxOut);
    const share = side === 'in' ? maxIn / (maxIn + maxOut) : maxOut / (maxIn + maxOut);
    return Math.max(8, Math.floor(budget * share));
  }

  trunc(text: string, max: number): string {
    return text.length <= max ? text : text.slice(0, Math.max(1, max - 1)) + '…';
  }
}
