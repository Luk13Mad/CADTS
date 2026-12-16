import { CompiledModel, CompiledStage, CompiledTransform, Plan, PortFanout } from './types';

export type NodeKind = 'external' | 'stage' | 'transform';

export interface GraphPort {
  name: string;
  detail: string;
  y: number;
}

export interface GraphNode {
  id: string;
  kind: NodeKind;
  label: string;
  subtitle: string;
  stepIndex?: number;
  layer: number;
  x: number;
  y: number;
  width: number;
  height: number;
  inputs: GraphPort[];
  outputs: GraphPort[];
  collapsed: boolean;
  totalInputs: number;
  totalOutputs: number;
  searchText: string;
  external?: PortFanout;
  stage?: CompiledStage;
  transform?: CompiledTransform;
}

export interface GraphEdge {
  id: string;
  fromNode: string;
  fromPort: string;
  toNode: string;
  toPort: string;
  label: string;
  kind: 'external' | 'flow';
  path: string;
  labelX: number;
  labelY: number;
}

export interface GraphLayout {
  nodes: GraphNode[];
  edges: GraphEdge[];
  nodeMap: Map<string, GraphNode>;
  upstream: Map<string, Set<string>>;
  downstream: Map<string, Set<string>>;
  width: number;
  height: number;
  stats: {
    externalInputs: number;
    stages: number;
    models: number;
    transforms: number;
    edges: number;
  };
}

const COMPACT_PORT_THRESHOLD = 6;
const PORT_ROW_HEIGHT = 20;
const LAYER_GAP = 104;
const NODE_GAP = 26;
const CANVAS_PAD = 48;

export function layoutPlan(plan: Plan, expandAllPorts: boolean, expandedNodes: ReadonlySet<string>): GraphLayout {
  const nodes: GraphNode[] = [];
  const nodeMap = new Map<string, GraphNode>();
  const rawEdges: {
    fromNode: string;
    fromPort: string;
    toNode: string;
    toPort: string;
    label: string;
    kind: 'external' | 'flow';
  }[] = [];

  const stageIds = new Set<string>();
  let stageCount = 0;
  let modelCount = 0;
  let transformCount = 0;

  // 1. Create stage and transform nodes from compiled topological steps.
  (plan.steps ?? []).forEach((step, idx) => {
    if (step.stage) {
      const stage = step.stage;
      stageCount++;
      const models = stage.models ?? [];
      modelCount += models.length;
      const stageId = `stage:${stage.id}`;
      stageIds.add(stage.id);

      const inputSet = new Map<string, string>();
      const outputSet = new Map<string, string>();
      for (const m of models) {
        for (const arg of m.arguments ?? []) {
          if (!inputSet.has(arg.port)) {
            inputSet.set(arg.port, `${m.id}.${arg.name}`);
          } else {
            inputSet.set(arg.port, `${inputSet.get(arg.port)}, ${m.id}.${arg.name}`);
          }
        }
        for (const res of m.results ?? []) {
          outputSet.set(res.port.port, `${m.id}.${res.name}`);
        }
      }

      const inputList = [...inputSet.entries()].map(([name, detail]) => ({ name, detail, y: 0 }));
      const outputList = [...outputSet.entries()].map(([name, detail]) => ({ name, detail, y: 0 }));
      const subtitle = summarizeModels(models);
      const searchParts = [
        stage.id,
        ...models.flatMap(m => [m.id, m.reference, m.version]),
        ...inputList.map(p => p.name),
        ...outputList.map(p => p.name),
      ];

      const node = makeNode({
        id: stageId,
        kind: 'stage',
        label: stage.id,
        subtitle,
        stepIndex: idx + 1,
        inputs: inputList,
        outputs: outputList,
        expandAllPorts,
        expandedNodes,
        searchText: searchParts.join(' ').toLowerCase(),
        stage,
      });
      nodes.push(node);
      nodeMap.set(node.id, node);
    } else if (step.transform) {
      const tr = step.transform;
      transformCount++;
      const trId = `transform:${tr.id}`;
      const inputList = (tr.arguments ?? []).map(arg => ({
        name: arg.name,
        detail: `${arg.port.stage}.${arg.port.port}`,
        y: 0,
      }));
      const outputList = (tr.results ?? []).map(res => ({
        name: res.name,
        detail: `${(res.targets ?? []).length} target${(res.targets ?? []).length === 1 ? '' : 's'}`,
        y: 0,
      }));
      const searchParts = [
        tr.id,
        tr.operation,
        tr.version,
        ...inputList.map(p => p.name),
        ...outputList.map(p => p.name),
      ];

      const node = makeNode({
        id: trId,
        kind: 'transform',
        label: tr.id,
        subtitle: `${tr.operation} · v${tr.version}`,
        stepIndex: idx + 1,
        inputs: inputList,
        outputs: outputList,
        expandAllPorts,
        expandedNodes,
        searchText: searchParts.join(' ').toLowerCase(),
        transform: tr,
      });
      nodes.push(node);
      nodeMap.set(node.id, node);

      for (const arg of tr.arguments ?? []) {
        if (stageIds.has(arg.port.stage)) {
          rawEdges.push({
            fromNode: `stage:${arg.port.stage}`,
            fromPort: arg.port.port,
            toNode: trId,
            toPort: arg.name,
            label: arg.port.port === arg.name ? arg.name : `${arg.port.port} → ${arg.name}`,
            kind: 'flow',
          });
        }
      }
      for (const res of tr.results ?? []) {
        for (const target of res.targets ?? []) {
          rawEdges.push({
            fromNode: trId,
            fromPort: res.name,
            toNode: `stage:${target.stage}`,
            toPort: target.port,
            label: res.name === target.port ? res.name : `${res.name} → ${target.port}`,
            kind: 'flow',
          });
        }
      }
    }
  });

  // 2. Create external input nodes and edges.
  const externalInputs = plan.externalInputs ?? [];
  for (const ext of externalInputs) {
    const extId = `ext:${ext.name}`;
    const targets = ext.targets ?? [];
    const node = makeNode({
      id: extId,
      kind: 'external',
      label: ext.name,
      subtitle: `${targets.length} input${targets.length === 1 ? '' : 's'}`,
      inputs: [],
      outputs: [{ name: ext.name, detail: 'external', y: 0 }],
      expandAllPorts: true,
      expandedNodes,
      searchText: [ext.name, ...targets.map(t => `${t.stage}.${t.port}`)].join(' ').toLowerCase(),
      external: ext,
    });
    nodes.push(node);
    nodeMap.set(node.id, node);

    for (const target of targets) {
      rawEdges.push({
        fromNode: extId,
        fromPort: ext.name,
        toNode: `stage:${target.stage}`,
        toPort: target.port,
        label: ext.name === target.port ? ext.name : `${ext.name} → ${target.port}`,
        kind: 'external',
      });
    }
  }

  // Filter any dangling edges defensively.
  const validEdges = rawEdges.filter(e => nodeMap.has(e.fromNode) && nodeMap.has(e.toNode));

  // Build adjacency maps.
  const outAdj = new Map<string, Set<string>>();
  const inAdj = new Map<string, Set<string>>();
  for (const node of nodes) {
    outAdj.set(node.id, new Set());
    inAdj.set(node.id, new Set());
  }
  for (const edge of validEdges) {
    outAdj.get(edge.fromNode)!.add(edge.toNode);
    inAdj.get(edge.toNode)!.add(edge.fromNode);
  }

  // 3. Assign topological layers (longest path from sources).
  // Process steps in compiled topological order first for stages & transforms.
  for (const step of plan.steps ?? []) {
    const id = step.stage ? `stage:${step.stage.id}` : step.transform ? `transform:${step.transform.id}` : '';
    const node = nodeMap.get(id);
    if (!node) continue;
    let maxParent = -1;
    for (const parentId of inAdj.get(id) ?? []) {
      const parent = nodeMap.get(parentId);
      if (parent && parent.kind !== 'external') {
        maxParent = Math.max(maxParent, parent.layer);
      }
    }
    // Start stages/transforms at layer 1 so external inputs can sit cleanly to their left.
    node.layer = maxParent < 0 ? 1 : maxParent + 1;
  }

  // Place each external input one column left of its earliest consuming stage so
  // late-stage settings (like wash_ph on polishing) don't stretch across the whole graph.
  for (const node of nodes) {
    if (node.kind !== 'external') continue;
    let minChild = Infinity;
    for (const childId of outAdj.get(node.id) ?? []) {
      const child = nodeMap.get(childId);
      if (child) minChild = Math.min(minChild, child.layer);
    }
    node.layer = Number.isFinite(minChild) ? Math.max(0, minChild - 1) : 0;
  }

  // Compact empty leading layers so layers start at 0.
  const minLayer = nodes.reduce((acc, n) => Math.min(acc, n.layer), nodes.length ? Infinity : 0);
  if (minLayer > 0 && Number.isFinite(minLayer)) {
    for (const n of nodes) n.layer -= minLayer;
  }

  // Group nodes by layer.
  const layersMap = new Map<number, GraphNode[]>();
  let maxLayer = 0;
  for (const node of nodes) {
    maxLayer = Math.max(maxLayer, node.layer);
    if (!layersMap.has(node.layer)) layersMap.set(node.layer, []);
    layersMap.get(node.layer)!.push(node);
  }

  // 4. Barycenter crossing minimization (2 forward/backward sweeps).
  const layers: GraphNode[][] = [];
  for (let l = 0; l <= maxLayer; l++) {
    const bucket = layersMap.get(l) ?? [];
    bucket.sort((a, b) => (a.stepIndex ?? 0) - (b.stepIndex ?? 0) || a.label.localeCompare(b.label));
    layers.push(bucket);
  }

  const orderIndex = new Map<string, number>();
  const refreshOrder = () => {
    for (const layer of layers) {
      layer.forEach((node, i) => orderIndex.set(node.id, i));
    }
  };
  refreshOrder();

  const barycenterSort = (layer: GraphNode[], neighbors: Map<string, Set<string>>) => {
    const score = new Map<string, number>();
    layer.forEach((node, i) => {
      const adj = [...(neighbors.get(node.id) ?? [])].filter(id => orderIndex.has(id));
      if (!adj.length) {
        score.set(node.id, i);
      } else {
        const avg = adj.reduce((sum, id) => sum + (orderIndex.get(id) ?? 0), 0) / adj.length;
        score.set(node.id, avg);
      }
    });
    layer.sort((a, b) => (score.get(a.id)! - score.get(b.id)!) || a.label.localeCompare(b.label));
  };

  for (let sweep = 0; sweep < 2; sweep++) {
    for (let l = 1; l < layers.length; l++) {
      barycenterSort(layers[l], inAdj);
      refreshOrder();
    }
    for (let l = layers.length - 2; l >= 0; l--) {
      barycenterSort(layers[l], outAdj);
      refreshOrder();
    }
  }

  // 5. Assign X and Y coordinates, vertically centering shorter layers.
  const layerWidths = layers.map(layer => layer.reduce((m, n) => Math.max(m, n.width), 0));
  const layerHeights = layers.map(layer =>
    layer.length === 0 ? 0 : layer.reduce((sum, n) => sum + n.height, 0) + (layer.length - 1) * NODE_GAP
  );
  const maxColHeight = layerHeights.reduce((m, h) => Math.max(m, h), 0);

  let cursorX = CANVAS_PAD;
  for (let l = 0; l < layers.length; l++) {
    const colW = layerWidths[l];
    let cursorY = CANVAS_PAD + Math.max(0, (maxColHeight - layerHeights[l]) / 2);
    for (const node of layers[l]) {
      // Center narrower nodes horizontally inside their column.
      node.x = cursorX + (colW - node.width) / 2;
      node.y = cursorY;
      cursorY += node.height + NODE_GAP;
    }
    if (layers[l].length > 0) {
      cursorX += colW + LAYER_GAP;
    }
  }

  const totalWidth = Math.max(420, cursorX - LAYER_GAP + CANVAS_PAD);
  const totalHeight = Math.max(260, maxColHeight + CANVAS_PAD * 2);

  // 6. Compute smooth cubic Bézier edge paths anchored to exact port coordinates.
  const edges: GraphEdge[] = validEdges.map((e, i) => {
    const src = nodeMap.get(e.fromNode)!;
    const dst = nodeMap.get(e.toNode)!;
    const x1 = src.x + src.width;
    const y1 = portY(src, 'out', e.fromPort);
    const x2 = dst.x;
    const y2 = portY(dst, 'in', e.toPort);
    const dx = Math.max(40, Math.abs(x2 - x1) * 0.48);
    const path = `M ${x1} ${y1} C ${x1 + dx} ${y1}, ${x2 - dx} ${y2}, ${x2} ${y2}`;
    return {
      id: `edge:${i}:${e.fromNode}:${e.fromPort}->${e.toNode}:${e.toPort}`,
      ...e,
      path,
      labelX: (x1 + x2) / 2,
      labelY: (y1 + y2) / 2 - 6,
    };
  });

  // 7. Precompute full upstream & downstream reachability for instant lineage highlighting.
  const upstream = new Map<string, Set<string>>();
  const downstream = new Map<string, Set<string>>();
  for (const node of nodes) {
    upstream.set(node.id, collectReachable(node.id, inAdj));
    downstream.set(node.id, collectReachable(node.id, outAdj));
  }

  return {
    nodes,
    edges,
    nodeMap,
    upstream,
    downstream,
    width: totalWidth,
    height: totalHeight,
    stats: {
      externalInputs: externalInputs.length,
      stages: stageCount,
      models: modelCount,
      transforms: transformCount,
      edges: edges.length,
    },
  };
}

function summarizeModels(models: CompiledModel[]): string {
  if (models.length === 0) return 'No models';
  if (models.length === 1) return `${models[0].reference} · v${models[0].version}`;
  return `${models.length} models · ${models[0].reference}…`;
}

function makeNode(opts: {
  id: string;
  kind: NodeKind;
  label: string;
  subtitle: string;
  stepIndex?: number;
  inputs: GraphPort[];
  outputs: GraphPort[];
  expandAllPorts: boolean;
  expandedNodes: ReadonlySet<string>;
  searchText: string;
  external?: PortFanout;
  stage?: CompiledStage;
  transform?: CompiledTransform;
}): GraphNode {
  const totalInputs = opts.inputs.length;
  const totalOutputs = opts.outputs.length;
  const maxPorts = Math.max(totalInputs, totalOutputs);
  const collapsed =
    opts.kind !== 'external' &&
    !opts.expandAllPorts &&
    !opts.expandedNodes.has(opts.id) &&
    maxPorts > COMPACT_PORT_THRESHOLD;

  if (opts.kind === 'external') {
    const width = Math.min(240, Math.max(150, opts.label.length * 8.2 + 44));
    const height = 46;
    const outputs = opts.outputs.map(p => ({ ...p, y: height / 2 }));
    return {
      id: opts.id,
      kind: opts.kind,
      label: opts.label,
      subtitle: opts.subtitle,
      layer: 0,
      x: 0,
      y: 0,
      width,
      height,
      inputs: [],
      outputs,
      collapsed: false,
      totalInputs: 0,
      totalOutputs: outputs.length,
      searchText: opts.searchText,
      external: opts.external,
    };
  }

  const headerHeight = 52;
  const visibleInputs = collapsed ? [] : opts.inputs;
  const visibleOutputs = collapsed ? [] : opts.outputs;
  const portRows = collapsed ? 1 : Math.max(visibleInputs.length, visibleOutputs.length);
  const bodyHeight = portRows > 0 ? portRows * PORT_ROW_HEIGHT + 12 : 8;
  const height = headerHeight + bodyHeight;

  const longestIn = visibleInputs.reduce((m, p) => Math.max(m, p.name.length), 0);
  const longestOut = visibleOutputs.reduce((m, p) => Math.max(m, p.name.length), 0);
  const titleChars = Math.max(opts.label.length + 5, opts.subtitle.length * 0.85);
  const portChars = longestIn + longestOut + (longestIn > 0 && longestOut > 0 ? 5 : 2);
  const baseWidth = opts.kind === 'transform' ? 210 : 230;
  const width = Math.min(420, Math.max(baseWidth, titleChars * 7.8 + 34, portChars * 7.1 + 48));

  const positionedInputs = visibleInputs.map((p, idx) => ({
    ...p,
    y: headerHeight + 14 + idx * PORT_ROW_HEIGHT,
  }));
  const positionedOutputs = visibleOutputs.map((p, idx) => ({
    ...p,
    y: headerHeight + 14 + idx * PORT_ROW_HEIGHT,
  }));

  return {
    id: opts.id,
    kind: opts.kind,
    label: opts.label,
    subtitle: opts.subtitle,
    stepIndex: opts.stepIndex,
    layer: 0,
    x: 0,
    y: 0,
    width,
    height,
    inputs: positionedInputs,
    outputs: positionedOutputs,
    collapsed,
    totalInputs,
    totalOutputs,
    searchText: opts.searchText,
    stage: opts.stage,
    transform: opts.transform,
  };
}

function portY(node: GraphNode, side: 'in' | 'out', name: string): number {
  const list = side === 'in' ? node.inputs : node.outputs;
  const match = list.find(p => p.name === name);
  if (match) return node.y + match.y;
  // When collapsed (or external), anchor cleanly at vertical midpoint of body.
  return node.y + (node.kind === 'external' ? node.height / 2 : 52 + (node.height - 52) / 2);
}

function collectReachable(start: string, adj: Map<string, Set<string>>): Set<string> {
  const visited = new Set<string>();
  const stack = [...(adj.get(start) ?? [])];
  while (stack.length) {
    const curr = stack.pop()!;
    if (visited.has(curr)) continue;
    visited.add(curr);
    for (const next of adj.get(curr) ?? []) {
      if (!visited.has(next)) stack.push(next);
    }
  }
  return visited;
}
