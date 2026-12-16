import { Component, DestroyRef, OnInit, computed, inject, signal } from '@angular/core';
import { bootstrapApplication } from '@angular/platform-browser';
import { FormsModule } from '@angular/forms';
import { Alignment, Batch, Dataset, Example, ExampleEntry, Job, Plan, Port, ProjectMember, Session, TrainingInput, Workspace } from './types';
import { readCSV } from './csv';
import { DagGraph } from './dag-graph';
import { PredictionChart } from './prediction-chart';

type Tab = 'Twin' | 'Training' | 'Prediction' | 'Jobs' | 'Members';
const tabs: Tab[] = ['Twin', 'Training', 'Prediction', 'Jobs', 'Members'];
const pretty = (value: unknown) => JSON.stringify(value, null, 2);
const numberFormat = new Intl.NumberFormat(undefined, {maximumSignificantDigits: 7});

@Component({
  selector: 'cadts-app',
  imports: [FormsModule, DagGraph, PredictionChart],
  templateUrl: './app.html'
})
class App implements OnInit {
  readonly tabs = tabs;
  readonly session = signal<Session | null>(null);
  readonly work = signal<Workspace | null>(null);
  readonly currentTab = signal<Tab>('Twin');
  readonly projectID = signal('');
  readonly twinID = signal('');
  readonly versionID = signal('');
  readonly datasetID = signal('');
  readonly job = signal<Job | null>(null);
  readonly preview = signal<Plan | null>(null);
  readonly alignment = signal<Alignment[] | null>(null);
  readonly message = signal('');
  readonly error = signal('');
  readonly busy = signal(false);
  readonly confirmingDelete = signal(false);
  readonly confirmingDeleteDataset = signal(false);
  readonly authRequired = signal(false);
  readonly targets = signal<Port[]>([]);
  readonly project = computed(() => this.work()?.Project);
  readonly canTrain = computed(() => ['owner', 'creator'].includes(this.work()?.Project.Role ?? ''));
  readonly isOwner = computed(() => this.work()?.Project.Role === 'owner');
  readonly visibleTabs = computed(() => tabs.filter(tab =>
    (tab !== 'Training' || this.canTrain()) && (tab !== 'Members' || this.isOwner())
  ));
  readonly creatingProject = signal(false);
  readonly members = signal<ProjectMember[]>([]);
  readonly twin = computed(() => this.work()?.Twins.find(twin => twin.ID === this.twinID()));
  readonly versions = computed(() => this.work()?.Versions.filter(version => version.TwinID === this.twinID()) ?? []);
  readonly version = computed(() => this.versions().find(version => version.ID === this.versionID()));
  readonly activeJobs = computed(() => this.work()?.Jobs.filter(job => this.active(job)).length ?? 0);
  readonly results = computed(() => this.job()?.Result);
  readonly resultPlan = computed(() => {
    const versionId = this.job()?.VersionID || this.versionID();
    return this.work()?.Versions.find(v => v.ID === versionId)?.Plan ?? null;
  });
  readonly showJob = computed(() => {
    const selected = this.job();
    if (!selected) return false;
    return this.currentTab() === 'Jobs' || (this.currentTab() === 'Prediction' && selected.Kind === 'predict');
  });
  readonly resultRows = computed(() => {
    const result = this.results();
    if (!result) return [];
    return result.Outputs.flatMap((output, j) => result.IDs.map((batch, i) => ({
      batch, output: `${output.Port.stage}.${output.Port.port}`, unit: output.Unit,
      mean: output.Values[i], lower: result.Bounds?.[j]?.Lower[i], upper: result.Bounds?.[j]?.Upper[i]
    })));
  });
  readonly example = signal<Example | null>(null);
  readonly examples = signal<ExampleEntry[]>([
    {
      id: 'filtration', name: 'Filtration and polishing', industry: 'Pharma (Starter)',
      summary: '2-stage membrane filtration and polishing chain with a concentration transform and partial cohort fallback.',
      path: '/example.json'
    }
  ]);
  readonly selectedExampleID = signal('filtration');
  readonly selectedExampleEntry = computed(() =>
    this.examples().find(item => item.id === this.selectedExampleID()) ?? this.examples()[0] ?? null
  );
  readonly tabDescriptions: Record<Tab, string> = {
    Twin: 'Define the process graph and how its model inputs and outputs connect.',
    Training: 'Bind observed outputs by batch ID, then fit a new version.',
    Prediction: 'Run scenarios against a saved version of this twin.',
    Jobs: 'Inspect work in progress and open completed predictions.',
    Members: 'Manage project roles for Owners, Creators, and Consumers.'
  };

  newProjectName = '';
  memberUserID = '';
  memberRole: ProjectMember['Role'] = 'creator';
  name = '';
  spec = '';
  datasetName = '';
  datasetTables = '{}';
  batchColumn = 'batch';
  scenarioBatchColumn = 'batch';
  mapping = pretty({ExternalInputs: {}, Mappings: [], Replicates: 100, RootSeed: 42});
  inputRows = pretty({IDs: ['scenario-1'], Columns: []});
  level = 0.9;
  predictionSeed = 42;
  private polling = false;
  private backgroundTick = 0;

  async ngOnInit() {
    void this.request<ExampleEntry[]>('/examples/index.json')
      .then(entries => {
        if (entries.length) {
          this.examples.set(entries);
          if (!entries.some(e => e.id === this.selectedExampleID())) {
            this.selectedExampleID.set(entries[0].id);
          }
        }
      })
      .catch(() => {});
    void this.request<Example>('/example.json').then(example => this.example.set(example)).catch(() => {});
    await this.act(async () => {
      try {
        const session = await this.request<Session>('/api/v1/session');
        this.authRequired.set(false);
        this.session.set(session);
        const segments = location.pathname.split('/');
        let requested = '';
        if (segments[1] === 'projects' && segments[2]) {
          try { requested = decodeURIComponent(segments[2]); } catch { requested = segments[2]; }
        }
        const project = session.Projects.find(item => item.ID === requested) ?? session.Projects[0];
        if (project) await this.openProject(project.ID);
      } catch (error) {
        if (error instanceof HttpError && error.status === 401) {
          this.authRequired.set(true);
          return;
        }
        throw error;
      }
    });
  }

  constructor() {
    const timer = window.setInterval(() => {
      if (this.polling || !this.projectID() || this.busy()) {
        return;
      }
      const selected = this.job();
      if (selected && this.active(selected)) {
        this.backgroundTick = 0;
        this.polling = true;
        void this.pollSelectedJob(selected)
          .catch(error => this.error.set(String(error.message ?? error)))
          .finally(() => { this.polling = false; });
        return;
      }
      if (!this.activeJobs()) {
        this.backgroundTick = 0;
        return;
      }
      this.backgroundTick++;
      if (this.backgroundTick < 3) return;
      this.backgroundTick = 0;
      this.polling = true;
      void this.refresh()
        .catch(error => this.error.set(String(error.message ?? error)))
        .finally(() => { this.polling = false; });
    }, 900);
    inject(DestroyRef).onDestroy(() => window.clearInterval(timer));
  }

  private async pollSelectedJob(selected: Job) {
    const project = this.projectID();
    const latest = await this.request<Job>(this.projectURL(`/jobs/${encodeURIComponent(selected.ID)}`));
    if (project !== this.projectID() || this.job()?.ID !== selected.ID) return;
    this.job.set(latest);
    this.work.update(current => {
      if (!current) return current;
      const jobs = current.Jobs.map(item => item.ID === latest.ID ? {
        ...item, Status: latest.Status, Phase: latest.Phase, Error: latest.Error,
        VersionID: latest.VersionID, Completed: latest.Completed, Total: latest.Total
      } : item);
      return {...current, Jobs: jobs};
    });
    if (!this.active(latest)) {
      await this.refresh();
    }
  }

  changeProject(id: string) {
    return this.act(() => this.openProject(id));
  }

  selectTab(tab: Tab) {
    this.currentTab.set(tab);
    if (tab === 'Members' && this.isOwner()) {
      void this.act(() => this.loadMembers());
    }
  }

  async createProject() {
    const name = this.newProjectName.trim();
    if (!name) return;
    await this.act(async () => {
      const created = await this.request<{ID: string}>('/api/v1/projects', 'POST', {Name: name});
      const session = await this.request<Session>('/api/v1/session');
      this.session.set(session);
      this.newProjectName = '';
      this.creatingProject.set(false);
      await this.openProject(created.ID);
      this.message.set(`Project "${name}" created.`);
    });
  }

  async loadMembers() {
    if (!this.isOwner()) {
      this.members.set([]);
      return;
    }
    const members = await this.request<ProjectMember[]>(this.projectURL('/members'));
    this.members.set(members);
  }

  async setMemberRole(userID: string, role: ProjectMember['Role'] | '') {
    const target = userID.trim();
    if (!target) return;
    await this.act(async () => {
      await this.request<void>(this.projectURL(`/members/${encodeURIComponent(target)}`), 'PUT', {Role: role});
      this.memberUserID = '';
      await this.loadMembers();
      this.message.set(role ? `Updated membership for ${target}.` : `Removed ${target} from project.`);
    });
  }

  async loadMoreJobs() {
    const cursor = this.work()?.NextJobsCursor;
    if (!cursor) return;
    await this.act(async () => {
      const next = await this.request<Workspace>(this.projectURL(`?jobsCursor=${encodeURIComponent(cursor)}`));
      this.work.update(current => {
        if (!current) return next;
        const seen = new Set(current.Jobs.map(item => item.ID));
        const appended = next.Jobs.filter(item => !seen.has(item.ID));
        return {
          ...current,
          Jobs: [...current.Jobs, ...appended],
          TotalJobs: next.TotalJobs ?? current.TotalJobs,
          NextJobsCursor: next.NextJobsCursor
        };
      });
    });
  }

  async loadMoreVersions() {
    const cursor = this.work()?.NextVersionsCursor;
    if (!cursor) return;
    await this.act(async () => {
      const next = await this.request<Workspace>(this.projectURL(`?versionsCursor=${encodeURIComponent(cursor)}`));
      this.work.update(current => {
        if (!current) return next;
        const seen = new Set(current.Versions.map(item => item.ID));
        const appended = next.Versions.filter(item => !seen.has(item.ID));
        return {
          ...current,
          Versions: [...current.Versions, ...appended],
          TotalVersions: next.TotalVersions ?? current.TotalVersions,
          NextVersionsCursor: next.NextVersionsCursor
        };
      });
    });
  }

  manualRefresh() {
    return this.act(() => this.refresh());
  }

  loadScenario(batch: Batch) {
    this.inputRows = pretty(batch);
  }

  inspectJob(id: string) {
    return this.act(() => this.openJob(id, true));
  }

  openVersion(id: string) {
    const version = this.work()?.Versions.find(item => item.ID === id);
    if (version && version.TwinID !== this.twinID()) this.selectTwin(version.TwinID);
    this.job.set(null);
    this.setVersion(id);
    this.currentTab.set('Prediction');
  }

  async openProject(id: string) {
    this.projectID.set(id);
    this.work.set(null);
    this.members.set([]);
    this.selectTwin('');
    this.selectDataset('');
    this.datasetName = '';
    this.datasetTables = '{}';
    this.mapping = pretty({ExternalInputs: {}, Mappings: [], Replicates: 100, RootSeed: 42});
    this.inputRows = pretty({IDs: ['scenario-1'], Columns: []});
    history.replaceState(null, '', `/projects/${encodeURIComponent(id)}`);
    await this.refresh();
    if (this.isOwner()) {
      await this.loadMembers();
    }
    this.selectTwin(this.work()?.Twins[0]?.ID ?? '');
    this.currentTab.set(this.canTrain() ? 'Twin' : 'Prediction');
  }

  async refresh() {
    const id = this.projectID();
    const url = this.projectURL();
    const work = await this.request<Workspace>(url);
    if (id !== this.projectID()) return;
    this.work.set(work);
    const selected = this.job();
    if (!selected) return;
    const status = work.Jobs.find(job => job.ID === selected.ID);
    if (status && (this.active(status) || this.active(selected) || selected.Status !== status.Status)) {
      await this.openJob(status.ID);
    }
  }

  selectTwin(id: string) {
    this.twinID.set(id);
    this.confirmingDelete.set(false);
    this.job.set(null);
    this.preview.set(null);
    this.alignment.set(null);
    this.name = this.twin()?.Name ?? '';
    this.spec = this.twin()?.Revision ? pretty(this.twin()?.Spec) : '';
    this.setVersion(this.versions()[0]?.ID ?? '');
  }

  setVersion(id: string) {
    this.versionID.set(id);
    const version = this.version();
    this.targets.set(version ? [...version.Targets] : []);
    this.level = (version?.Replicates ?? 0) >= 2 ? 0.9 : 0;
  }

  hasTarget(port: Port) {
    return this.targets().some(item => item.stage === port.stage && item.port === port.port);
  }

  toggleTarget(port: Port, selected: boolean) {
    const remaining = this.targets().filter(item => item.stage !== port.stage || item.port !== port.port);
    this.targets.set(selected ? [...remaining, port] : remaining);
  }

  async compile() {
    await this.act(async () => {
      this.preview.set(await this.request<Plan>(this.projectURL('/compile'), 'POST', JSON.parse(this.spec)));
      this.message.set('Process graph compiled.');
    });
  }

  async saveTwin() {
    await this.act(async () => {
      const path = this.twinID() ? `/twins/${encodeURIComponent(this.twinID())}` : '/twins';
      const twin = await this.request<{ID: string}>(this.projectURL(path), this.twinID() ? 'PUT' : 'POST', {
        Name: this.name, Spec: JSON.parse(this.spec), Revision: this.twin()?.Revision ?? 0
      });
      await this.refresh();
      this.selectTwin(twin.ID);
      this.message.set('Twin definition saved.');
    });
  }

  async deleteTwin() {
    const id = this.twinID();
    if (!id) return;
    await this.act(async () => {
      await this.request<void>(this.projectURL(`/twins/${encodeURIComponent(id)}`), 'DELETE');
      this.confirmingDelete.set(false);
      await this.refresh();
      this.selectTwin(this.work()?.Twins[0]?.ID ?? '');
      this.message.set('Twin deleted.');
    });
  }

  newTwin() {
    this.selectTwin('');
    this.currentTab.set('Twin');
  }

  async loadExample(id = this.selectedExampleID()) {
    await this.act(async () => {
      const entry = this.examples().find(item => item.id === id) ?? this.selectedExampleEntry();
      const path = entry?.path ?? '/example.json';
      const example = await this.request<Example>(path);
      this.example.set(example);
      this.newTwin();
      this.name = entry?.name ?? 'Filtration and polishing';
      this.spec = pretty(example.Spec);
      this.datasetName = example.Dataset.Name;
      this.datasetTables = pretty(example.Dataset.Tables);
      const mapping = structuredClone(example.Training);
      for (const item of mapping.Mappings) item.Connection = this.session()?.Connections[0] ?? 'reference';
      this.mapping = pretty(mapping);
      this.inputRows = pretty(example.Scenarios[0]);
      this.message.set(`Loaded "${this.name}". Save the twin, then import its dataset on the Training tab.`);
    });
  }

  async importCSV(event: Event) {
    const input = event.target as HTMLInputElement;
    const file = input.files?.[0];
    if (!file) return;
    await this.act(async () => {
      const tables = JSON.parse(this.datasetTables) as Record<string, Batch>;
      tables[file.name.replace(/\.csv$/i, '')] = readCSV(await file.text(), this.batchColumn);
      this.datasetTables = pretty(tables);
      if (!this.datasetName) this.datasetName = file.name.replace(/\.csv$/i, '');
      this.message.set('CSV added to the import. Save the dataset to use it for training.');
    });
    input.value = '';
  }

  async saveDataset() {
    await this.act(async () => {
      const dataset = await this.request<Dataset>(this.projectURL('/datasets'), 'POST', {
        Name: this.datasetName, Tables: JSON.parse(this.datasetTables)
      });
      await this.refresh();
      this.selectDataset(dataset.ID);
      this.message.set('Dataset snapshot saved.');
    });
  }

  selectDataset(id: string) {
    this.datasetID.set(id);
    this.confirmingDeleteDataset.set(false);
    this.alignment.set(null);
  }

  async deleteDataset() {
    const id = this.datasetID();
    if (!id) return;
    await this.act(async () => {
      await this.request<void>(this.projectURL(`/datasets/${encodeURIComponent(id)}`), 'DELETE');
      this.selectDataset('');
      await this.refresh();
      this.message.set('Dataset deleted.');
    });
  }

  async importScenarioCSV(event: Event) {
    const input = event.target as HTMLInputElement;
    const file = input.files?.[0];
    if (!file) return;
    await this.act(async () => {
      const batch = readCSV(await file.text(), this.scenarioBatchColumn);
      this.inputRows = pretty(batch);
      this.message.set('Scenario CSV loaded into the batch editor.');
    });
    input.value = '';
  }

  async draftMapping() {
    const twin = this.twin();
    const datasetID = this.datasetID();
    if (!twin || !datasetID) return;
    await this.act(async () => {
      const dataset = await this.request<Dataset>(this.projectURL(`/datasets/${encodeURIComponent(datasetID)}`));
      const tables = Object.entries(dataset.Tables);
      const refs = (name: string) => {
        const table = tables.find(([, candidate]) => candidate.Columns.some(column => column.Name === name));
        return {Table: table?.[0] ?? tables[0]?.[0] ?? '', Column: name};
      };
      const template: TrainingInput = {
        DatasetID: dataset.ID, RootSeed: 42, Replicates: 100,
        ExternalInputs: Object.fromEntries(Object.keys(twin.Spec.externalInputs ?? {}).map(name => [name, refs(name)])),
        Mappings: (twin.Spec.stages ?? []).flatMap(stage => (stage.models ?? []).map(binding => ({
          Binding: {Stage: stage.id, Model: binding.id},
          BatchIDs: (dataset.Tables[stage.id] ?? tables[0]?.[1])?.IDs ?? [],
          Responses: Object.fromEntries(Object.values(binding.outputs ?? {}).map(name => [name, refs(name)])),
          Connection: this.session()?.Connections[0] ?? 'reference'
        })))
      };
      this.mapping = pretty(template);
      this.alignment.set(null);
    });
  }

  async train(onlyPreview: boolean) {
    await this.act(async () => {
      const input: TrainingInput = JSON.parse(this.mapping);
      input.DatasetID = this.datasetID();
      const path = `/twins/${encodeURIComponent(this.twinID())}/${onlyPreview ? 'training-preview' : 'train'}`;
      if (onlyPreview) {
        this.alignment.set(await this.request<Alignment[]>(this.projectURL(path), 'POST', input));
      } else {
        this.job.set(await this.request<Job>(this.projectURL(path), 'POST', input));
        this.currentTab.set('Jobs');
        await this.refresh();
      }
    });
  }

  async predict() {
    await this.act(async () => {
      if (typeof this.level !== 'number' || !Number.isFinite(this.level) || this.level < 0 || this.level >= 1) {
        throw new Error('Interval level must be 0 or between 0 and 1.');
      }
      if (typeof this.predictionSeed !== 'number' || !Number.isInteger(this.predictionSeed) || this.predictionSeed < 0) {
        throw new Error('Prediction seed must be a non-negative integer.');
      }
      this.job.set(await this.request<Job>(this.projectURL(`/twins/${encodeURIComponent(this.twinID())}/predict`), 'POST', {
        VersionID: this.versionID(), Inputs: JSON.parse(this.inputRows), Targets: this.targets(),
        Level: this.level, Seed: this.predictionSeed
      }));
      await this.refresh();
    });
  }

  async openJob(id: string, show = false) {
    const project = this.projectID();
    const job = await this.request<Job>(this.projectURL(`/jobs/${encodeURIComponent(id)}`));
    if (project !== this.projectID()) return;
    this.job.set(job);
    if (show) this.currentTab.set('Jobs');
  }

  async jobAction(action: 'cancel' | 'reauthorize' | 'retry') {
    await this.act(async () => {
      const job = this.job();
      if (!job) return;
      this.job.set(await this.request<Job>(this.projectURL(`/jobs/${encodeURIComponent(job.ID)}/${action}`), 'POST'));
      await this.refresh();
    });
  }

  active(job: Job) {
    return job.Status === 'queued' || job.Status === 'running';
  }

  format(value: number | undefined) {
    return value === undefined ? '—' : numberFormat.format(value);
  }

  exportResult() {
    const csv = [
      'batch,output,unit,mean,lower,upper',
      ...this.resultRows().map(row =>
        [row.batch, row.output, row.unit, row.mean, row.lower, row.upper]
          .map(value => csvField(value)).join(','))
    ].join('\n');
    const url = URL.createObjectURL(new Blob([csv], {type: 'text/csv'}));
    const link = document.createElement('a');
    link.href = url;
    link.download = `cadts-prediction-${this.job()?.ID ?? 'results'}.csv`;
    link.click();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
  }

  async act(action: () => Promise<void>) {
    if (this.busy()) return;
    this.busy.set(true);
    this.error.set('');
    this.message.set('');
    try {
      await action();
    } catch (error) {
      this.error.set(error instanceof Error ? error.message : String(error));
    } finally {
      this.busy.set(false);
    }
  }

  hasHostedSession() {
    return readCookie('cadts_csrf') !== '';
  }

  async signOut() {
    await this.act(async () => {
      await this.request<void>('/auth/logout', 'POST');
      this.session.set(null);
      this.work.set(null);
      this.authRequired.set(true);
    });
  }

  private projectURL(path = '') {
    return `/api/v1/projects/${encodeURIComponent(this.projectID())}${path}`;
  }

  private async request<T>(path: string, method = 'GET', body?: unknown): Promise<T> {
    const headers: Record<string, string> = {};
    if (body !== undefined) {
      headers['Content-Type'] = 'application/json';
    }
    if (method !== 'GET' && method !== 'HEAD') {
      const csrf = readCookie('cadts_csrf');
      if (csrf) {
        headers['X-CSRF-Token'] = csrf;
      }
    }
    const response = await fetch(path, {
      method, headers,
      body: body === undefined ? undefined : JSON.stringify(body)
    });
    if (!response.ok) {
      const problem = await response.json().catch(() => null);
      throw new HttpError(response.status, problem?.error ?? `Request failed (HTTP ${response.status}).`);
    }
    if (response.status === 204) return undefined as T;
    return await response.json() as T;
  }
}

class HttpError extends Error {
  constructor(readonly status: number, message: string) {
    super(message);
  }
}

function readCookie(name: string): string {
  const prefix = name + '=';
  for (const part of document.cookie.split(';')) {
    const trimmed = part.trim();
    if (trimmed.startsWith(prefix)) {
      return decodeURIComponent(trimmed.slice(prefix.length));
    }
  }
  return '';
}

function csvField(value: string | number | undefined) {
  const field = String(value ?? '');
  const safe = typeof value === 'string' && /^[\s]*[=+@-]/.test(field) ? "'" + field : field;
  return '"' + safe.replaceAll('"', '""') + '"';
}

bootstrapApplication(App).catch(console.error);
