export interface Port { stage: string; port: string }
export interface Batch { IDs: string[]; Columns: { Name: string; Unit?: string; Values: number[] }[] }
export interface ColumnRef { Table: string; Column: string; Unit?: string }
export interface Spec {
  version: string;
  stages: { id: string; inputs: string[]; outputs: string[]; models: { id: string; modelRef: string; inputs: Record<string, string>; outputs: Record<string, string> }[] }[];
  transforms: { id: string; operation: string }[];
  externalInputs: Record<string, Port[]>;
}
export interface Twin { ID: string; Name: string; Revision: number; Spec: Spec }
export interface DatasetSummary { ID: string; ProjectID: string; Name: string; TableNames: string[] }
export interface Dataset { ID: string; Name: string; Tables: Record<string, Batch> }
export interface Project { ID: string; Name: string; Role: 'owner' | 'creator' | 'consumer' }
export interface ProjectMember { UserID: string; Role: 'owner' | 'creator' | 'consumer' }
export interface Session { User: string; Projects: Project[]; Connections: string[] }
export interface Version { ID: string; TwinID: string; Revision: number; Targets: Port[]; Replicates: number; MeasuredInputs: number; Plan?: Plan }
export interface Distribution {
  Min: number;
  Max: number;
  Densities: number[];
}
export interface Prediction {
  IDs: string[];
  Outputs: { Port: Port; Unit: string; Values: number[] }[];
  Bounds: { Lower: number[]; Upper: number[]; Distributions?: Distribution[] }[] | null;
  Method: string;
  Level: number;
  Replicates: number;
}
export interface Job {
  ID: string; Kind: string; Status: string; Phase: string; Error: string; VersionID: string;
  Completed: number; Total: number; Result?: Prediction;
}
export interface Workspace {
  Project: Project;
  Twins: Twin[];
  Datasets: DatasetSummary[];
  Versions: Version[];
  Jobs: Job[];
  TotalJobs?: number;
  NextJobsCursor?: string;
  TotalVersions?: number;
  NextVersionsCursor?: string;
}
export interface InputSource {
  externalInput?: string;
  transform?: string;
  result?: string;
}
export interface ModelArgument {
  name: string;
  port: string;
  source: InputSource;
}
export interface PortBinding {
  name: string;
  port: Port;
}
export interface PortFanout {
  name: string;
  targets: Port[];
}
export interface CompiledModel {
  id: string;
  reference: string;
  version: string;
  arguments: ModelArgument[];
  results: PortBinding[];
}
export interface CompiledStage {
  id: string;
  models: CompiledModel[];
}
export interface CompiledTransform {
  id: string;
  operation: string;
  version: string;
  arguments: PortBinding[];
  results: PortFanout[];
}
export interface PlanStep {
  stage?: CompiledStage;
  transform?: CompiledTransform;
}
export interface Plan {
  formatVersion: string;
  specVersion: string;
  digest: string;
  externalInputs: PortFanout[];
  steps: PlanStep[];
}
export interface Alignment { Transform: string; Argument: string; Forwarded?: string[]; Evaluated?: string[]; Measured?: string[] }
export interface TrainingInput {
  DatasetID: string;
  ExternalInputs: Record<string, ColumnRef>;
  Mappings: { Binding: { Stage: string; Model: string }; BatchIDs: string[]; Responses: Record<string, ColumnRef>; Connection: string }[];
  Replicates: number;
  RootSeed: number;
}
export interface ExampleEntry { id: string; name: string; industry: string; summary: string; path: string }
export interface Example { Spec: Spec; Dataset: Omit<Dataset, 'ID'>; Training: TrainingInput; Scenarios: Batch[] }
