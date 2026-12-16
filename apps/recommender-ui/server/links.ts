// ---------------------------------------------------------------------------
// Workspace links for How it works: each step links to the Unity Catalog and workspace objects behind it, read
// from the workspace (Feature Engineering API, serving endpoints, UC model versions), so they follow this deploy.
// URL paths match the Databricks CLI's workspace URL patterns (libs/workspaceurls).
// ---------------------------------------------------------------------------

export interface Link { label: string; kind: string; url: string }
export interface StepLinks { batch: Link[]; streaming: Link[]; train: Link[]; serve: Link[]; observe: Link[] }

export interface LinkDeps {
  api: <T>(method: string, path: string) => Promise<T>; // app service principal, GET only
  host: string; // https://<workspace>
  catalog: string;
  schema: string;
  rankerEndpoint: string;
  featureEndpoint: string;
  monitorTable?: string; // catalog.schema.table with a data profile (Lakehouse Monitoring)
}

interface Feature {
  full_name: string;
  source?: { delta_table_source?: unknown; stream_source?: unknown; feature_view_source?: unknown };
  function?: { custom_udf?: { function_path?: string } };
}
interface Endpoint {
  config?: {
    served_entities?: { entity_name?: string; entity_version?: string }[];
    auto_capture_config?: { enabled?: boolean; catalog_name?: string; schema_name?: string; table_name_prefix?: string; state?: { payload_table?: { name?: string } } };
  };
  ai_gateway?: { inference_table_config?: { enabled?: boolean; catalog_name?: string; schema_name?: string; table_name_prefix?: string } };
}

const CACHE_MS = 5 * 60_000;
let cached: { at: number; links: StepLinks } | null = null;

const path3 = (name: string) => name.split('.').map(encodeURIComponent).join('/');
const short = (name: string) => name.split('.').pop() ?? name;

/** Links per How it works step. Each lookup is independent: one the service principal cannot read is left out. */
export async function stepLinks(d: LinkDeps): Promise<StepLinks> {
  if (cached && Date.now() - cached.at < CACHE_MS) return cached.links;
  const url = (p: string) => `${d.host}/${p}`;
  const out: StepLinks = { batch: [], streaming: [], train: [], serve: [], observe: [] };
  let payloadTable: string | null = null;
  const warn = (what: string) => (e: unknown) => console.warn(`[links] ${what}:`, String(e).slice(0, 200));

  await Promise.all([
    (async () => {
      const features: Feature[] = [];
      let token = '';
      do {
        const q = `catalog_name=${encodeURIComponent(d.catalog)}&schema_name=${encodeURIComponent(d.schema)}&page_size=50${token ? `&page_token=${encodeURIComponent(token)}` : ''}`;
        const r = await d.api<{ features?: Feature[]; next_page_token?: string }>('GET', `/api/2.0/feature-engineering/features?${q}`);
        features.push(...(r.features ?? []));
        token = r.next_page_token ?? '';
      } while (token);
      features.sort((a, b) => a.full_name.localeCompare(b.full_name));
      for (const f of features) {
        const link = { label: short(f.full_name), kind: 'Feature', url: url(`explore/data/features/${path3(f.full_name)}`) };
        if (f.source?.delta_table_source) out.batch.push(link);
        else if (f.source?.stream_source) out.streaming.push(link);
        const udf = f.function?.custom_udf?.function_path;
        if (udf) {
          out.serve.push({ ...link, kind: 'CustomUDF feature' });
          out.serve.push({ label: short(udf), kind: 'CustomUDF function', url: url(`explore/data/functions/${path3(udf)}`) });
        }
      }
    })().catch(warn('features')),

    (async () => {
      const ep = await d.api<Endpoint>('GET', `/api/2.0/serving-endpoints/${encodeURIComponent(d.featureEndpoint)}`);
      const spec = ep.config?.served_entities?.[0]?.entity_name;
      if (spec) out.serve.unshift({ label: short(spec), kind: 'FeatureSpec', url: url(`explore/data/functions/${path3(spec)}`) });
      out.serve.push({ label: d.featureEndpoint, kind: 'Feature Serving endpoint', url: url(`ml/endpoints/${encodeURIComponent(d.featureEndpoint)}`) });
    })().catch(warn('feature endpoint')),

    (async () => {
      const ep = await d.api<Endpoint>('GET', `/api/2.0/serving-endpoints/${encodeURIComponent(d.rankerEndpoint)}`);
      const endpointLink = { label: d.rankerEndpoint, kind: 'Model Serving endpoint', url: url(`ml/endpoints/${encodeURIComponent(d.rankerEndpoint)}`) };
      out.serve.push(endpointLink);
      out.observe.push(endpointLink);
      const it = ep.ai_gateway?.inference_table_config;
      const ac = ep.config?.auto_capture_config;
      const table = it?.enabled && it.catalog_name && it.schema_name && it.table_name_prefix
        ? `${it.catalog_name}.${it.schema_name}.${it.table_name_prefix}_payload`
        : ac?.enabled !== false && ac?.catalog_name && ac.schema_name
          ? `${ac.catalog_name}.${ac.schema_name}.${ac.state?.payload_table?.name ?? `${ac.table_name_prefix}_payload`}`
          : null;
      if (table) {
        payloadTable = table;
        out.observe.unshift({ label: short(table), kind: 'Inference table', url: url(`explore/data/${path3(table)}`) });
      }

      const model = ep.config?.served_entities?.[0];
      if (!model?.entity_name) return;
      const version = model.entity_version ? `/version/${encodeURIComponent(model.entity_version)}` : '';
      out.train.push({ label: `${short(model.entity_name)}${model.entity_version ? ` v${model.entity_version}` : ''}`, kind: 'Registered model', url: url(`explore/data/models/${path3(model.entity_name)}${version}`) });
      if (!model.entity_version) return;
      const mv = await d.api<{ run_id?: string }>('GET', `/api/2.1/unity-catalog/models/${encodeURIComponent(model.entity_name)}/versions/${encodeURIComponent(model.entity_version)}`);
      if (!mv.run_id) return;
      const run = await d.api<{ run?: { info?: { experiment_id?: string } } }>('GET', `/api/2.0/mlflow/runs/get?run_id=${encodeURIComponent(mv.run_id)}`);
      const exp = run.run?.info?.experiment_id;
      if (!exp) return;
      out.train.unshift(
        { label: short(model.entity_name), kind: 'MLflow experiment', url: url(`ml/experiments/${exp}`) },
        { label: mv.run_id.slice(0, 8), kind: 'Training run', url: url(`ml/experiments/${exp}/runs/${mv.run_id}`) },
      );
    })().catch(warn('ranker endpoint')),
  ]);

  // The lookups run in parallel, so fix the order: what the request reads, then where it is served.
  const SERVE_ORDER = ['FeatureSpec', 'CustomUDF feature', 'CustomUDF function', 'Feature Serving endpoint', 'Model Serving endpoint'];
  out.serve.sort((a, b) => SERVE_ORDER.indexOf(a.kind) - SERVE_ORDER.indexOf(b.kind));

  // Data profiling (Lakehouse Monitoring): the inference table's own profile, then the unpacked inference log's.
  const monitorLinks = async (table: string, name: string): Promise<Link[]> => {
    const m = await d.api<{ dashboard_id?: string; profile_metrics_table_name?: string; drift_metrics_table_name?: string }>(
      'GET', `/api/2.1/unity-catalog/tables/${encodeURIComponent(table)}/monitor`);
    const links: Link[] = [];
    if (m.dashboard_id) links.push({ label: name, kind: 'Monitoring dashboard', url: url(`dashboardsv3/${encodeURIComponent(m.dashboard_id)}/published`) });
    if (m.profile_metrics_table_name) links.push({ label: short(m.profile_metrics_table_name), kind: 'Profile metrics', url: url(`explore/data/${path3(m.profile_metrics_table_name)}`) });
    if (m.drift_metrics_table_name) links.push({ label: short(m.drift_metrics_table_name), kind: 'Drift metrics', url: url(`explore/data/${path3(m.drift_metrics_table_name)}`) });
    return links;
  };
  const monitored: Link[] = [];
  if (payloadTable) monitored.push(...await monitorLinks(payloadTable, 'Inference table monitor').catch((e) => { warn('payload monitor')(e); return []; }));
  if (d.monitorTable) {
    monitored.push({ label: short(d.monitorTable), kind: 'Inference log', url: url(`explore/data/${path3(d.monitorTable)}`) });
    monitored.push(...await monitorLinks(d.monitorTable, 'Inference log monitor').catch((e) => { warn('inference log monitor')(e); return []; }));
  }
  const at = out.observe.findIndex((l) => l.kind === 'Model Serving endpoint');
  out.observe.splice(at < 0 ? out.observe.length : at, 0, ...monitored);
  cached = { at: Date.now(), links: out };
  return out;
}
