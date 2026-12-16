import { describe, expect, it } from 'vitest';
import { stepLinks } from './links';

describe('How it works links', () => {
  it('links each step to the workspace objects behind it', async () => {
    const api = async <T,>(_m: string, path: string): Promise<T> => {
      if (path.startsWith('/api/2.0/feature-engineering/features')) return { features: [
        { full_name: 'c.s.cust_spend_90d', source: { delta_table_source: {} } },
        { full_name: 'c.s.cust_clicks_10m', source: { stream_source: {} } },
        { full_name: 'c.s.cust_spend_to_income', source: { feature_view_source: {} }, function: { custom_udf: { function_path: 'c.s.spend_to_income' } } },
        { full_name: 'c.s.offer_id', source: {} },
      ] } as T;
      if (path === '/api/2.0/serving-endpoints/fse') return { config: { served_entities: [{ entity_name: 'c.s.profile', entity_version: '' }] } } as T;
      if (path === '/api/2.0/serving-endpoints/ranker') return {
        config: { served_entities: [{ entity_name: 'c.s.ranker', entity_version: '8' }] },
        ai_gateway: { inference_table_config: { enabled: true, catalog_name: 'c', schema_name: 's', table_name_prefix: 'ranker' } },
      } as T;
      if (path === '/api/2.1/unity-catalog/tables/c.s.ranker_payload/monitor') return { dashboard_id: 'd0' } as T;
      if (path === '/api/2.1/unity-catalog/tables/c.s.log/monitor') return { dashboard_id: 'd1', profile_metrics_table_name: 'c.s.log_profile_metrics', drift_metrics_table_name: 'c.s.log_drift_metrics' } as T;
      if (path.startsWith('/api/2.1/unity-catalog/models/')) return { run_id: 'abcdef1234' } as T;
      if (path.startsWith('/api/2.0/mlflow/runs/get')) return { run: { info: { experiment_id: '42' } } } as T;
      throw new Error(`unexpected ${path}`);
    };
    const l = await stepLinks({ api, host: 'https://ws', catalog: 'c', schema: 's', rankerEndpoint: 'ranker', featureEndpoint: 'fse', monitorTable: 'c.s.log' });
    expect(l.batch.map((x) => x.url)).toEqual(['https://ws/explore/data/features/c/s/cust_spend_90d']);
    expect(l.streaming.map((x) => x.url)).toEqual(['https://ws/explore/data/features/c/s/cust_clicks_10m']);
    expect(l.serve.map((x) => x.kind)).toEqual(['FeatureSpec', 'CustomUDF feature', 'CustomUDF function', 'Feature Serving endpoint', 'Model Serving endpoint']);
    expect(l.serve[0].url).toBe('https://ws/explore/data/functions/c/s/profile');
    expect(l.train.map((x) => x.url)).toEqual([
      'https://ws/ml/experiments/42',
      'https://ws/ml/experiments/42/runs/abcdef1234',
      'https://ws/explore/data/models/c/s/ranker/version/8',
    ]);
    expect(l.observe.map((x) => x.url)).toEqual([
      'https://ws/explore/data/c/s/ranker_payload',
      'https://ws/dashboardsv3/d0/published',
      'https://ws/explore/data/c/s/log',
      'https://ws/dashboardsv3/d1/published',
      'https://ws/explore/data/c/s/log_profile_metrics',
      'https://ws/explore/data/c/s/log_drift_metrics',
      'https://ws/ml/endpoints/ranker',
    ]);
  });
});
