"""EscalAlert: read-only dashboard for the validated historical replay."""
import json
import os
from datetime import datetime, time, timedelta, timezone
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from pymongo import MongoClient
from pymongo.errors import PyMongoError

ROOT = Path(__file__).resolve().parent.parent
RESULTS = ROOT / 'results'
URI = os.getenv('ESCALALERT_MONGO_URI', 'mongodb://127.0.0.1:27018')
DB = 'escalalert'
COLLECTION = 'live_scored_windows'
RED = '#ef4444'
BLUE = '#60a5fa'
# GDELT Geo codes are FIPS-style, not ISO. Preserve project-specific labels.
LABELS = {'GZ': 'Gaza', 'WE': 'West Bank', 'IS': 'Israel', 'IR': 'Iran',
          'EN': 'Estonia', 'SA': 'Saudi Arabia', 'RS': 'Russia', 'FR': 'France',
          'UP': 'Ukraine', 'BA': 'Bahrain', 'SY': 'Syria', 'NI': 'Nigeria',
          'KE': 'Kenya', 'UK': 'United Kingdom', 'PK': 'Pakistan', 'BU': 'Bulgaria',
          'JA': 'Japan', 'LH': 'Lithuania', 'KN': 'North Korea', 'JO': 'Jordan',
          'BG': 'Bangladesh', 'JM': 'Jamaica', 'UY': 'Uruguay', 'GH': 'Ghana',
          'GM': 'Germany', 'SP': 'Spain', 'SN': 'Singapore', 'AS': 'Australia',
          'CE': 'Sri Lanka', 'US': 'United States', 'QA': 'Qatar', 'TI': 'Tajikistan',
          'IN': 'India', 'CH': 'China', 'EG': 'Egypt', 'TU': 'Turkey', 'CA': 'Canada'}
lookup = Path(__file__).with_name('region_lookup.tsv')
if lookup.is_file():
    try:
        for line in lookup.read_text(encoding='utf-8-sig').splitlines():
            parts = line.split('\t', 1)
            if len(parts) == 2 and len(parts[0]) == 2:
                LABELS.setdefault(parts[0], parts[1].strip())
    except (OSError, UnicodeError):
        pass

st.set_page_config(page_title='EscalAlert', page_icon='📡', layout='wide')
st.title('📡 EscalAlert')
st.caption('DASHBOARD V4  •  HISTORICAL REPLAY  •  READ-ONLY')
st.subheader('Conflict Escalation Monitoring System')
st.caption('Historical replay • Apache Kafka → Spark Structured Streaming / HLL++ → MongoDB • All times UTC')
st.info('Replay analysis, not a live news feed. Alerts identify unusually high conflict-event shares in reported data, not confirmed real-world escalation. Sliding windows overlap.')

@st.cache_resource
def get_client():
    return MongoClient(URI, serverSelectionTimeoutMS=5000, tz_aware=True)

# Keep metadata separate from the actual window retrieval. Only small aggregate
# results are returned here, not all scored-window documents.
@st.cache_data(ttl=15, show_spinner=False)
def load_metadata():
    db = get_client()[DB]
    db.client.admin.command('ping')
    rows = list(db[COLLECTION].aggregate([
        {'$match': {'normalized_region': {'$type': 'string'},
                    'window_start': {'$type': 'date'}, 'window_end': {'$type': 'date'}}},
        {'$group': {'_id': None, 'regions': {'$addToSet': '$normalized_region'},
                    'date_min': {'$min': '$window_start'}, 'date_max': {'$max': '$window_start'},
                    'periods': {'$addToSet': {'baseline_start': '$baseline_start',
                                             'baseline_end': '$baseline_end'}}}}
    ]))
    return (rows[0] if rows else None), db.raw_events.count_documents({})


def build_window_query(regions, dates, hours, finality='All', watermark=None):
    """UTC inclusive dates/hours, expressed as half-open BSON date ranges."""
    query = {}
    if len(regions) == 1:
        query['normalized_region'] = regions[0]
    elif regions:
        query['normalized_region'] = {'$in': list(regions)}
    start, end = dates
    lo, hi = hours
    def midnight(day):
        return datetime.combine(day, time.min, tzinfo=timezone.utc)
    if (lo, hi) == (0, 23):
        query['window_start'] = {'$gte': midnight(start), '$lt': midnight(end + timedelta(days=1))}
    else:
        ranges = []
        for offset in range((end - start).days + 1):
            day = midnight(start + timedelta(days=offset))
            ranges.append({'window_start': {'$gte': day + timedelta(hours=lo),
                                            '$lt': day + timedelta(hours=hi + 1)}})
        if len(ranges) == 1:
            query.update(ranges[0])
        else:
            query['$or'] = ranges
    if watermark is not None and finality in ('FINALIZED', 'PROVISIONAL'):
        query['window_end'] = {'$lte' if finality == 'FINALIZED' else '$gt': watermark}
    return query


WINDOW_COLUMNS = ['_id', 'normalized_region', 'window_start', 'window_end',
                  'total_events', 'conflict_events', 'current_conflict_share',
                  'mean_conflict_share', 'std_conflict_share', 'z_score',
                  'evaluation_status', 'is_alert', 'approx_domains',
                  'sample_windows', 'baseline_valid', 'baseline_start', 'baseline_end']


@st.cache_data(ttl=15, show_spinner=False)
def load_data(query):
    rows = list(get_client()[DB][COLLECTION].find(query))
    # MongoDB may omit nullable fields in some documents. Preserve the expected
    # columns even for a selection with no windows or no eligible Z-scores.
    data = pd.DataFrame(rows)
    if rows:
        essential = {'_id', 'normalized_region', 'window_start', 'window_end',
                     'total_events', 'conflict_events', 'current_conflict_share',
                     'evaluation_status', 'is_alert', 'approx_domains'}
        missing = essential.difference(data.columns)
        if missing:
            raise ValueError('Missing MongoDB fields: ' + ', '.join(sorted(missing)))
    data = data.reindex(columns=list(dict.fromkeys(WINDOW_COLUMNS + list(data.columns))))
    for name in ['window_start', 'window_end']:
        data[name] = pd.to_datetime(data[name], utc=True, errors='coerce')
    for name in ['z_score', 'current_conflict_share', 'mean_conflict_share', 'std_conflict_share']:
        data[name] = pd.to_numeric(data[name], errors='coerce')
    return data.dropna(subset=['window_start', 'window_end', 'normalized_region']).sort_values(['window_start', '_id'])


def explain_window_query(query):
    db = get_client()[DB]
    explanation = db.command('explain', {'find': COLLECTION, 'filter': query},
                             verbosity='executionStats')
    plan = explanation['queryPlanner']['winningPlan']
    stats = explanation['executionStats']
    def collect(node, key):
        if isinstance(node, dict):
            return ([node[key]] if key in node else []) + [v for child in node.values() for v in collect(child, key)]
        if isinstance(node, list):
            return [v for child in node for v in collect(child, key)]
        return []
    return {'stages': list(dict.fromkeys(collect(plan, 'stage'))),
            'indexes': list(dict.fromkeys(collect(plan, 'indexName'))),
            'nReturned': stats['nReturned'], 'totalDocsExamined': stats['totalDocsExamined'],
            'totalKeysExamined': stats['totalKeysExamined'],
            'executionTimeMillis': stats['executionTimeMillis']}


@st.cache_data(ttl=15, show_spinner=False)
def load_map_events():
    fields = {'_id': 0, 'event_id': 1, 'normalized_region': 1, 'latitude': 1,
              'longitude': 1, 'date_added': 1}
    return pd.DataFrame(list(get_client()[DB].raw_events.find(
        {'has_valid_geo': True, 'is_conflict': True}, fields)))


def make_map_data(alerts, events):
    """One representative observed coordinate per region, not per incident."""
    summary = alerts.groupby('normalized_region').agg(
        alert_windows=('_id', 'size'), max_z=('z_score', 'max')).reset_index()
    columns = ['normalized_region', 'latitude', 'longitude', 'supporting_records']
    if summary.empty or events.empty:
        return summary.merge(pd.DataFrame(columns=columns), on='normalized_region', how='left')
    events = events.copy()
    events['date_added'] = pd.to_datetime(events['date_added'], utc=True, errors='coerce')
    for name in ['latitude', 'longitude']:
        events[name] = pd.to_numeric(events[name], errors='coerce')
    events = events.dropna(subset=['event_id', 'normalized_region', 'date_added', 'latitude', 'longitude'])
    events = events.loc[events.latitude.between(-90, 90) & events.longitude.between(-180, 180)].copy()
    # Every record belongs to up to four 60-minute windows on a 15-minute grid.
    # Matching on region and start time preserves the active dashboard filters.
    if events.empty:
        return summary.merge(pd.DataFrame(columns=columns), on='normalized_region', how='left')
    anchor = events.date_added.dt.floor('15min')
    expanded = pd.concat([events.assign(window_start=anchor-pd.Timedelta(minutes=m))
                          for m in (0, 15, 30, 45)], ignore_index=True)
    # Normalize to the same datetime resolution across pandas versions.
    keys = alerts[['normalized_region', 'window_start']].drop_duplicates().copy()
    keys['window_start'] = keys.window_start.astype('datetime64[ns, UTC]')
    expanded['window_start'] = expanded.window_start.astype('datetime64[ns, UTC]')
    matched = expanded.merge(keys, on=['normalized_region', 'window_start'], how='inner')
    matched = matched.drop_duplicates(['normalized_region', 'event_id'])
    # Use a real coordinate pair rather than averaging potentially distant locations.
    pairs = matched.groupby(['normalized_region', 'latitude', 'longitude']).size().rename('pair_count').reset_index()
    pairs = pairs.sort_values(['normalized_region', 'pair_count', 'latitude', 'longitude'],
                              ascending=[True, False, True, True]).drop_duplicates('normalized_region')
    support = matched.groupby('normalized_region').size().rename('supporting_records').reset_index()
    coords = pairs.merge(support, on='normalized_region', how='left')[columns]
    return summary.merge(coords, on='normalized_region', how='left')


def load_progress():
    records = []
    for path in sorted((RESULTS / 'live_streaming_progress_json').glob('part-*')):
        if path.suffix == '.crc' or not path.is_file():
            continue
        for line in path.read_text(encoding='utf-8').splitlines():
            if line.strip():
                records.append(json.loads(line))
    return sorted(records, key=lambda p: p['batchId'])


def load_csv(folder):
    paths = sorted((RESULTS / folder).glob('part-*.csv'))
    if not paths:
        return pd.DataFrame()
    return pd.concat([pd.read_csv(p) for p in paths], ignore_index=True)


def region_label(code):
    return f'{LABELS[code]} ({code})' if code in LABELS else str(code)


def chart(fig):
    fig.update_layout(template='plotly_dark', paper_bgcolor='rgba(0,0,0,0)',
                      plot_bgcolor='rgba(0,0,0,0)', margin=dict(l=15, r=15, t=35, b=15))
    st.plotly_chart(fig)


def rate(n, d):
    return f'{100*n/d:.2f}%' if d else '—'

with st.sidebar:
    st.header('Monitoring controls')
    if st.button('Refresh from MongoDB'):
        st.cache_data.clear()
    st.caption('Read-only connection • local MongoDB')

try:
    metadata, raw_count = load_metadata()
except PyMongoError as exc:
    st.error(f'MongoDB connection failed: {exc}')
    st.stop()

if not metadata:
    st.warning(f'No windows with valid timestamps and region codes in {DB}.{COLLECTION}.')
    st.stop()

try:
    progress = load_progress()
    wm_value = progress[-1].get('eventTime', {}).get('watermark') if progress else None
    watermark = pd.to_datetime(wm_value, utc=True) if wm_value else None
except (OSError, ValueError, KeyError) as exc:
    st.warning(f'Could not read saved Spark progress: {exc}')
    watermark = None

if watermark is None or pd.isna(watermark):
    watermark = None

with st.sidebar:
    threshold = st.slider('Z-score threshold', 1.0, 4.5, 2.0, 0.1)
    st.caption('Threshold changes are for exploration only; MongoDB is not modified.')
    regions = sorted(metadata['regions'])
    selected_regions = st.multiselect('Region codes (empty = all)', regions, format_func=region_label)
    date_min = metadata['date_min'].date()
    date_max = metadata['date_max'].date()
    if date_min == date_max:
        st.caption(f'Window start date: {date_min}')
        dates = (date_min, date_max)
    else:
        dates = st.date_input('Window start date range', value=(date_min, date_max), min_value=date_min, max_value=date_max)
    hours = st.slider('Window start hour (UTC, inclusive)', 0, 23, (0,23))
    finality = st.selectbox('Window status', ['All','FINALIZED','PROVISIONAL']) if watermark is not None else 'All'
    st.caption('FINALIZED means window end ≤ last saved watermark, not verified conflict.')
    st.caption(f'Last watermark: {watermark}' if watermark is not None else 'Last watermark: unavailable')

if not isinstance(dates, (list, tuple)):
    dates = (dates, dates)
if len(dates) != 2:
    st.info('Choose both start and end dates.')
    st.stop()
if dates[0] > dates[1]:
    st.warning('Start date must not be after end date.')
    st.stop()
query = build_window_query(selected_regions, dates, hours, finality,
                           watermark.to_pydatetime() if watermark is not None else None)
try:
    data = load_data(query)
except (PyMongoError, ValueError) as exc:
    st.error(f'Window query failed: {exc}')
    st.stop()
if watermark is not None:
    data['window_status'] = 'PROVISIONAL'
    data.loc[data.window_end <= watermark, 'window_status'] = 'FINALIZED'
else:
    data['window_status'] = 'UNKNOWN'
view = data.copy()

with st.expander('MongoDB query diagnostics (optional)'):
    st.caption('The region, date, hour and finality filters are evaluated by MongoDB. The Z-score slider is applied locally to preserve sensitivity analysis.')
    st.code(json.dumps(query, default=str, indent=2), language='json')
    st.write(f'Window documents loaded for current selection: {len(view):,}')
    if st.checkbox('Run executionStats for current filter (separate read-only explain)'):
        try:
            stats = explain_window_query(query)
            st.json(stats)
            st.caption('Winning plan chosen by MongoDB; no index hint. The explain is a separate execution, not the measured time of the cached dashboard read. Broad queries may legitimately use COLLSCAN.')
        except PyMongoError as exc:
            st.warning(f'Query plan unavailable: {exc}')

eligible = view.loc[view.evaluation_status.eq('ELIGIBLE') & view.z_score.notna()].copy()
alerts = eligible.loc[eligible.z_score.ge(threshold)].copy()

st.caption(f'Dataset: {raw_count:,} raw event records (global, unfiltered). Window metrics below follow the filters.')
cols = st.columns(4)
for c, label, value in zip(cols, ['Scored windows','Eligible windows','Alert windows','Alert rate (eligible)'],
                           [f'{len(view):,}',f'{len(eligible):,}',f'{len(alerts):,}',rate(len(alerts),len(eligible))]):
    c.metric(label, value)

if view.empty:
    st.warning('No windows match the current filters.')

ov, geo, rg, al, perf, method, demo = st.tabs(['Overview', 'Alert map', 'Regional analysis', 'Alerts', 'Performance', 'Methodology', 'Live Pipeline'])
with ov:
    left, right = st.columns(2)
    with left:
        st.subheader('Top alert regions')
        counts = alerts.groupby('normalized_region').size().rename('alert_windows').reset_index().sort_values('alert_windows', ascending=False).head(15)
        if counts.empty:
            st.info('No alert windows at the selected threshold.')
        else:
            counts['region'] = counts.normalized_region.map(region_label)
            chart(px.bar(counts.sort_values('alert_windows'), x='alert_windows',y='region', orientation='h',
                         labels={'alert_windows':'Alert windows','region':'Region'}, color_discrete_sequence=[RED]))
    with right:
        st.subheader('Window evaluation')
        if not view.empty:
            status = view.evaluation_status.value_counts().rename_axis('status').reset_index(name='windows')
            chart(px.bar(status,x='status',y='windows',color_discrete_sequence=[BLUE], labels={'status':'Evaluation status','windows':'Windows'}))
    st.subheader('Alert sensitivity')
    sensitivity = pd.DataFrame({'threshold':[1.5,2.0,2.5,3.0], 'alert_windows':[int(eligible.z_score.ge(t).sum()) for t in [1.5,2.0,2.5,3.0]]})
    chart(px.bar(sensitivity,x='threshold',y='alert_windows',text='alert_windows',color_discrete_sequence=[RED],labels={'threshold':'Z-score threshold','alert_windows':'Alert windows'}))
    st.caption('Sensitivity counts use the selected filters; they do not measure detection accuracy.')
    st.subheader('Window finality')
    st.dataframe(view.groupby('window_status').size().rename('windows').reset_index(), hide_index=True)

with geo:
    st.subheader('Geographic distribution of alert windows')
    st.caption('One marker per alert region. Size = alert-window count; color = maximum eligible alert Z-score. Coordinates are the most frequent observed pair among distinct conflict records contributing to the selected alert windows. They are representative, not precise alert or incident locations.')
    if alerts.empty:
        st.info('No alert windows match the selected filters.')
    else:
        try:
            mapped = make_map_data(alerts, load_map_events())
        except (PyMongoError, ValueError, KeyError, TypeError) as exc:
            st.warning(f'Geographic data unavailable: {exc}')
            mapped = make_map_data(alerts, pd.DataFrame())
        mapped['region'] = mapped.normalized_region.map(region_label)
        valid = mapped.dropna(subset=['latitude','longitude']).copy()
        gc = st.columns(3)
        gc[0].metric('Alert regions', len(mapped))
        gc[1].metric('Mapped regions', len(valid))
        gc[2].metric('Unmapped alert windows', int(mapped.loc[mapped.latitude.isna() | mapped.longitude.isna(),'alert_windows'].sum()))
        if not valid.empty:
            fig = px.scatter_geo(valid, lat='latitude', lon='longitude', size='alert_windows', color='max_z',
                                 hover_name='region', hover_data={'supporting_records':True,'alert_windows':True,'max_z':':.4f','latitude':':.3f','longitude':':.3f'},
                                 color_continuous_scale='OrRd', size_max=40, projection='natural earth',
                                 labels={'max_z':'Max Z-score','alert_windows':'Alert windows','supporting_records':'Distinct contributing conflict records'})
            fig.update_geos(showland=True, landcolor='#273344', showocean=True, oceancolor='#101927',
                            showcountries=False, showcoastlines=True, coastlinecolor='#64748b', bgcolor='rgba(0,0,0,0)')
            fig.update_layout(height=520)
            chart(fig)
            st.caption('The basemap may require internet access. Region summaries remain available in the table below.')
        st.dataframe(mapped[['region','alert_windows','max_z','supporting_records','latitude','longitude']].sort_values('alert_windows',ascending=False), hide_index=True)
        st.caption('No border or territorial inference is made. Overlapping alert windows may share records; alert-window counts are not counts of incidents.')

with rg:
    st.subheader('Regional monitoring')
    available = sorted(view.normalized_region.unique().tolist())
    if not available:
        st.info('No regions match the filters.')
    else:
        code = st.selectbox('Region', available, index=available.index('GZ') if 'GZ' in available else 0, format_func=region_label)
        region = view.loc[view.normalized_region.eq(code)].copy()
        reg_alerts = alerts.loc[alerts.normalized_region.eq(code)]
        reg_eligible = eligible.loc[eligible.normalized_region.eq(code)]
        means = region.mean_conflict_share.dropna()
        deviations = region.std_conflict_share.dropna()
        rc = st.columns(4)
        rc[0].metric('Historical mean', f'{means.iloc[0]:.2f}%' if len(means) else '—')
        rc[1].metric('Historical SD', f'{deviations.iloc[0]:.2f} pp' if len(deviations) else '—')
        rc[2].metric('Alert windows', len(reg_alerts))
        rc[3].metric('Max eligible Z-score', f'{reg_eligible.z_score.max():.4f}' if len(reg_eligible) else '—')
        fig = go.Figure()
        fig.add_scatter(x=region.window_start,y=region.current_conflict_share,name='Current conflict share',line=dict(color=BLUE),mode='lines+markers')
        fig.add_scatter(x=region.window_start,y=region.mean_conflict_share,name='Historical mean',line=dict(dash='dash',color='#94a3b8'))
        fig.add_scatter(x=region.window_start,y=region.mean_conflict_share + threshold*region.std_conflict_share,name='Share equivalent to Z threshold',line=dict(dash='dot',color='#f59e0b'))
        fig.add_scatter(x=reg_alerts.window_start,y=reg_alerts.current_conflict_share,name='Alert',mode='markers',marker=dict(color=RED,size=9))
        fig.update_yaxes(title='Conflict share (%)')
        fig.update_xaxes(title='Window start (UTC)')
        chart(fig)
        fig2 = go.Figure()
        fig2.add_scatter(x=region.window_start,y=region.z_score,mode='lines+markers',name='Eligible Z-score',line=dict(color=BLUE))
        fig2.add_hline(y=threshold,line_dash='dash',line_color=RED,annotation_text='Selected threshold')
        fig2.update_xaxes(title='Window start (UTC)')
        fig2.update_yaxes(title='Z-score')
        chart(fig2)
        st.caption('The baseline is a 30-day regional reference; only eligible windows receive a Z-score.')
        if 'sample_windows' in region and region.sample_windows.notna().any():
            st.write(f'Historical eligible reference windows: {int(region.sample_windows.dropna().iloc[0]):,}')
        if 'baseline_valid' in region and region.baseline_valid.notna().any():
            st.write('Baseline validity: ' + ('Valid' if bool(region.baseline_valid.dropna().iloc[0]) else 'Invalid'))

with al:
    st.subheader('Detected alert windows')
    st.caption(f'Eligible windows with Z-score ≥ {threshold:.1f}; sorted by Z-score. A window is not a distinct incident.')
    export = alerts.sort_values('z_score',ascending=False)[['_id','normalized_region','window_start','window_end','total_events','conflict_events','current_conflict_share','mean_conflict_share','z_score','approx_domains','window_status']].copy()
    display = export.copy()
    for name in ['current_conflict_share','mean_conflict_share','z_score']:
        display[name] = display[name].round(4 if name=='z_score' else 2)
    display['region'] = display.normalized_region.map(region_label)
    display = display[['region','window_start','window_end','z_score','current_conflict_share','mean_conflict_share','total_events','conflict_events','approx_domains','window_status','_id']]
    st.dataframe(display,hide_index=True)
    st.download_button('Download alert windows CSV',export.to_csv(index=False).encode('utf-8'),file_name='escalalert_filtered_alerts.csv',mime='text/csv')
    st.caption('The exported values retain their original precision. Region codes follow the dataset, not ISO country codes.')

with perf:
    st.subheader('Saved Spark streaming experiment')
    st.caption('Global replay performance; independent of the dashboard filters.')
    try:
        batches = load_csv('live_streaming_performance')
    except (OSError, ValueError) as exc:
        st.warning(f'Performance data could not be read: {exc}')
        batches = pd.DataFrame()
    if batches.empty:
        st.info('Saved performance CSV not found in results/live_streaming_performance.')
    else:
        batches = batches.sort_values('batch_id')
        total_ms = batches.duration_ms.sum()
        count = batches.input_rows.sum()
        pc = st.columns(4)
        pc[0].metric('Input records',f'{count:,}')
        pc[1].metric('Trigger execution sum',f'{total_ms/1000:.2f} s')
        pc[2].metric('Effective throughput',f'{count*1000/total_ms:.2f}/s' if total_ms else '—')
        pc[3].metric('Peak state memory',f'{batches.state_memory_bytes.max()/1048576:.2f} MiB')
        pc2 = st.columns(3)
        pc2[0].metric('Micro-batches', len(batches))
        pc2[1].metric('Non-empty batches', int(batches.input_rows.gt(0).sum()))
        pc2[2].metric('Watermark drops', int(batches.watermark_drops.sum()))
        batches = batches.assign(duration_seconds=batches.duration_ms/1000, state_memory_mib=batches.state_memory_bytes/1048576)
        chart(px.bar(batches,x='batch_id',y='duration_seconds',labels={'batch_id':'Micro-batch','duration_seconds':'Trigger execution (s)'},color_discrete_sequence=[BLUE]))
        chart(px.line(batches,x='batch_id',y='state_memory_mib',markers=True,labels={'batch_id':'Micro-batch','state_memory_mib':'State store memory (MiB)'}))
        st.write(f"Watermark drops (state operator metric): {batches.watermark_drops.sum():,}")
        st.dataframe(batches,hide_index=True)
        st.caption('Trigger times include sink work; their sum is not independent wall-clock time. State memory is not total JVM memory. The slow batch is retained.')

    st.subheader('Controlled input-rate experiments')
    st.caption('Same 61,540 input records per run; one run per rate. E2E duration ends at completion of the last input-bearing micro-batch, not per-event latency or later state cleanup.')
    try:
        rates = load_csv('rate_benchmark_comparison')
        if rates.empty:
            st.info('Saved rate benchmark comparison not found.')
        else:
            rates = rates.sort_values('replay_speed').copy()
            rates['speed'] = rates.replay_speed.astype(str) + 'x'
            rates['peak_state_mib'] = rates.peak_state_memory_bytes / 1048576
            chart(px.bar(rates, x='speed', y=['actual_input_rate', 'e2e_throughput'],
                         barmode='group', labels={'speed':'Replay speed','value':'Events / second','variable':'Metric'}))
            chart(px.bar(rates, x='speed', y='drain_duration_s',
                         labels={'speed':'Replay speed','drain_duration_s':'Post-producer drain (s)'},
                         color_discrete_sequence=[BLUE]))
            st.dataframe(rates[['speed','actual_input_rate','e2e_throughput','e2e_duration_s',
                                'drain_duration_s','peak_state_mib','watermark_drops','scored_windows',
                                'alerts','new_minus_reference','reference_minus_new']], hide_index=True)
            st.caption('Identical settings, benchmark collections with only the default _id index; watermark and state metrics shown for nonempty batches. Single runs do not establish statistical significance or a maximum sustained capacity.')
    except (OSError, ValueError, KeyError) as exc:
        st.warning(f'Rate comparison unavailable: {exc}')

with method:
    st.subheader('System architecture and methodology')
    st.code('GDELT historical replay → Kafka → Spark Structured Streaming\n→ Sliding windows + HLL++ → Historical baseline join\n→ Z-score / foreachBatch → MongoDB → Streamlit', language=None)
    st.markdown('**Windowing:** 60-minute windows, sliding every 15 minutes; 30-minute watermark.  **HLL++:** relative standard deviation 0.05 for approximate distinct domains.')
    st.markdown('**Scoring:** minimum 10 current records, minimum 100 historical reference windows, valid baseline; default Z-score threshold 2.0.')
    st.latex(r'Z = \frac{p_{current}-\mu_{historical}}{\sigma_{historical}}')
    periods = pd.DataFrame(metadata.get('periods', []), columns=['baseline_start', 'baseline_end']).dropna().drop_duplicates()
    if not periods.empty:
        st.write('Historical reference period(s), UTC:')
        st.dataframe(periods, hide_index=True)
    try:
        validation = load_csv('live_alert_validation')
        if not validation.empty:
            st.write('Saved multi-batch validation (global experiment)')
            st.dataframe(validation, hide_index=True)
    except (OSError, ValueError) as exc:
        st.warning(f'Validation results unavailable: {exc}')
    st.markdown('**Limitations:** This is a bounded Kafka replay, not a continuously monitored news source. GDELT date_added is the time a record entered the dataset, not necessarily the time the event occurred. Overlapping windows are correlated. Alerts are statistical signals, not verified real-world incidents. No ground-truth accuracy is claimed.')
    st.caption('Geo code names use GDELT FIPS lookup conventions; unmapped or custom codes are preserved.')
    st.markdown('[GDELT geographic code lookup](https://www.gdeltproject.org/data/lookups/FIPS.country.txt)')

st.divider()
st.caption('EscalAlert • Academic big-data project • Time based on GDELT date_added, not actual event occurrence.')


with demo:
    from demo_monitor_repeatable import show_demo
    show_demo(get_client())

