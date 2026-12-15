"""
Rwanda Jobs Multi-Page Dashboard — REDESIGNED UI
=================================================
Same data layer, callbacks and component IDs as before; brand-new visual
design system: Rwanda green + sun-yellow palette, imigongo-inspired chevron
motif, Bricolage Grotesque / DM Sans type pairing, mobile-first layout.

Run:  python multi_page_dashboard.py
Open: http://localhost:8050
Prod: gunicorn multi_page_dashboard:server
"""

import os
from quality import TYPES, reviewed, consolidate, category
import csv
from pathlib import Path
from datetime import datetime, timedelta
import pandas as pd
import plotly.graph_objects as go
import dash
from dash import dcc, html, Input, Output, State, dash_table, callback, ALL
from dash.exceptions import PreventUpdate
import json
import dash_bootstrap_components as dbc
from sqlalchemy import create_engine
from functools import lru_cache
import threading
import time

# ============================================================================
# DATA LAYER (unchanged)
# ============================================================================

DATABASE_URL = os.getenv('DATABASE_URL')

@lru_cache(maxsize=1)
def _get_engine():
    if not DATABASE_URL:
        raise RuntimeError("DATABASE_URL is not set on this service (Render > Environment).")
    url = DATABASE_URL
    if url.startswith("postgres://"):
        url = url.replace("postgres://", "postgresql://", 1)
    if url.startswith("postgresql://"):
        url = url.replace("postgresql://", "postgresql+psycopg2://", 1)
    return create_engine(
        url,
        pool_pre_ping=True,
        pool_size=1,        # free tier: 1 connection is enough
        max_overflow=0,     # no extra connections
        connect_args={"connect_timeout": 10},
    )

_data_cache = {"df": None, "ts": 0}
_cache_lock = threading.Lock()
CACHE_TTL = 60   # refresh every 1 minute

def get_jobs_data():
    """Cache all stored records. Only Find Jobs applies the availability filter."""
    with _cache_lock:
        if _data_cache["df"] is not None and (time.time() - _data_cache["ts"]) < CACHE_TTL:
            return _data_cache["df"]
    try:
        return _load_jobs_from_db()
    except Exception as exc:
        # Database unreachable (paused Supabase project, bad password, network):
        # serve the last good snapshot if we have one instead of blanking the site.
        with _cache_lock:
            stale = _data_cache["df"]
        if stale is not None:
            print(f"[WARN] DB fetch failed, serving stale cache: {exc}")
            return stale
        raise


def _load_jobs_from_db():
    engine = _get_engine()

    query = r"""
    SELECT
        id, title, company, source, sector, district, location_raw,
        employment_type, job_level, experience_years, education_level,
        posted_date, deadline, scraped_at, is_active, source_url, left(description, 1200) AS evidence,
        ARRAY(SELECT DISTINCT lower(m[1]) FROM regexp_matches(
            concat_ws(' ', title, description),
            '\m(python|sql|excel|power bi|tableau|java|javascript|stata|spss|quickbooks|autocad|gis|machine learning|data analysis|project management|financial reporting|monitoring and evaluation)\M',
            'gi') AS m) AS skills
    FROM jobs
    ORDER BY scraped_at DESC
    """

    with engine.connect() as conn:
        df = pd.read_sql(query, conn)

    df['source'] = df['source'].str.strip().str.lower()
    df = reviewed(df, {k:v['name'] for k,v in FEEDS.items() if v['kind']=='Employer'})
    df['scraped_at'] = pd.to_datetime(df["scraped_at"], utc=True).dt.tz_localize(None)

    # Midnight deadlines are really "end of that day"
    midnight_mask = (
        df['deadline'].notna() &
        (df['deadline'].dt.hour == 0) &
        (df['deadline'].dt.minute == 0) &
        (df['deadline'].dt.second == 0)
    )
    df.loc[midnight_mask, 'deadline'] = (
        df.loc[midnight_mask, 'deadline'] + pd.Timedelta(hours=23, minutes=59, seconds=59)
    )

    df['time_to_deadline'] = df['deadline'] - pd.Timestamp.now('Africa/Kigali').tz_localize(None)
    df['days_to_deadline'] = df['time_to_deadline'].dt.days

    with _cache_lock:
        _data_cache["df"] = df
        _data_cache["ts"] = time.time()

    return df


# Display names for the source keys stored in jobs.source
def read_registry(name):
    with (Path(__file__).parent / 'registry' / (name+'.csv')).open() as f:
        return list(csv.DictReader(f))


FEEDS = {r['key']:r for r in read_registry('feeds')}
SOURCE_LABELS = {
    **{key:feed['name'] for key,feed in FEEDS.items()},
    'jobinrwanda': 'JobInRwanda', 'newtimes': 'New Times Jobs', 'greatrwandajobs': 'Great Rwanda Jobs',
    'mucuruzi': 'Mucuruzi', 'mifotra': 'MIFOTRA', 'jobskazi': 'JobsKazi', 'unjobs': 'UN Jobs',
    'impactpool': 'ImpactPool', 'jobnziza': 'JobNziza', 'jobwebrwanda': 'JobWebRwanda',
}

# ============================================================================
# DESIGN TOKENS  (single source of truth for both CSS and Plotly)
# ============================================================================

INK        = "#12211A"   # green-black text
PAPER      = "#F6F5EF"   # warm paper background
CARD       = "#FFFFFF"
GREEN      = "#007E75"   # primary — Rwanda green
GREEN_DEEP = "#12324C"   # navbar / footer / display headings
GREEN_TINT = "#E4F0E9"
SUN        = "#EEAC38"   # accent — sun yellow (used sparingly)
SUN_TINT   = "#FBF1D3"
CLAY       = "#C43D2E"   # urgency red
CLAY_TINT  = "#FAE9E6"
MUTED      = "#5E6E64"
LINE       = "#E3E5DD"

# Categorical palette for charts
CHART_COLORS = [GREEN, SUN, "#249D99", CLAY, GREEN_DEEP, "#7FC29B", "#8C6D1F", MUTED]
GREEN_SCALE  = [[0, "#BFE3D0"], [0.5, "#249D99"], [1, GREEN_DEEP]]

app = dash.Dash(__name__, suppress_callback_exceptions=True,
    meta_tags=[{"name": "viewport", "content": "width=device-width, initial-scale=1"}])
app.title = "Rwanda Jobs Portal"
server = app.server  # Required for Gunicorn: gunicorn multi_page_dashboard:server

from alerts import register as register_alerts
def account_inbox(prefs, since):
    from notify_jobs import matches, fingerprint
    from urllib.parse import urlsplit
    jobs = visible_listings(get_jobs_data()).sort_values('scraped_at',ascending=False)
    items = []
    seen = set()
    for job in jobs.itertuples():
        if not matches(job,prefs):
            continue
        try:
            link = urlsplit(job.source_url or '')
            if link.scheme not in ('http','https') or not link.hostname:
                continue
        except ValueError:
            continue
        signature = fingerprint(job)
        if signature in seen:
            continue
        seen.add(signature)
        items.append(dict(title=job.title,company=job.company or 'Employer unspecified',
                          location=job.district or job.location_raw or 'Rwanda',url=job.source_url,
                          new=pd.to_datetime(job.scraped_at,utc=True)>=since,
                          deadline=job.deadline.strftime('%d %b %Y') if pd.notna(job.deadline) else ''))
    return dict(items=items,total=len(items),new=sum(int(item['new']) for item in items))


register_alerts(server,account_inbox)

navbar = html.Div([
    html.Div([
        html.A([
            html.Span(html.I(className="fas fa-briefcase"), className="brand-mark"),
            html.Span(["Rwanda", html.Span("Jobs", className="brand-accent"), ""])
        ], href="/", className="nav-brand"),
        html.Div([
            dcc.Link([html.I(className="fas fa-search"), " Find Jobs"],
                     href="/", className="nav-pill", id="nav-jobs"),
            dcc.Link([html.I(className="fas fa-chart-line"), " Market Insights"],
                     href="/insights", className="nav-pill", id="nav-insights"),
            dcc.Link([html.I(className="fas fa-signal"), " Sources"],
                     href="/sources", className="nav-pill", id="nav-sources"),
            dcc.Link([html.I(className="fas fa-history"), " Archive"],
                     href="/historical", className="nav-pill", id="nav-historical"),
            html.A([html.I(className="fas fa-bell"), " Job alerts"],href="/alerts",className="nav-pill"),
        ], className="nav-links"),
    ], className="top-navbar", id="navigation"),

])

app.layout = html.Div([
    dcc.Location(id='url', refresh=False),
    dcc.Store(id='cards-shown', data=12),
    navbar,
    html.Div(id='page-content'),
], style={"width": "100%", "minHeight": "100vh", "overflowX": "hidden"})


@callback(Output("navigation", "className"), Input("url", "pathname"))
def active_nav(pathname):
    page = {"/sources":"sources", "/insights": "insights", "/historical": "historical"}.get(pathname, "jobs")
    return "top-navbar on-" + page


def page_footer():
    return html.Div([
        html.Span("© 2026 Rwanda Jobs Portal · Umurimo mwiza utangirira hano.", className="footer-text"),
        html.Div([
            html.A("Built by Gabriel Ntwari", href="https://www.linkedin.com/in/gabriel-ntwari/",
                   target="_blank", className="footer-link"),
            html.A([html.I(className="fab fa-whatsapp me-1"), "WhatsApp"],
                   href="https://wa.me/250782765421", target="_blank", className="footer-link"),
            html.A([html.I(className="fab fa-github me-1"), "GitHub"],
                   href="https://github.com/gabrielntwari", target="_blank", className="footer-link"),
        ], className="footer-links"),
    ], className="page-footer")


# ============================================================================
# PAGE 1: JOB SEEKER PORTAL
# ============================================================================

def visible_listings(df):
    """Keep future deadlines and recent listings whose closing date is unknown."""
    today = pd.Timestamp.now("Africa/Kigali").tz_localize(None).normalize()
    added = df.scraped_at + pd.Timedelta(hours=2)
    published = df.posted_date.fillna(added) if "posted_date" in df else added
    recent = published.between(today - pd.Timedelta(days=29), today + pd.Timedelta(days=1), inclusive="left")
    available = df.days_to_deadline.ge(0) | (df.deadline.isna() & recent)
    return df.loc[df.is_active.eq(True) & available]


def collapse(df):
    return consolidate(df, {k for k,v in FEEDS.items() if v['kind']=='Employer'})


def source_options(counts):
    try:
        latest = latest_runs()
    except Exception as exc:
        # Keep browsing available if the monitoring query fails.
        print(f"Source status unavailable ({type(exc).__name__})")
        latest = {}
    keys = set(SOURCE_LABELS).union(counts)
    options = []
    for key in sorted(keys, key=lambda k: (not counts.get(k,0), SOURCE_LABELS.get(k,k).casefold())):
        run = latest.get(key,{})
        state = run.get('status')
        label = f"{SOURCE_LABELS.get(key,key)} ({counts.get(key,0)})"
        if state == 'failed':
            blocked = run.get('error_message') in ('HTTP 403','HTTP 401','robots policy')
            label += ' · Restricted' if blocked else ' · Check failed'
        elif state == 'running':
            label += ' · Checking'
        elif not state and not counts.get(key,0):
            label += ' · Unverified'
        options.append({'label':label,'value':key})
    return options


def create_job_seeker_page():
    df = get_jobs_data()
    active_df = visible_listings(df)
    total_jobs = len(active_df)
    jobs_by_source = active_df['source'].value_counts()
    active_df = collapse(active_df)
    n_sources = active_df['source'].nunique()

    three_days_ago = pd.Timestamp.now("UTC").tz_localize(None) - pd.Timedelta(days=3)
    new_jobs_count = len(active_df[active_df['scraped_at'] >= three_days_ago])

    expiring_soon_count = len(active_df[
        (active_df['time_to_deadline'] <= pd.Timedelta(hours=48)) & (active_df['days_to_deadline'] >= 0)])

    return html.Div([

        # ── HERO: headline + search + stat strip ──
        html.Div([
            html.H1("Jobs in Rwanda", className="hero-title"),
            # Search
            html.Div([
                html.I(className="fas fa-search"),
                dbc.Input(
                    id="search-input",
                    type="text",
                    debounce=True,
                    placeholder="Search by job title or company",
                ),
                dbc.Button([html.I(className="fas fa-search me-md-2"),
                            html.Span("Search", className="btn-text")],
                           id="search-btn-vis", title="Search jobs", className="search-btn"),
            ], className="search-hero"),

            # Stat strip
            html.Div([
                html.Div([
                    html.Span(f"{total_jobs:,}", className="stat-number"),
                    html.Span("listings", className="stat-label"),
                ], className="stat-item"),
                html.Div([
                    html.Span(f"{new_jobs_count}", className="stat-number stat-sun"),
                    html.Span("added in 3 days", className="stat-label"),
                ], className="stat-item"),
                html.Div([
                    html.Span(f"{expiring_soon_count}", className="stat-number stat-clay"),
                    html.Span("closing in 48 h", className="stat-label"),
                ], className="stat-item"),
                html.Div([
                    html.Span(str(n_sources), className="stat-number"),
                    html.Span("sources with listings", className="stat-label"),
                ], className="stat-item"),
            ], className="stat-strip"),
        ], className="hero"),

        # ── FILTER ROW ──
        html.Div([
            html.Span([html.I(className="fas fa-sliders"), " Filters"], className="filter-label"),
            html.Div([
                dcc.Dropdown(id='type-dropdown',
                    options=[{'label':'All types','value':'all'}] +
                            [{'label':v,'value':v} for v in TYPES],
                    value='all',clearable=False)
            ]),
            html.Div([
                dcc.Dropdown(id='sector-dropdown',
                    options=[{'label': 'All sectors', 'value': 'all'}] +
                            [{'label': SECTOR_LABELS.get(s, s), 'value': s} for s in sorted(active_df.sector.dropna().unique()) if s and s != 'EMPTY'],
                    value='all', clearable=False),
            ]),
            html.Div([
                dcc.Dropdown(id='district-dropdown',
                    options=[{'label': 'All locations', 'value': 'all'},
                             {'label':'Rwanda listings','value':'_local'},
                             {'label':'Remote worldwide or EMEA','value':'_global'}] +
                            [{'label': d, 'value': d} for d in sorted(active_df.district.dropna().unique()) if d and d != 'EMPTY'],
                    value='all', clearable=False),
            ]),
            html.Div([
                dcc.Dropdown(id='source-dropdown',
                    options=[{'label': 'All sources', 'value': 'all'},
                             {'label':'Direct employers','value':'_employers'},
                             {'label':'Job portals','value':'_portals'}] +
                            source_options(jobs_by_source.to_dict()),
                    optionHeight=66,
                    value='all', clearable=False),
            ]),
            html.Div([
                dcc.Dropdown(id='deadline-dropdown',
                    options=[
                        {'label': 'Any deadline', 'value': 'all'},
                        {'label': 'Deadline listed', 'value': 'dated'},
                        {'label': 'No deadline listed', 'value': 'unknown'},
                        {'label': 'Within 2 days', 'value': '2'},
                        {'label': 'Within 7 days', 'value': '7'},
                        {'label': 'Within 30 days', 'value': '30'},
                    ],
                    value='all', clearable=False),
            ]),
            html.Div([
                dcc.Dropdown(id='sort-dropdown',
                    options=[
                        {'label': 'Sort: closing soon', 'value': 'deadline'},
                        {'label': 'Sort: newest first', 'value': 'newest'},
                    ],
                    value='deadline', clearable=False),
            ]),
            dbc.Button([html.I(className="fas fa-rotate-left me-1"), " Reset"],
                       id="reset-btn", n_clicks=0),
        ], className="filter-row"),

        # ── MAIN SPLIT: results + sidebar ──
        html.Div([
            # RESULTS
            html.Div([
                html.Div([html.H2("Opportunities"), html.Div(id="results-count", role="status")], className="list-head"),
                dcc.Loading(html.Div(id="job-cards-container"),
                            type="circle", color=GREEN, delay_show=250),
                html.Div([
                    dbc.Button([
                        html.I(className="fas fa-chevron-down me-2"),
                        html.Span(id="load-more-label", children="Show more listings")
                    ], id="load-more-btn", n_clicks=0, className="load-more-btn")
                ], id="load-more-container"),
            ], className="results-col"),

            # SIDEBAR
            html.Div([
                html.Div([
                    html.H3("Quick filters"),
                    html.Details([
                        html.Summary("Source coverage"),
                        html.P("Counts include listings with upcoming deadlines and recent listings without a deadline. For undated jobs, check the original posting before applying."),
                        *[html.Div([html.Span(label), html.Strong(str(jobs_by_source.get(key, 0)))],
                                   className="rank-label") for key, label in SOURCE_LABELS.items() if key in jobs_by_source],
                        dcc.Link("See all configured sources",href="/sources"),
                    ], className="coverage"),
                    html.P("Location", className="sidebar-section-title"),
                    dcc.Checklist(
                        id='quick-location-filter',
                        options=[
                            {'label': ' Kigali', 'value': 'Kigali'},
                            {'label': ' Huye', 'value': 'Huye'},
                            {'label': ' Musanze', 'value': 'Musanze'},
                            {'label': ' Rubavu', 'value': 'Rubavu'},
                        ],
                        value=[],
                        inputStyle={'marginRight': '8px', 'accentColor': GREEN}
                    ),
                    html.P("Sector", className="sidebar-section-title"),
                    dcc.Checklist(
                        id='quick-sector-filter',
                        options=[
                            {'label': ' IT & Tech', 'value': 'IT'},
                            {'label': ' Healthcare', 'value': 'Healthcare'},
                            {'label': ' Education', 'value': 'Education'},
                            {'label': ' Finance', 'value': 'Finance'},
                        ],
                        value=[],
                        inputStyle={'marginRight': '8px', 'accentColor': GREEN}
                    ),
                    html.P("Quick searches", className="sidebar-section-title"),
                    html.Div([
                        html.Button(term, className="trend-badge", n_clicks=0,
                                  id={'type': 'trend-badge', 'term': term})
                        for term in ["Manager", "Developer", "Officer", "Nurse", "Driver"]
                    ]),
                ], className="sidebar-panel"),

                html.Div([
                    html.P("Get in touch", className="contact-title"),
                    html.Div([
                        html.A(html.I(className="fab fa-whatsapp"),
                               href="https://wa.me/250782765421", target="_blank",
                               className="contact-icon", title="WhatsApp"),
                        html.A(html.I(className="fas fa-envelope"),
                               href="mailto:ntwaridigabia@gmail.com",
                               className="contact-icon", title="Email"),
                        html.A(html.I(className="fab fa-linkedin-in"),
                               href="https://www.linkedin.com/in/gabriel-ntwari/", target="_blank",
                               className="contact-icon", title="LinkedIn"),
                        html.A(html.I(className="fab fa-x-twitter"),
                               href="https://x.com/ntwari_gabriel", target="_blank",
                               className="contact-icon", title="Twitter/X"),
                    ], className="contact-icons"),
                ], className="contact-card"),
            ], className="side-col"),
        ], className="main-split"),

        page_footer(),
    ], className="page-wrap")

# ============================================================================
# CALLBACKS (same IDs and logic as before)
# ============================================================================

@callback(
    Output("cards-shown", "data"),
    Input("load-more-btn", "n_clicks"),
    State("cards-shown", "data"),
    prevent_initial_call=True
)
def load_more(n_clicks, current_shown):
    if n_clicks:
        return current_shown + 12
    return current_shown


@callback(
    Output("cards-shown", "data", allow_duplicate=True),
    [Input("search-input", "value"),
     Input("sector-dropdown", "value"),
     Input("district-dropdown", "value"),
     Input("source-dropdown", "value"),
     Input("deadline-dropdown", "value"),
     Input("sort-dropdown", "value"),
     Input("reset-btn", "n_clicks"),
     Input("search-btn-vis", "n_clicks"),
     Input("quick-location-filter", "value"),
     Input("quick-sector-filter", "value"), Input("type-dropdown", "value")],
    prevent_initial_call=True
)
def reset_cards_on_filter(*args):
    return 12


@callback(
    Output("search-input", "value"),
    Input({'type': 'trend-badge', 'term': ALL}, 'n_clicks'),
    prevent_initial_call=True
)
def trend_to_search(clicks):
    ctx = dash.callback_context
    if not ctx.triggered or not any(c for c in clicks if c):
        raise PreventUpdate
    triggered_id = json.loads(ctx.triggered[0]['prop_id'].rsplit('.', 1)[0])
    return triggered_id['term']


@callback(
    Output("search-input", "value", allow_duplicate=True),
    *[Output(name + "-dropdown", "value") for name in ("sector", "district", "source", "deadline", "sort")],
    Output("quick-location-filter", "value"), Output("quick-sector-filter", "value"),
    Output("type-dropdown", "value"),
    Input("reset-btn", "n_clicks"), prevent_initial_call=True)
def clear_filters(clicks):
    if not clicks:
        raise PreventUpdate
    return "", "all", "all", "all", "all", "deadline", [], [], "all"


def _deadline_presentation(job):
    """Return (chip_component, deadline_text) for a job row."""
    if pd.notna(job['time_to_deadline']):
        total_seconds = job['time_to_deadline'].total_seconds()
        if total_seconds < 0:
            return None, None  # expired — caller skips
        if total_seconds < 3600:
            minutes = int(total_seconds / 60)
            chip = html.Span([html.I(className="fas fa-circle me-1", style={'fontSize': '0.5rem'}),
                              f"Closes in {minutes} min"], className="deadline-chip chip-urgent pulse")
            text = f"Deadline: {job['deadline'].strftime('%b %d, %Y %I:%M %p')}"
        elif total_seconds < 86400:
            hours = int(total_seconds / 3600)
            minutes = int((total_seconds % 3600) / 60)
            chip = html.Span([html.I(className="fas fa-circle me-1", style={'fontSize': '0.5rem'}),
                              f"Closes in {hours}h {minutes}m"], className="deadline-chip chip-urgent")
            text = f"Deadline: {job['deadline'].strftime('%b %d, %Y %I:%M %p')}"
        elif job['days_to_deadline'] <= 2:
            hours = int((total_seconds % 86400) / 3600)
            chip = html.Span([html.I(className="fas fa-circle me-1", style={'fontSize': '0.5rem'}),
                              f"Closes in {int(job['days_to_deadline'])}d {hours}h"],
                             className="deadline-chip chip-urgent")
            text = f"Deadline: {job['deadline'].strftime('%b %d, %Y')}"
        elif job['days_to_deadline'] <= 7:
            chip = html.Span([html.I(className="far fa-clock me-1"),
                              f"{int(job['days_to_deadline'])} days left"],
                             className="deadline-chip chip-warning")
            text = f"Deadline: {job['deadline'].strftime('%b %d, %Y')}"
        else:
            chip = html.Span([html.I(className="far fa-calendar-check me-1"),
                              f"{int(job['days_to_deadline'])} days left"],
                             className="deadline-chip chip-ok")
            text = f"Deadline: {job['deadline'].strftime('%b %d, %Y')}"
        return chip, text
    chip = html.Span("No deadline listed", className="deadline-chip chip-none")
    return chip, "Check availability at source"


SECTOR_LABELS = {"HR": "Human resources", "IT": "Information technology",
                 "NGO": "Non-governmental organizations"}


def _job_badges(job):
    """Location / sector / source pills — skip anything empty instead of showing blank chips."""
    def has(v):
        return pd.notna(v) and str(v).strip() != '' and str(v).strip().upper() != 'EMPTY'
    badges = [html.Span(job.get("category","Other / review"), className="job-badge kind-tag")]
    district = job['district'] if has(job['district']) else 'Rwanda'
    if job.get('location_raw') in ('Remote · Worldwide','Remote · EMEA','Remote · Rwanda eligible'):
        district = job['location_raw']
    badges.append(html.Span([html.I(className="fas fa-map-marker-alt"), district],
                            className="job-badge badge-location"))
    if has(job['sector']):
        badges.append(html.Span([html.I(className="fas fa-tag"), SECTOR_LABELS.get(job['sector'], job['sector'])],
                                className="job-badge badge-sector"))
    if has(job['source']):
        badges.append(html.Span(SOURCE_LABELS.get(job['source'], job['source']), className="job-badge badge-source"))
    return badges


@callback(
    [Output("job-cards-container", "children"),
     Output("results-count", "children"),
     Output("load-more-container", "style"),
     Output("load-more-label", "children")],
    [Input("search-input", "value"),
     Input("sector-dropdown", "value"),
     Input("district-dropdown", "value"),
     Input("source-dropdown", "value"),
     Input("deadline-dropdown", "value"),
     Input("sort-dropdown", "value"),
     Input("reset-btn", "n_clicks"),
     Input("search-btn-vis", "n_clicks"),
     Input("quick-location-filter", "value"),
     Input("quick-sector-filter", "value"),
     Input("cards-shown", "data"), Input("type-dropdown", "value")]
)
def update_job_cards(search, sector, district, source, deadline, sort_by, reset_clicks, search_clicks, quick_locations, quick_sectors, cards_shown, listing_type="all"):
    if cards_shown is None:
        cards_shown = 12
    df = get_jobs_data()

    filtered_df = visible_listings(df)

    if listing_type != "all":
        filtered_df = filtered_df[filtered_df.category == listing_type]
    if search:
        mask = (filtered_df['title'].str.contains(search, case=False, na=False, regex=False) |
                filtered_df['company'].str.contains(search, case=False, na=False, regex=False))
        filtered_df = filtered_df[mask]

    if sector != 'all':
        filtered_df = filtered_df[filtered_df['sector'] == sector]

    if district in ('_local','_global'):
        global_remote = filtered_df.location_raw.isin(['Remote · Worldwide','Remote · EMEA'])
        filtered_df = filtered_df[global_remote if district=='_global' else ~global_remote]
    elif district != 'all':
        filtered_df = filtered_df[filtered_df['district'] == district]

    if source in ('_employers','_portals'):
        direct = filtered_df.source.isin([k for k,v in FEEDS.items() if v['kind']=='Employer'])
        filtered_df = filtered_df[direct if source=='_employers' else ~direct]
    elif source != 'all':
        filtered_df = filtered_df[filtered_df['source'] == source]

    if deadline == "unknown":
        filtered_df = filtered_df[filtered_df.deadline.isna()]
    elif deadline == "dated":
        filtered_df = filtered_df[filtered_df.deadline.notna()]
    elif deadline != 'all':
        days = int(deadline)
        filtered_df = filtered_df[filtered_df['time_to_deadline'] <= pd.Timedelta(days=days)]

    if quick_locations:
        filtered_df = filtered_df[filtered_df['district'].isin(quick_locations)]

    if quick_sectors:
        sector_mask = filtered_df['sector'].isin(quick_sectors)
        filtered_df = filtered_df[sector_mask]

    filtered_df = collapse(filtered_df)
    # Sort: most urgent deadlines first (default), or newest scrapes first
    if sort_by == 'newest':
        filtered_df = filtered_df.sort_values('scraped_at', ascending=False)
    else:
        filtered_df = filtered_df.sort_values('time_to_deadline', ascending=True, na_position='last')

    cards_list = []
    total_filtered = len(filtered_df)

    for idx, job in filtered_df.head(cards_shown).iterrows():
        chip, deadline_text = _deadline_presentation(job)
        if chip is None:
            continue  # expired, just in case

        education_value = job['education_level'] if (pd.notna(job['education_level']) and
                                                     str(job['education_level']).upper() != 'EMPTY' and
                                                     str(job['education_level']).strip() != '') else 'Not specified'
        experience_value = (f"{job['experience_years']} years" if (pd.notna(job['experience_years']) and
                                                                   str(job['experience_years']).upper() != 'EMPTY' and
                                                                   str(job['experience_years']).strip() != '')
                            else 'Not specified')

        is_new = pd.notna(job['scraped_at']) and \
                 (pd.Timestamp.now("UTC").tz_localize(None) - job['scraped_at']).total_seconds() < 48 * 3600
        top_chips = [chip]
        if is_new:
            top_chips.append(html.Span([html.I(className="fas fa-bolt me-1"), "New"],
                                       className="deadline-chip chip-new"))

        company = str(job["company"]).strip() if pd.notna(job["company"]) else ""
        company = company if company and company != "EMPTY" else "Employer unspecified"
        requirements = []
        if education_value != "Not specified":
            requirements.append(str(education_value))
        if experience_value != "Not specified":
            requirements.append(experience_value + " experience")
        cards_list.append(html.Article([
            html.Div([
                html.Div(company, className="job-company"),
                html.H3(job["title"], className="job-title"),
                html.Div(_job_badges(job), className="badges-row"),
                html.Div(["Also listed by ", *[html.A(SOURCE_LABELS.get(src,src),href=href,
                    target="_blank",rel="noopener noreferrer",style={"marginRight":"8px"})
                    for src,href in job.get('also_listed',[]) if str(href).startswith('https://')]],
                    className="job-meta") if job.get('also_listed') else None,
                html.Div(" · ".join(requirements), className="job-meta") if requirements else None,
            ], className="job-info"),
            html.Div([
                html.Div(top_chips, className="chips-top"),
                html.Div(deadline_text, className="deadline-line"),
                html.A(["View & apply ", html.I(className="fas fa-arrow-up-right-from-square")],
                       href=job["source_url"], target="_blank", rel="noopener noreferrer", className="apply-btn"),
            ], className="actions"),
        ], className="job-card"))

    cards_row = html.Div(cards_list, className="job-list")

    results_text = html.Div([
        html.Span([
            "Showing ",
            html.Span(f"{len(cards_list)}", className="count-strong"),
            f" of {total_filtered} listings"
        ]),
    ], className="results-count")

    if not cards_list:
        return [
            html.Div([
                html.I(className="fas fa-seedling"),
                html.H4("No listings match these filters"),
                html.P("Try a different keyword or reset the filters."),
                dcc.Link("Check the latest source status", href="/sources") if source in SOURCE_LABELS else None,
            ], className="empty-state")
        ], html.Div([
            html.Span("0 listings", className="results-count")
        ]), {'display': 'none'}, "Show more listings"

    shown = min(cards_shown, total_filtered)
    remaining = total_filtered - shown
    btn_label = f"Show more listings ({remaining} remaining)" if remaining > 0 else "All listings loaded"
    btn_style = {'display': 'block' if remaining > 0 else 'none'}
    return cards_row, results_text, btn_style, btn_label

# ============================================================================
# PAGE 2: MARKET INSIGHTS
# ============================================================================

def _metric_card(icon, value, label, icon_bg, icon_color):
    return html.Div([
        html.Div(html.I(className=f"fas {icon}"), className="metric-icon",
                 style={'background': icon_bg, 'color': icon_color}),
        html.Div([
            html.Div(value, className="metric-num"),
            html.Div(label, className="metric-label"),
        ]),
    ], className="metric-card")


def _rankings(title, icon, values, color):
    """Rank known labels, accounting for missing values separately."""
    counts = values.value_counts()
    missing = int(values.isna().sum())

    def row(label, count):
        return html.Li([
            html.Div([html.Span(label), html.Strong(f"{count:,}")], className="rank-label"),
            html.Div(html.Div(style={"width": f"{100 * count / counts.iloc[0]:.2f}%"}),
                     className="rank-track", **{"aria-hidden": "true"}),
        ])

    items = [row(label, count) for label, count in counts.items()]
    return html.Section([
        html.H2([html.I(className="fas " + icon), title], className="chart-head"),
        html.Ol(items[:6], className="rank-list") if items else html.P("No named entries available."),
        html.Details([
            html.Summary(f"More results ({len(items) - 6})"),
            html.Ol(items[6:], start=7, className="rank-list"),
        ]) if len(items) > 6 else None,
        html.P(f"Unspecified on {missing:,} of {len(values):,} listings.", className="rank-note")
        if missing else None,
    ], className="chart-card", style={"--bar": color})


def _known(values):
    values = values.astype("string").str.strip()
    return values.mask(values.str.lower().isin(["", "empty", "unknown", "n/a", "not specified"]))


def _insight(label, value, detail):
    return html.Article([html.Div(label), html.Strong(value), html.Small(detail)],
                        className="insight")


def _leader(label, values):
    counts = values.value_counts()
    if counts.empty:
        return _insight(label, "Unavailable", "No labels recorded")
    top = counts.max()
    leaders = counts[counts == top]
    if len(leaders) > 1:
        return _insight(label, f"{len(leaders):,} tied", f"{top:,} listings each")
    return _insight(label, leaders.index[0], f"{top:,} listings · {top / len(values):.1%} of all listings")


def _distribution(title, icon, counts, note, color):
    """Show exact counts alongside the bars, including on narrow screens."""
    total = int(counts.sum())
    if total:
        bars = go.Bar(
            x=counts.values, y=counts.index.tolist(), orientation="h",
            text=[f"{n:,}" for n in counts], textposition="outside", cliponaxis=False,
            marker_color=color, customdata=counts.values / total,
            hovertemplate="%{y}<br>%{x:,} listings · %{customdata:.1%}<extra></extra>",
        )
        fig = go.Figure(bars)
        fig.update_layout(
            margin=dict(l=5, r=52, t=8, b=8), plot_bgcolor="white", bargap=.42,
            font=dict(family="system-ui", color=INK, size=12),
            xaxis=dict(visible=False, rangemode="tozero"),
            yaxis=dict(autorange="reversed", type="category", automargin=True, ticks="outside",
                       ticklen=8, tickcolor="white", fixedrange=True),
        )
        chart = dcc.Graph(figure=fig, responsive=True, config={"displayModeBar": False},
                          style={"height": "244px"})
    else:
        chart = html.P("No usable data yet.", className="rank-note")
    return html.Section([
        html.H2([html.I(className="fas " + icon), title], className="chart-head"),
        html.P(note, className="rank-note"), chart,
    ], className="chart-card", style={"--bar": color})


def _market_patterns(df, sectors, locations):
    posted = pd.to_datetime(df.posted_date, errors="coerce").dt.normalize()
    window = (df.deadline.dt.normalize() - posted).dt.days
    window = window[window.ge(0)]
    groups = pd.cut(window, [-1, 0, 3, 7, 14, 30, float("inf")],
                    labels=["Same day", "1–3 days", "4–7 days", "8–14 days", "15–30 days", "31+ days"])
    weekdays = posted.dt.day_name().value_counts().reindex(
        ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"], fill_value=0)
    contracts = _known(df.employment_type).str.replace("-", " ", regex=False).str.lower().str.capitalize()
    types = contracts.value_counts()
    if len(types) > 7:
        types = pd.concat([types.iloc[:6], pd.Series({"Remaining types": types.iloc[6:].sum()})])
    median = window.median() if len(window) else None
    return [
        html.Div([
            _leader("Most listed sector", sectors),
            _leader("Most listed location", locations),
            _insight("Median application window", f"{median:g} days" if median is not None else "Unavailable",
                     f"{len(window):,} listings with valid date pairs"),
            _insight("Deadline coverage", f"{df.deadline.notna().mean():.1%}" if len(df) else "Unavailable",
                     f"{df.deadline.notna().sum():,} of {len(df):,} listings have a deadline"),
        ], className="market-stats insights"),
        html.Div([
            _distribution("Posting weekday", "fa-calendar-days", weekdays,
                          f"{posted.count():,} listings with a publication date.", GREEN),
            _distribution("Time to apply", "fa-hourglass-half", groups.value_counts(sort=False),
                          f"{len(window):,} listings with a deadline on or after publication.", "#5375bc"),
            _distribution("Employment type", "fa-briefcase", types,
                          f"{contracts.count():,} listings specify an employment type.", "#7761b7"),
        ], className="patterns"),
    ]


def skills_panel(df):
    skills = df.get('skills', pd.Series(dtype='object')).explode().dropna()
    labels = {'sql':'SQL','spss':'SPSS','gis':'GIS','power bi':'Power BI',
              'javascript':'JavaScript','autocad':'AutoCAD','quickbooks':'QuickBooks'}
    counts = skills.map(lambda v: labels.get(v,v.capitalize())).value_counts().head(10)
    panel = _distribution("Skills and tools mentioned","fa-code",counts,
        "Top matches from 17 terms in historical titles and descriptions, including notices. Each term counts once per listing. Mentions can overlap and do not establish a hiring requirement.",GREEN)
    if len(counts):
        panel.children[-1].figure.data[0].hovertemplate = "%{y}<br>%{x:,} listings<extra></extra>"
        panel.children[-1].style['height'] = '320px'
    return panel


def labour_patterns(df):
    groups = df['category'] if 'category' in df else pd.Series('Other / review',index=df.index)
    channels = df.source.map({k:f['kind'] for k,f in FEEDS.items()}).fillna('Portal')
    education = _known(df.get('education_level', pd.Series('',index=df.index)))
    return html.Div([
        _distribution("Listing categories","fa-tags",groups.value_counts(),
                      "Rule-based estimates from titles, sectors and contract types. Unclear cases stay in Other / review.", GREEN),
        _distribution("Collection channels","fa-globe",channels.value_counts(),
                      "Direct employer feeds versus listings collected through portals.", "#5375bc"),
        _distribution("Education requirements","fa-graduation-cap",education.value_counts().head(6),
                      f"Top labels among {education.notna().sum():,} listings with recorded education.", "#7761b7"),
    ], className="patterns")


def latest_runs():
    with _get_engine().connect() as conn:
        runs = pd.read_sql("""
            SELECT DISTINCT ON (lower(source)) lower(source) AS source,
                started_at, status, jobs_found, jobs_new, error_message
            FROM scraper_runs ORDER BY lower(source), started_at DESC
        """, conn)
    return runs.set_index('source').to_dict('index')


def source_rows():
    latest = latest_runs()
    counts = visible_listings(get_jobs_data()).source.value_counts()
    rows = []
    for key, name in SOURCE_LABELS.items():
        entry = latest.get(key,{})
        status = entry.get('status')
        found = entry.get('jobs_found')
        if status == 'completed':
            state = 'Listings found' if found else 'No matches'
        elif status == 'failed':
            message = str(entry.get('error_message'))
            state = {
                'HTTP 403':'Restricted','HTTP 401':'Restricted','robots policy':'Restricted',
                'ReadTimeoutError':'Read timed out','ConnectTimeoutError':'Connection timed out',
                'gaierror':'DNS error','SSLError':'TLS error','HTTP 429':'Rate limited',
                'Review page layout or access':'Check layout or access',
                'External redirect':'Redirect needs review',
                'robots 200':'Unreadable access policy','robots 403':'Restricted',
                'HTTP 202':'Response pending','HTTP 503':'Service unavailable',
                'Application form only':'Application form only',
                'JavaScript required':'JavaScript required',
            }.get(message,'Check failed')
        else:
            state = 'Running' if status == 'running' else 'No run logged'
        stamp = pd.to_datetime(entry.get('started_at'),utc=True)
        rows.append({'Source':name,'Latest record':state,
            'Channel':FEEDS.get(key,{}).get('kind','Portal'), 'Found':int(found) if status=='completed' else None,
            'Added':int(entry['jobs_new'] or 0) if status=='completed' else None,
            'Visible':int(counts.get(key,0)),
            'Run (Kigali)':stamp.tz_convert('Africa/Kigali').strftime('%Y-%m-%d %H:%M') if stamp is not None else '—'})
    return rows


def source_page():
    rows = source_rows()
    directory = directory_summary()
    employers = sum(r["Channel"]=="Employer" for r in rows)
    return html.Main([
        html.Div([html.Div([
            html.Div("Collection monitoring",className="hero-eyebrow"),
            html.H1("Source coverage",className="section-title"),
            html.P("The latest recorded run for each source. Visible listings use the Find Jobs date filters."),
        ]),html.A("Workflow history",href="https://github.com/gabrielntwari/rwanda-jobs-scraper/actions",
                  className="apply-btn")],className="market-intro"),
        html.Div([
            _metric_card("fa-building",f"{len(read_registry('candidates')):,}","Candidate sites",GREEN_TINT,GREEN),
            _metric_card("fa-globe",len(read_registry('portals')),"Portal leads","#e7efff","#345caa"),
            _metric_card("fa-list",len(rows),"Configured sources","#f1eaff","#6944ac"),
            _metric_card("fa-circle-check",sum(r['Latest record']=='Listings found' for r in rows),
                         "Last run found listings",SUN_TINT,"#905808"),
        ],className="market-stats"),
        html.Section([
            html.H2("Collection results",className="chart-head"),
            html.P(f"{employers} employer feeds and {len(rows)-employers} portal feeds configured. Found counts include repeats. Visible counts are per source before duplicate grouping. Older collectors may only log successful imports. Check the run date for stale records.",className="rank-note"),
            dash_table.DataTable(data=rows,columns=[{'name':k,'id':k,'type':'numeric' if k in ['Visible','Found','Added'] else 'text'} for k in rows[0]],
                page_size=12, sort_action='native',filter_action='native',
                style_table={'overflowX':'auto'},
                style_cell={'fontFamily':'system-ui, sans-serif','fontSize':14,'padding':'12px','textAlign':'left','border':'none','borderBottom':'1px solid #e3ebf1'},
                style_header={'fontWeight':700,'backgroundColor':'#edf4f8'},
                style_data_conditional=[{'if':{'column_id':'Latest record','filter_query':'{Latest record} = "'+label+'"'},'color':color,'fontWeight':700}
                    for label,color in [('Listings found',GREEN),('Check failed','#b33f27'),('Restricted','#975c10')]])
        ],className="chart-card"),
        employer_directory(), directory, page_footer()
    ],className="page-wrap market")


def public_board(feed):
    """Translate data endpoints into links suitable for applicants."""
    url = feed['url'].split('?')[0].rstrip('/')
    parser = feed['parser']
    if feed['key']=='skol':
        return 'https://www.skolbrewery.rw/careers'
    if parser == 'teamtailor':
        return url.removesuffix('.rss')
    if parser == 'jobfeed':
        return ''
    if parser == 'greenhouse':
        return 'https://job-boards.greenhouse.io/'+url.split('/')[-2]
    if parser == 'workable':
        return 'https://apply.workable.com/'+url.split('/')[-1]+'/'
    if parser == 'lever':
        return 'https://jobs.lever.co/'+url.split('/')[-1]
    if parser == 'bamboo':
        return url.removesuffix('/list')
    if parser == 'icims':
        return url
    if feed['key'] in ('rdb','bnr'):
        return ''
    return feed['url']


def employer_directory():
    entries = read_registry('employer_links')
    for key,feed in FEEDS.items():
        if feed['kind']!='Employer':
            continue
        matches = [r for r in entries if r['feed']==key or
                   r['company'].casefold()==feed['name'].casefold()]
        if not matches:
            row={'directory':'Direct','company':feed['name'],'careers':''}
            entries.append(row)
            matches=[row]
        for row in matches:
            row['feed']=key
            row['careers']=row['careers'] or public_board(feed)
    links = {r['careers'] for r in entries if r['careers']}
    connected = {r['careers'] for r in entries if r['careers'] and r['feed']}
    data = [{'company':r['company'], 'directory':r['directory'],
             'link':f"[View careers]({r['careers']})" if r['careers'] else (
                 f"[Website]({r['website']})" if r.get('website') else 'Unconfirmed'),
             'feed':SOURCE_LABELS.get(r['feed'],'Page check only' if r['careers'] else 'Website only')} for r in entries]
    return html.Section([
        html.H2('Employer career pages',className='chart-head'),
        html.P(f"{len(links)} distinct career links across {len(data)} directory entries. {len(connected)} links have a configured feed. Page checks look for vacancies without importing them. Website links do not confirm openings."),
        dash_table.DataTable(data=sorted(data,key=lambda r:r['company'].casefold()),
            columns=[{'id':'company','name':'Employer'}, {'id':'directory','name':'Directory'},
                     {'id':'link','name':'Employer link','presentation':'markdown'},
                     {'id':'feed','name':'Configured feed'}],
            page_size=10,sort_action='native',filter_action='native',
            style_table={'overflowX':'auto'},
            style_cell={'textAlign':'left','padding':'10px','fontFamily':'system-ui','fontSize':14,
                        'whiteSpace':'normal','maxWidth':'340px','border':'none','borderBottom':'1px solid #e3ebf1'},
            style_header={'fontWeight':700,'backgroundColor':'#edf4f8'})
    ],className='chart-card',style={'marginTop':'18px'})


def directory_summary():
    checks = read_registry('discovery')
    survey = read_registry('survey')
    hosts = {r['host']:r for r in checks}
    for row in survey:
        hosts.setdefault(row['host'], {'host':row['host'], 'candidate_link':''}).update(row)
    discovery_count = len(checks)
    checks = list(hosts.values())
    possible = sum(bool(int(row['roles'] or 0)) for row in survey)
    candidates = sum(bool(row.get('career_candidate')) for row in survey)
    leads = [r for r in checks if r['candidate_link']]
    headings = sum(r.get('link_result')=='Career heading' for r in leads)
    structured = sum(r.get('link_result')=='Job schema detected' for r in leads)
    return html.Section([
        html.H2("Career page discovery",className="chart-head"),
        html.P("Candidate sites include Rwanda-based organizations and international charities reporting work in Rwanda. Portal leads can overlap. A career link requires review before it becomes a feed."),
        html.P(f"Initial directory · {discovery_count:,} distinct hosts · {len(leads):,} with possible links · {headings} career headings · {structured} with job markup. The 14 December 2026 survey covered {len(survey):,} sites. {candidates} had candidate career pages and {possible} had potential role links. These links are unverified and can include expired or overseas jobs. Redirects, network errors and missing links do not establish vacancy counts.", className="rank-note"),
        dash_table.DataTable(
            data=sorted(checks,key=lambda r: (not r['candidate_link'], r.get('link_result')!='Job schema detected', r.get('link_result')!='Career heading')),
            columns=[{'name':label,'id':key} for key,label in [('host','Website'),('status','Discovery result'),('link_result','Page check'),('survey','Follow-up survey'),('roles','Possible links'),('career_candidate','Survey link'),('candidate_link','Initial link')]],
            page_size=8, sort_action='native',filter_action='native',
            style_table={'overflowX':'auto'},
            style_cell={'fontFamily':'system-ui, sans-serif','fontSize':13,'textAlign':'left','padding':'10px','border':'none','borderBottom':'1px solid #e3ebf1','maxWidth':'420px','whiteSpace':'normal','overflowWrap':'anywhere'},
            style_header={'fontWeight':700,'backgroundColor':'#edf4f8'}),
        html.A("View the directory",href="https://github.com/gabrielntwari/rwanda-jobs-scraper/tree/main/registry"),
    ],className="chart-card",style={'marginTop':'18px'})


def create_market_insights_page():
    raw = get_jobs_data()
    df = collapse(raw)
    companies = _known(df.company)
    sectors = _known(df.sector).replace(SECTOR_LABELS)
    sources = _known(df.source).replace(SOURCE_LABELS)
    locations = _known(df.district)
    return html.Main([
        html.Div([
            html.Div([
                html.Div("Market insights", className="hero-eyebrow"),
                html.H1("Rwanda’s job market", className="section-title"),
                html.P(f"All history including expired, inactive and undated records. {len(raw):,} source records · {len(raw)-len(df):,} duplicate copies grouped."),
            ]),
            dcc.Link(["Browse jobs ", html.I(className="fas fa-arrow-right")], href="/", className="apply-btn"),
        ], className="market-intro"),
        html.Div([
            _metric_card("fa-briefcase", f"{len(df):,}", "Total listings", GREEN_TINT, GREEN),
            _metric_card("fa-building", f"{companies.nunique():,}", "Employer names", "#e7efff", "#345caa"),
            _metric_card("fa-layer-group", f"{sectors.nunique():,}", "Sectors", "#f1eaff", "#6944ac"),
            _metric_card("fa-globe", f"{sources.nunique():,}", "Sources", SUN_TINT, "#905808"),
        ], className="market-stats"),
        *_market_patterns(df, sectors, locations),
        labour_patterns(df),
        skills_panel(df),
        html.Section([
            html.Div([
                html.H2([html.I(className="fas fa-chart-column"), "Listing history"], className="chart-head"),
                dcc.RadioItems(id="history-days", options=[{"label": "All time", "value": "all"}] +
                               [{"label": f"{n} days", "value": n} for n in (7, 30, 90)],
                               value="all", className="history-period"),
            ], className="history-head"),
            html.P("Based on collection dates. All time shows monthly totals. Shorter periods show daily totals. Listings without collection dates are excluded from this chart.",
                   className="rank-note"),
            dcc.Graph(id="history-chart", responsive=True, config={"displayModeBar": False},
                      style={"height": "250px"}),
        ], className="chart-card history"),
        html.Div([
            _rankings("Listings by employer", "fa-building", companies, GREEN),
            _rankings("Listings by sector", "fa-layer-group", sectors, "#5375bc"),
            _rankings("Listings by location", "fa-location-dot", locations, "#7761b7"),
            _rankings("Listings by source", "fa-globe", sources, "#15848c"),
        ], className="market-grid") if len(df) else html.Div("No listings recorded yet.", className="empty-state"),
        page_footer(),
    ], className="page-wrap market")


@callback(Output("history-chart", "figure"), Input("history-days", "value"))
def listing_history(days):
    dates = pd.to_datetime(collapse(get_jobs_data()).scraped_at, utc=True, errors="coerce").dropna()
    dates = dates.dt.tz_convert("Africa/Kigali").dt.tz_localize(None)
    today = pd.Timestamp.now("Africa/Kigali").tz_localize(None).normalize()
    if days in (7, 30, 90):
        period = pd.date_range(end=today, periods=days)
        buckets = dates.dt.normalize()
        label = "%d %b %Y"
        tick = "%d %b"
    else:
        buckets = dates.dt.to_period("M").dt.to_timestamp()
        month = today.replace(day=1)
        start = buckets.min() if not buckets.empty else month
        period = pd.date_range(start, max(month, start, buckets.max()), freq="MS")
        label = tick = "%b %Y"
    counts = buckets.value_counts().reindex(period, fill_value=0)
    fig = go.Figure(go.Bar(x=period, y=counts.values, marker_color=GREEN,
                           hovertemplate="%{x|" + label + "} · %{y} listings<extra></extra>"))
    fig.update_layout(margin=dict(l=5, r=12, t=12, b=10), plot_bgcolor="white",
                      font=dict(family="system-ui", color=MUTED), bargap=.24,
                      xaxis=dict(tickformat=tick, nticks=6, automargin=True),
                      yaxis=dict(rangemode="tozero", gridcolor="#e7eef2", automargin=True, dtick=1 if counts.max() < 6 else None, tickformat="d"))
    if not counts.sum():
        fig.add_annotation(text="No listings recorded in this period", showarrow=False,
                           xref="paper", yref="paper", x=.5, y=.5)
    return fig


def create_historical_page():
    return html.Div([
        html.Div("Archive", className="hero-eyebrow"),
        html.H1("Historical jobs", className="section-title"),
        html.P("Job postings from past years, recovered from web archives.", className="section-sub"),

        html.Div([
            html.I(className="fas fa-seedling"),
            html.H4("Coming soon"),
            html.P("This page will show archived postings from the Wayback Machine, "
                   "multi-year hiring trends, company hiring history, and salary evolution."),
            html.P("In the meantime, browse today's openings on the Find Jobs page.",
                   style={'marginBottom': '0'}),
        ], className="empty-state", style={'maxWidth': '640px'}),

        page_footer(),
    ], className="page-wrap")


# ============================================================================
# URL ROUTING
# ============================================================================

@callback(Output('page-content', 'children'),
          Input('url', 'pathname'))
def display_page(pathname):
    try:
        if pathname == '/sources':
            return source_page()
        if pathname == '/insights':
            return create_market_insights_page()
        elif pathname == '/historical':
            return create_historical_page()
        else:
            return create_job_seeker_page()
    except Exception as exc:
        import traceback
        traceback.print_exc()   # full trace goes to the Render logs
        return html.Div([
            html.Div([
                html.H2("We couldn't load the jobs right now"),
                html.P("The job database is temporarily unreachable. "
                       "Please refresh in a minute - the data is not lost."),
                html.A("Try again", href="/", className="apply-btn"),
            ], className="empty-state", style={"maxWidth": "640px", "margin": "60px auto", "padding": "0 16px"}),
            page_footer(),
        ], className="page-wrap")


# ============================================================================
# RUN APP
# ============================================================================

from v2_api import register as register_v2
register_v2(server, get_jobs_data, visible_listings, collapse, SOURCE_LABELS, source_rows)

if __name__ == '__main__':
    print("\n" + "=" * 70)
    print("Opening dashboard at: http://localhost:8050")
    print("=" * 70 + "\n")
    debug_mode = os.getenv("DASH_DEBUG", "false").lower() == "true"
    app.run(debug=debug_mode, host="0.0.0.0", port=int(os.getenv("PORT", 8050)))
