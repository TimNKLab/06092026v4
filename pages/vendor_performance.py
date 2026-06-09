"""Vendor Performance page."""
import time
import logging
import dash
from dash import dcc, Output, Input, State
from dash.exceptions import PreventUpdate
import dash_mantine_components as dmc
import dash_ag_grid as dag
from datetime import date, timedelta

logger = logging.getLogger(__name__)

from services.vendor_metrics import (
    get_vendor_performance_summary,
    get_vendor_cost_trend,
)
from components import create_loading_modal

dash.register_page(
    __name__,
    path='/vendor-performance',
    name='Vendor Performance',
    title='Vendor Performance'
)


def layout():
    today = date.today()
    first_day = date(today.year, today.month, 1)

    return dmc.Container(
        [
            dcc.Store(id='vendor-query-context', data=None),
            create_loading_modal(
                modal_id='vendor-loading-modal',
                status_id='vendor-loading-status',
                error_id='vendor-loading-error',
                cancel_id='vendor-cancel',
                title="Loading Vendor Data",
                show_cancel=False,
                show_progress=True,
            ),
            dcc.Store(id='vendor-execute-trigger', storage_type='memory', data=None),

            # Header
            dmc.Paper(
                dmc.Stack([
                    dmc.Group([
                        dmc.Text('Vendor Performance', size='xl', fw=700, c='teal'),
                    ], gap='sm', align='center'),
                    dmc.Text(
                        f'Overview for {first_day.strftime("%d %b %Y")} - {today.strftime("%d %b %Y")}',
                        size='sm', c='dimmed'
                    ),
                ]),
                p='lg',
                radius='lg',
                withBorder=True,
                shadow='sm',
                bg='teal.0',
                mb='lg',
            ),

            # Date filters
            dmc.Paper(
                dmc.Stack([
                    dmc.Text('Date Range', fw=600, size='sm', c='dimmed'),
                    dmc.Group([
                        dmc.Button('MTD', id='vendor-btn-mtd', variant='light', size='sm'),
                        dmc.Button('Last Month', id='vendor-btn-last-month', variant='light', size='sm'),
                        dmc.Box(
                            dmc.Group([
                                dmc.DatePickerInput(value=first_day, placeholder='From', id='vendor-date-from', size='sm'),
                                dmc.Text('→', size='sm', c='dimmed'),
                                dmc.DatePickerInput(value=today, placeholder='To', id='vendor-date-until', size='sm'),
                                dmc.Button('Apply', id='vendor-btn-apply', variant='filled', size='sm'),
                            ]),
                            ml='auto'
                        ),
                    ], gap='sm'),
                ]),
                p='lg',
                radius='lg',
                withBorder=True,
                shadow='sm',
                bg='gray.0',
                mb='lg',
            ),

            # KPI Cards
            dmc.Grid(
                [
                    dmc.GridCol(
                        dmc.Paper(
                            dmc.Stack([
                                dmc.Text('Top Company Share', size='sm', c='dimmed'),
                                dmc.Text(id='vendor-kpi-top-share', size='xl', fw=700),
                            ]),
                            p='md', radius='lg', withBorder=True, shadow='sm', bg='white',
                        ),
                        span={"base": 12, "sm": 4},
                    ),
                    dmc.GridCol(
                        dmc.Paper(
                            dmc.Stack([
                                dmc.Text('Avg Service Level', size='sm', c='dimmed'),
                                dmc.Text(id='vendor-kpi-service-level', size='xl', fw=700),
                            ]),
                            p='md', radius='lg', withBorder=True, shadow='sm', bg='white',
                        ),
                        span={"base": 12, "sm": 4},
                    ),
                    dmc.GridCol(
                        dmc.Paper(
                            dmc.Stack([
                                dmc.Text('Avg Lead Time', size='sm', c='dimmed'),
                                dmc.Text(id='vendor-kpi-lead-time', size='xl', fw=700),
                            ]),
                            p='md', radius='lg', withBorder=True, shadow='sm', bg='white',
                        ),
                        span={"base": 12, "sm": 4},
                    ),
                ],
                gutter={"base": "md", "lg": "lg"},
            ),

            # Vendor Performance Summary Table
            dmc.Grid(
                [
                    dmc.GridCol(
                        dmc.Paper(
                            dmc.Stack([
                                dmc.Group([
                                    dmc.Text('Vendor Summary', fw=600, size='lg'),
                                    dmc.Badge('Top 20', color='teal', variant='light'),
                                ], justify='space-between', align='center'),
                                dmc.Box(
                                    dcc.Loading(
                                        dag.AgGrid(
                                            id='vendor-summary-table',
                                            columnDefs=[
                                                {'field': 'vendor_name', 'headerName': 'Vendor / Company', 'minWidth': 200, 'filter': 'agTextColumnFilter'},
                                                {'field': 'total_orders', 'headerName': 'Orders', 'type': 'numericColumn', 'minWidth': 100},
                                                {'field': 'total_po_value', 'headerName': 'PO Value (Rp)', 'type': 'numericColumn', 'minWidth': 150,
                                                 'valueFormatter': {'function': 'params.value != null ? "Rp " + params.value.toLocaleString() : "Rp 0"'}},
                                                {'field': 'total_ordered_qty', 'headerName': 'Ordered Qty', 'type': 'numericColumn', 'minWidth': 120},
                                                {'field': 'total_received_qty', 'headerName': 'Received Qty', 'type': 'numericColumn', 'minWidth': 120},
                                                {'field': 'service_level', 'headerName': 'Service Level', 'type': 'numericColumn', 'minWidth': 130,
                                                 'valueFormatter': {'function': 'params.value != null ? (params.value * 100).toFixed(1) + "%" : "0.0%"'}},
                                                {'field': 'avg_lead_time_days', 'headerName': 'Avg Lead Time (Days)', 'type': 'numericColumn', 'minWidth': 170,
                                                 'valueFormatter': {'function': 'params.value != null ? params.value.toFixed(1) : "0.0"'}},
                                                {'field': 'lead_time_po_count', 'headerName': 'Lead Time PO Count', 'type': 'numericColumn', 'minWidth': 150},
                                                {'field': 'concentration_pct', 'headerName': 'Concentration %', 'type': 'numericColumn', 'minWidth': 140,
                                                 'valueFormatter': {'function': 'params.value != null ? params.value + "%" : "0%"'}},
                                            ],
                                            defaultColDef={'sortable': True, 'filter': True, 'resizable': True, 'minWidth': 80},
                                            rowData=[],
                                            dashGridOptions={'pagination': True, 'paginationPageSize': 20},
                                        ),
                                        type='dot', color='#228be6'
                                    ),
                                    h=400,
                                )
                            ]),
                            p='md', radius='lg', withBorder=True, shadow='xl', bg='white',
                        ),
                        span={"base": 12, "sm": 12},
                    ),
                ],
                gutter={"base": "md", "lg": "lg"},
                mt='lg',
            ),

        ],
        size="xl",
        px='md',
        py='lg',
    )


@dash.callback(
    Output('vendor-loading-modal', 'opened', allow_duplicate=True),
    Output('vendor-loading-status', 'children', allow_duplicate=True),
    Output('vendor-loading-error', 'style', allow_duplicate=True),
    Output('vendor-execute-trigger', 'data'),
    Input('vendor-btn-apply', 'n_clicks'),
    Input('vendor-btn-mtd', 'n_clicks'),
    Input('vendor-btn-last-month', 'n_clicks'),
    prevent_initial_call=True,
)
def vendor_open_modal_and_trigger(_apply_n, _mtd_n, _last_month_n):
    ctx = dash.callback_context
    trig = getattr(ctx, 'triggered_id', None)
    if not trig:
        raise PreventUpdate
    return (True, 'Loading…', {'display': 'none'}, {'triggered_id': trig, 'nonce': time.time()})


@dash.callback(
    Output('vendor-kpi-top-share', 'children'),
    Output('vendor-kpi-service-level', 'children'),
    Output('vendor-kpi-lead-time', 'children'),
    Output('vendor-query-context', 'data'),
    Output('vendor-date-from', 'value'),
    Output('vendor-date-until', 'value'),
    Output('vendor-loading-modal', 'opened', allow_duplicate=True),
    Output('vendor-loading-status', 'children', allow_duplicate=True),
    Output('vendor-loading-error', 'style', allow_duplicate=True),
    Input('vendor-execute-trigger', 'data'),
    State('vendor-date-from', 'value'),
    State('vendor-date-until', 'value'),
    prevent_initial_call=True,
)
def update_vendor_kpis(execute_trigger, date_from, date_until):
    trig = None
    if execute_trigger and isinstance(execute_trigger, dict):
        trig = execute_trigger.get('triggered_id')
    if not trig:
        raise PreventUpdate

    today = date.today()
    if trig == 'vendor-btn-mtd':
        start_date = date(today.year, today.month, 1)
        end_date = today
    elif trig == 'vendor-btn-last-month':
        if today.month == 1:
            start_date = date(today.year - 1, 12, 1)
            end_date = date(today.year - 1, 12, 31)
        else:
            start_date = date(today.year, today.month - 1, 1)
            end_date = date(today.year, today.month, 1) - timedelta(days=1)
    else:
        start_date = date.fromisoformat(date_from) if date_from else today.replace(day=1)
        end_date = date.fromisoformat(date_until) if date_until else today

    try:
        summary = get_vendor_performance_summary(start_date, end_date, limit=20)

        top_share = '0%'
        avg_service = '0%'
        avg_lead = '0.0 days'

        if not summary.empty:
            top_share = f"{summary.iloc[0].get('concentration_pct', 0):.1f}%" if len(summary) > 0 else '0%'
            avg_service = f"{summary['service_level'].mean() * 100:.1f}%" if 'service_level' in summary.columns else '0%'
            if 'avg_lead_time_days' in summary.columns:
                lead_values = summary['avg_lead_time_days'].dropna()
                lead_values = lead_values[lead_values > 0]
                avg_lead = f"{lead_values.mean():.1f} days" if not lead_values.empty else '0.0 days'

    except Exception as e:
        logger.warning(f"Vendor KPI error: {e}")
        top_share = 'Error'
        avg_service = 'Error'
        avg_lead = 'Error'

    query_context = {
        'start_date': start_date.isoformat(),
        'end_date': end_date.isoformat(),
    }

    return (
        top_share, avg_service, avg_lead,
        query_context,
        start_date.isoformat(), end_date.isoformat(),
        False, 'Complete', {'display': 'none'},
    )


@dash.callback(
    Output('vendor-summary-table', 'rowData'),
    Input('vendor-query-context', 'data'),
    prevent_initial_call=False,
)
def update_vendor_summary_table(query_context):
    if not query_context:
        raise PreventUpdate
    start_date = date.fromisoformat(query_context['start_date'])
    end_date = date.fromisoformat(query_context['end_date'])
    try:
        df = get_vendor_performance_summary(start_date, end_date, limit=20)
        if df.empty:
            return []
        return df.to_dict('records')
    except Exception as e:
        logger.warning(f"Vendor summary table error: {e}")
        return []


@dash.callback(
    Output('vendor-lead-time-table', 'rowData'),
    Input('vendor-query-context', 'data'),
    prevent_initial_call=False,
)
def update_vendor_lead_time_table_compat(_query_context):
    """Backward-compatible no-op callback.

    Older browser sessions may still post callback requests for the removed
    standalone lead-time table. Lead time is now included in Vendor Summary,
    but keeping this callback prevents Dash KeyError until all clients refresh.
    """
    return []
