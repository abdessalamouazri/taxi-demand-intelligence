"""Builds the "Taxi Demand - Business" dashboard (cahier section 6). Safe to re-run."""
from superset_api import Superset

ZONE_HOURS = """
SELECT h.pickup_hour, h.trips, h.revenue, h.source, z.zone, z.borough,
       TO_CHAR(h.pickup_hour, 'HH24') AS hour,  -- text: the ECharts heatmap shows hour 0 as NULL
       TO_CHAR(h.pickup_hour, 'ID-Dy') AS weekday
FROM zone_hourly h JOIN dim_zone z ON z.zone_id = h.pu_zone_id"""

TOP_ZONES = """
SELECT z.zone, z.borough, SUM(h.revenue) AS revenue
FROM zone_hourly h JOIN dim_zone z ON z.zone_id = h.pu_zone_id
GROUP BY z.zone, z.borough ORDER BY revenue DESC LIMIT 15"""

# grouping_level 14 = month, hour and borough rolled up by the CUBE: totals per payment type
PAYMENTS = "SELECT payment, trips, revenue FROM trips_cube WHERE grouping_level = 14"

NEXT_HOUR = """
SELECT z.zone, z.borough, ROUND(f.predicted_trips)::int AS predicted_trips, f.forecast_hour
FROM demand_forecast f JOIN dim_zone z ON z.zone_id = f.pu_zone_id"""


def metric(sql: str, label: str) -> dict:
    return {"expressionType": "SQL", "sqlExpression": sql, "label": label}


TRIPS, REVENUE = metric("SUM(trips)", "Trips"), metric("SUM(revenue)", "Revenue ($)")
BASE = {"adhoc_filters": [], "time_range": "No filter", "row_limit": 10000}


def charts(ds: dict) -> list[tuple[str, int, dict, int, int]]:
    """(name, dataset, form data, width out of 12, height) in layout order, rows of 12."""
    return [
        ("Total trips", ds["zone_hours"], BASE | {"viz_type": "big_number_total", "metric": TRIPS,
         "subheader": "Jan-Jun 2024 + live", "y_axis_format": "SMART_NUMBER"}, 4, 25),
        ("Total revenue", ds["zone_hours"], BASE | {"viz_type": "big_number_total", "metric": REVENUE,
         "subheader": "USD", "y_axis_format": "$,.3s"}, 4, 25),
        ("Model MAE (trips / zone / hour)", ds["demand_backtest"], BASE | {
         "viz_type": "big_number_total", "metric": metric("AVG(ABS(actual - predicted))", "MAE"),
         "subheader": "backtest, last 14 days", "y_axis_format": ",.2f"}, 4, 25),
        ("Revenue by zone (top 15)", ds["top_zones"], BASE | {
         "viz_type": "echarts_timeseries_bar", "x_axis": "zone", "metrics": [REVENUE], "groupby": [],
         "orientation": "horizontal", "x_axis_sort": "Revenue ($)", "x_axis_sort_asc": True,
         "y_axis_format": "$,.3s", "show_legend": False}, 6, 50),
        ("Demand heatmap: hour x weekday", ds["zone_hours"], BASE | {
         "viz_type": "heatmap_v2", "x_axis": "hour", "groupby": "weekday", "metric": TRIPS,
         "linear_color_scheme": "superset_seq_1", "normalize_across": "heatmap",
         "sort_x_axis": "alpha_asc", "sort_y_axis": "alpha_asc", "value_bounds": [None, None],
         "y_axis_format": "SMART_NUMBER", "show_legend": True}, 6, 50),
        ("Payment modes", ds["payments"], BASE | {
         "viz_type": "pie", "groupby": ["payment"], "metric": TRIPS, "show_labels": True,
         "label_type": "key_percent", "show_legend": True}, 4, 50),
        ("Forecast vs actual (backtest)", ds["demand_backtest"], BASE | {
         "viz_type": "echarts_timeseries_line", "x_axis": "pickup_hour", "time_grain_sqla": "PT1H",
         "metrics": [metric("SUM(actual)", "Actual"), metric("SUM(predicted)", "Predicted")],
         "groupby": [], "show_legend": True, "rich_tooltip": True}, 8, 50),
        ("Next hour: busiest zones", ds["next_hour"], BASE | {
         "viz_type": "table", "query_mode": "raw", "row_limit": 15,
         "all_columns": ["zone", "borough", "predicted_trips", "forecast_hour"],
         "order_by_cols": ['["predicted_trips", false]']}, 12, 70),
    ]


def layout(title: str, placed: list[tuple[str, int, int, int]]) -> dict:
    """Superset position_json: charts packed into rows of width 12."""
    pos = {"DASHBOARD_VERSION_KEY": "v2",
           "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
           "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
           "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": title}}}
    row, used = None, 12
    for name, chart_id, width, height in placed:
        if used + width > 12:
            row, used = f"ROW-{len(pos)}", 0
            pos["GRID_ID"]["children"].append(row)
            pos[row] = {"type": "ROW", "id": row, "children": [], "parents": ["ROOT_ID", "GRID_ID"],
                        "meta": {"background": "BACKGROUND_TRANSPARENT"}}
        key = f"CHART-{chart_id}"
        pos[row]["children"].append(key)
        pos[key] = {"type": "CHART", "id": key, "children": [], "parents": ["ROOT_ID", "GRID_ID", row],
                    "meta": {"chartId": chart_id, "width": width, "height": height, "sliceName": name}}
        used += width
    return pos


def main() -> None:
    api = Superset()
    db = api.database_id("serving")
    ds = {"zone_hours": api.dataset(db, "zone_hours", ZONE_HOURS),
          "top_zones": api.dataset(db, "top_zones", TOP_ZONES),
          "payments": api.dataset(db, "payment_split", PAYMENTS),
          "next_hour": api.dataset(db, "forecast_next_hour", NEXT_HOUR),
          "demand_backtest": api.dataset(db, "demand_backtest")}
    placed = [(name, api.chart(name, d, p), w, h) for name, d, p, w, h in charts(ds)]
    title = "Taxi Demand - Business"
    dash = api.dashboard(title, "taxi-business", layout(title, placed), [c for _, c, _, _ in placed])
    print(f"dashboard {dash} ready: http://localhost:8089/superset/dashboard/taxi-business/", flush=True)


if __name__ == "__main__":
    main()
