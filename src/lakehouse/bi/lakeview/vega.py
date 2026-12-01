"""Spec Vega-Lite cho Custom Visualization của AI/BI dashboard (Public Preview).

Tài liệu: https://docs.databricks.com/aws/en/dashboards/manage/visualizations/custom-visualizations
- Tạo trong UI: chọn dataset -> Custom Viz (Advanced) -> khai báo Fields (mỗi field có Name)
  -> dán spec. Spec tham chiếu cột bằng "field": "<Name>" / datum.<Name>.
- Theme dashboard (font, lưới, nền) được kế thừa; màu cố định ở đây lấy từ HTML gốc.
- Không hỗ trợ treemap; cross-filter mặc định chỉ cho spec 1 view (không layer).

Cách khai báo widget Custom Viz trong `.lvdash.json` CHƯA được Databricks công bố -> module
này chỉ sinh spec (và file docs/vega/*.json để dán vào UI), KHÔNG tự sinh thuộc tính JSON của
widget. Sau khi tạo 1 widget trong UI và export dashboard, có thể đọc đúng cấu trúc rồi mới
tự động hoá. Tên field = tên cột của dataset tương ứng (xem `FIELDS`).

Mọi spec không có "data": dữ liệu do dashboard truyền từ dataset."""

from __future__ import annotations

import json

SCHEMA = "https://vega.github.io/schema/vega-lite/v5.json"
GREEN, RED, GREY = "#16a34a", "#dc2626", "#9e9e9e"
# bảng màu chung (= core.SERIES, tông Card gốc)
SERIES = ["#4472c4", "#bf9000", "#2f5597", "#70ad47", "#c55a11", "#5b9bd5"]


# Style chung theo bản HTML gốc (card_dashboard_final.html): font Calibri, không viền khung,
# lưới rất nhạt, không vạch trục, chữ trục nhỏ màu xám, legend gọn ở dưới.
FONT = "Calibri, 'Segoe UI', Arial, sans-serif"
STYLE = {
    "font": FONT,
    "view": {"stroke": None},
    "axis": {
        "labelFontSize": 10,
        "labelColor": "#666",
        "titleFontSize": 10,
        "titleColor": "#888",
        "titleFontWeight": "normal",
        "domain": False,
        "ticks": False,
        "gridColor": "#f0f0f0",
        "labelPadding": 6,
    },
    "axisX": {"grid": False},
    "legend": {
        "orient": "bottom",
        "direction": "horizontal",
        "title": None,
        "labelFontSize": 10,
        "labelColor": "#555",
        "symbolType": "square",
        "symbolSize": 70,
        "columnPadding": 14,
        "layout": {"bottom": {"anchor": "middle"}},
    },  # legend dưới, căn giữa chart
    "bar": {"cornerRadiusEnd": 2},
    "text": {"font": FONT},
}


def _shade(hex_: str, f: float) -> str:
    """f > 0: pha trắng (sáng hơn), f < 0: pha đen (tối hơn)."""
    rgb = [int(hex_.lstrip("#")[i : i + 2], 16) for i in (0, 2, 4)]
    t = 255 if f > 0 else 0
    return "#" + "".join(f"{round(c + (t - c) * abs(f)):02x}" for c in rgb)


def glossy_fill(color: str, horizontal: bool = False) -> dict:
    """Gradient bóng cho cột: đậm ở chân, sáng ở đầu cột."""
    end = (
        {"x1": 0, "y1": 0, "x2": 1, "y2": 0} if horizontal else {"x1": 0, "y1": 1, "x2": 0, "y2": 0}
    )
    return {
        "gradient": "linear",
        **end,
        "stops": [
            {"offset": 0, "color": _shade(color, -0.18)},
            {"offset": 0.85, "color": _shade(color, 0.12)},
            {"offset": 1, "color": _shade(color, 0.35)},
        ],
    }


# Kiểu "glossy": cột bo tròn, gradient, bóng đổ giả (cột mờ lệch xuống dưới)
GLOSSY_RADIUS = 6
SHADOW = {"color": "#1a202c", "opacity": 0.13, "xOffset": 2, "yOffset": 3}


BIG_TEXT = {
    "axis": {"labelFontSize": 14, "titleFontSize": 13},
    "axisX": {"labelFontSize": 14},
    "axisY": {"labelFontSize": 14},
    "legend": {"labelFontSize": 14, "symbolSize": 120},
}  # chữ to (big=True)


def _deep_merge(a: dict, b: dict) -> dict:
    out = dict(a)
    for k, v in b.items():
        out[k] = (
            _deep_merge(out[k], v) if isinstance(v, dict) and isinstance(out.get(k), dict) else v
        )
    return out


def _base(config: dict | None = None, **kw) -> dict:
    cfg = _deep_merge(STYLE, config or {})
    return {
        "$schema": SCHEMA,
        "width": "container",
        "height": "container",
        "autosize": {"type": "fit", "contains": "padding"},
        "config": cfg,
        **kw,
    }


MISSING = "–"  # thiếu dữ liệu: gạch ngang xám, KHÔNG hiện 'N/A' và không hiện 0


def _signed(expr: str, unit: str = "", digits: int = 1) -> str:
    """Biểu thức Vega: '▲ 1.2%' / '▼ 0.9%' / '–' (NULL không hiện thành 0)."""
    return (
        f"(isValid({expr}) ? (({expr}) > 0 ? '▲ ' : ({expr}) < 0 ? '▼ ' : '▪ ') + "
        f"format(abs({expr}), ',.{digits}f') + '{unit}' : '{MISSING}')"
    )


# ---------------------------------------------------------------- KPI card
KPI_FIELDS = [
    "kpi",
    "title",
    "value",
    "value_fmt",
    "cmp1",
    "cmp1_label",
    "cmp2",
    "cmp2_label",
    "cmp3",
    "cmp3_label",
    "cmp_unit",
    "cmp_fmt",
    "note1",
    "note2",
]


def kpi_card(
    kpi: str,
    color: str = "#2f5597",
    lower_is_better: bool = False,
    n_cmp: int = 3,
    stacked: bool = False,
    notes: bool = True,
    center_head: bool = False,
    compact: bool = False,
    label_prefix: str = "",
    center_notes: bool = False,
) -> dict:
    """Thẻ KPI như HTML gốc: tiêu đề in hoa xám, số lớn có màu, dòng so sánh ▲▼ xanh / đỏ,
    2 dòng ghi chú nhỏ. n_cmp = 2: so sánh 1 bên trái, so sánh 2 căn phải (MoM | YoY như bản
    gốc); n_cmp = 3: 3 cột đều nhau. stacked: mỗi so sánh 1 dòng, nhãn trái / số phải (kiểu
    thẻ của bản gốc Overdue).

    Dataset dạng dài *_kpi_cards (1 dòng / KPI, cột = KPI_FIELDS); spec lọc dòng `kpi`.
    value_fmt / cmp_fmt: định dạng d3; cmp_unit: '%', ' pp' hoặc ''. So sánh NULL -> ẨN cả dòng
    (không hiện 'N/A'). `lower_is_better` (tỷ lệ quá hạn, nợ xấu): tăng -> đỏ.
    notes=False: bỏ 2 dòng ghi chú. center_head: tiêu đề + số lớn căn giữa cả khung, cỡ
    chữ +5. compact (với stacked): 3 dòng so sánh gom vào khối giữa thẻ (nhãn và số gần
    nhau), chữ to hơn."""
    up, down = (RED, GREEN) if lower_is_better else (GREEN, RED)
    size = 13 if compact else 11 if n_cmp == 3 else 11.5

    def cmp_text(n: int, x: str, align: str) -> dict:
        f = f"datum.cmp{n}"
        signed = (
            f"(isValid({f}) ? (({f}) > 0 ? '▲ ' : ({f}) < 0 ? '▼ ' : '▪ ') + "
            f"format(abs({f}), datum.cmp_fmt) + datum.cmp_unit : '')"
        )
        return {
            "mark": {
                "type": "text",
                "align": align,
                "baseline": "top",
                "fontSize": size,
                "fontWeight": "bold",
                "x": {"expr": x},
                "y": 70,
            },
            "encoding": {
                "text": {
                    "value": {
                        "expr": f"isValid(datum.cmp{n}_label) && "
                        f"datum.cmp{n}_label != '' && isValid({f}) ? {signed} + ' ' + "
                        f"datum.cmp{n}_label : ''"
                    }
                },
                "color": {
                    "condition": [
                        {"test": f"isValid({f}) && {f} > 0", "value": up},
                        {"test": f"isValid({f}) && {f} < 0", "value": down},
                    ],
                    "value": GREY,
                },
            },
        }

    cmps = (
        [cmp_text(1, "6", "left"), cmp_text(2, "width - 6", "right")]
        if n_cmp == 2
        else [
            cmp_text(1, "6", "left"),
            cmp_text(2, "width * 0.36", "left"),
            cmp_text(3, "width * 0.68", "left"),
        ]
    )

    def cmp_row(n: int, y: int) -> list[dict]:
        row = cmp_text(n, "width / 2 + 95" if compact else "width - 6", "right")
        f = f"datum.cmp{n}"
        signed = (
            f"(isValid({f}) ? (({f}) > 0 ? '▲ ' : ({f}) < 0 ? '▼ ' : '▪ ') + "
            f"format(abs({f}), datum.cmp_fmt) + datum.cmp_unit : '')"
        )
        show = f"isValid(datum.cmp{n}_label) && datum.cmp{n}_label != '' && isValid({f})"
        row["mark"]["y"] = y
        row["encoding"]["text"] = {"value": {"expr": f"{show} ? {signed} : ''"}}
        label = {
            "mark": {
                "type": "text",
                "align": "left",
                "baseline": "top",
                "fontSize": size,
                "color": "#4a5568",
                "x": {"expr": "width / 2 - 95"} if compact else 6,
                "y": y,
            },
            "encoding": {
                "text": {"value": {"expr": f"{show} ? '{label_prefix}' + datum.cmp{n}_label : ''"}}
            },
        }
        return [label, row]

    notes_y = (126, 140) if stacked else (94, 109)
    if stacked:
        y0, dy = (82, 19) if center_head else (66, 18)
        cmps = [*cmp_row(1, y0), *cmp_row(2, y0 + dy), *cmp_row(3, y0 + 2 * dy)]
    hx, ha, hd = ({"expr": "width / 2"}, "center", 5) if center_head else (6, "left", 0)

    def note(field: str, y: int) -> dict:
        return {
            "mark": {
                "type": "text",
                "align": "center" if center_notes else "left",
                "baseline": "top",
                "fontSize": 10,
                "color": "#888",
                "x": {"expr": "width / 2"} if center_notes else 6,
                "y": y,
            },
            "encoding": {"text": {"field": field}},
        }

    return _base(
        transform=[{"filter": f"datum.kpi == '{kpi}'"}],
        layer=[
            {
                "mark": {
                    "type": "text",
                    "align": ha,
                    "baseline": "top",
                    "fontSize": 11 + hd,
                    "fontWeight": "bold",
                    "color": "#666",
                    "x": hx,
                    "y": 4,
                },
                "encoding": {"text": {"value": {"expr": "upper(datum.title)"}}},
            },
            {
                "mark": {
                    "type": "text",
                    "align": ha,
                    "baseline": "top",
                    "fontSize": 30 + hd,
                    "fontWeight": "bold",
                    "color": color,
                    "x": hx,
                    "y": 24 + hd,
                },
                "encoding": {
                    "text": {
                        "value": {
                            "expr": "isValid(datum.value) ? "
                            "format(datum.value, datum.value_fmt) "
                            f": '{MISSING}'"
                        }
                    }
                },
            },
            *cmps,
            *([note("note1", notes_y[0]), note("note2", notes_y[1])] if notes else []),
        ],
    )


def kpi_row(cards: list[dict], gap: int = 10) -> dict:
    """Ghép nhiều thẻ kpi_card vào 1 widget chia đều bề ngang (lưới Lakeview chỉ 6 cột ->
    5 thẻ không chia đều được). Mỗi thẻ: nền trắng bo góc, viền mảnh như widget."""
    import re

    n = len(cards)
    layers = []
    for i, card in enumerate(cards):
        x0, cw = f"(width * {i} / {n})", f"(width / {n})"
        layers.append(
            {
                "mark": {
                    "type": "rect",
                    "color": "white",
                    "stroke": "#e2e5ea",
                    "cornerRadius": 8,
                    "x": {"expr": f"{x0} + {gap / 2}"},
                    "x2": {"expr": f"{x0} + {cw} - {gap / 2}"},
                    "y": 0,
                    "y2": {"expr": "height"},
                },
                "data": {"values": [{}]},
            }
        )
        for lay in card["layer"]:
            m = dict(lay["mark"])
            x = m.get("x", 0)
            if isinstance(x, dict):
                e = re.sub(r"\bwidth\b", f"({cw} - {gap})", x["expr"])
                m["x"] = {"expr": f"{x0} + {gap / 2} + {e}"}
            else:
                m["x"] = {"expr": f"{x0} + {gap / 2} + {x}"}
            m["y"] = {"expr": f"{m.get('y', 0)} + 14"}
            layers.append({"transform": card["transform"], "mark": m, "encoding": lay["encoding"]})
    return _base(layer=layers, config={"view": {"fill": None, "stroke": None}})


def stat_tile(
    field: str, title: str, color: str, fmt: str = ",.0f", sub: str | None = None
) -> dict:
    """Ô 1 số (vd FX) cùng kiểu thẻ KPI center_head: tiêu đề in hoa xám, số lớn đậm căn
    giữa, dòng phụ nhỏ."""
    return _base(
        layer=[
            {
                "mark": {
                    "type": "text",
                    "align": "center",
                    "baseline": "top",
                    "fontSize": 14,
                    "fontWeight": "bold",
                    "color": "#666",
                    "x": {"expr": "width / 2"},
                    "y": 2,
                },
                "encoding": {"text": {"value": title.upper()}},
            },
            {
                "mark": {
                    "type": "text",
                    "align": "center",
                    "baseline": "top",
                    "fontSize": 28,
                    "fontWeight": "bold",
                    "color": color,
                    "x": {"expr": "width / 2"},
                    "y": 24,
                },
                "encoding": {
                    "text": {
                        "value": {
                            "expr": f"isValid(datum.{field}) ? "
                            f"format(datum.{field}, '{fmt}') : '{MISSING}'"
                        }
                    }
                },
            },
            *(
                [
                    {
                        "mark": {
                            "type": "text",
                            "align": "center",
                            "baseline": "top",
                            "fontSize": 12,
                            "color": "#718096",
                            "x": {"expr": "width / 2"},
                            "y": 74,
                        },
                        "encoding": {"text": {"value": sub}},
                    }
                ]
                if sub
                else []
            ),
        ]
    )


def product_table(
    label: str,
    level: str,
    cols: list[tuple[str, str, str]],
    rename: dict[str, str] | None = None,
    accent: str = "#27ae60",
) -> dict:
    """Bảng phân cấp (Deposit Balance by Product) vẽ bằng Vega-Lite để chỉnh được font / màu:
    dòng nhóm (level 1) chữ to đậm màu `accent` trên nền nhạt, dòng con thụt lề, dòng tổng
    (level 0) đậm. cols: (cột, tiêu đề, định dạng d3); tiêu đề bắt đầu '+/-' -> số có dấu
    xanh / đỏ. `rename`: đổi tên hiển thị nhóm (chỉ hiển thị, không đổi dữ liệu)."""
    rename = rename or {}
    name = "trim(datum." + label + ")"
    for k, v in rename.items():
        name = f"({name} == '{k}' ? '{v}' : {name})"
    row_h, head_h = 30, 34
    y = f"{head_h} + (datum._r - 1) * {row_h}"
    xs = [0.34 + 0.66 * i / len(cols) for i in range(1, len(cols) + 1)]  # mép phải từng cột

    def cell(col: str, fmt: str, xr: float, signed: bool) -> dict:
        f = f"datum.{col}"
        txt = (
            f"isValid({f}) ? ({f} > 0 ? '+' : '') + format({f}, '{fmt}') : '–'"
            if signed
            else f"isValid({f}) ? format({f}, '{fmt}') : '–'"
        )
        color = (
            {
                "condition": [
                    {"test": f"{f} > 0", "value": GREEN},
                    {"test": f"{f} < 0", "value": RED},
                ],
                "value": GREY,
            }
            if signed
            else {"condition": {"test": f"datum.{level} == 1", "value": accent}, "value": "#1a202c"}
        )
        return {
            "mark": {
                "type": "text",
                "align": "right",
                "baseline": "middle",
                "x": {"expr": f"width * {xr} - 10"},
                "y": {"expr": f"{y} + {row_h / 2}"},
            },
            "encoding": {
                "text": {"value": {"expr": txt}},
                "color": color,
                "size": {"condition": {"test": f"datum.{level} <= 1", "value": 15}, "value": 13},
                "fontWeight": {
                    "condition": {"test": f"datum.{level} <= 1", "value": "bold"},
                    "value": "normal",
                },
            },
        }

    def split(layer: dict) -> list[dict]:
        """fontWeight / size không encode được -> tách lớp: dòng nhóm/tổng đậm 15, dòng con 13."""
        out = []
        for test, size, weight in (
            (f"datum.{level} <= 1", 15, "bold"),
            (f"datum.{level} == 2", 13, "normal"),
        ):
            enc = {k: v for k, v in layer["encoding"].items() if k not in ("size", "fontWeight")}
            out.append(
                {
                    "transform": [{"filter": test}],
                    "mark": {**layer["mark"], "fontSize": size, "fontWeight": weight},
                    "encoding": enc,
                }
            )
        return out

    heads = [
        {
            "mark": {
                "type": "text",
                "align": "left" if i == 0 else "right",
                "baseline": "middle",
                "fontSize": 13,
                "fontWeight": "bold",
                "color": "#4a5568",
                "y": head_h / 2,
                "x": {"expr": "10" if i == 0 else f"width * {xs[i - 1]} - 10"},
            },
            "encoding": {"text": {"value": t}},
        }
        for i, t in enumerate(["Product"] + [c[1] for c in cols])
    ]
    return _base(
        transform=[
            {"window": [{"op": "row_number", "as": "_r"}]},
            {"calculate": name, "as": "_name"},
        ],
        layer=[
            {
                "data": {"values": [{}]},  # nền hàng tiêu đề
                "mark": {
                    "type": "rect",
                    "color": "#eef2f5",
                    "cornerRadius": 6,
                    "x": 0,
                    "x2": {"expr": "width"},
                    "y": 0,
                    "y2": head_h,
                },
            },
            {
                "mark": {
                    "type": "rect",
                    "x": 0,
                    "x2": {"expr": "width"},
                    "y": {"expr": y},
                    "y2": {"expr": f"{y} + {row_h}"},
                },
                "encoding": {
                    "color": {
                        "condition": [
                            {"test": f"datum.{level} == 1", "value": "#e8f6ee"},
                            {"test": f"datum.{level} == 0", "value": "#eef2f5"},
                        ],
                        "value": "white",
                    },
                    "stroke": {"value": "#e6e9ee"},
                    "strokeWidth": {"value": 0.6},
                },
            },
            *heads,
            *split(
                {
                    "mark": {
                        "type": "text",
                        "align": "left",
                        "baseline": "middle",
                        "x": {"expr": f"datum.{level} == 2 ? 30 : 10"},
                        "y": {"expr": f"{y} + {row_h / 2}"},
                    },
                    "encoding": {
                        "text": {"field": "_name"},
                        "color": {
                            "condition": {"test": f"datum.{level} == 1", "value": accent},
                            "value": "#1a202c",
                        },
                        "size": {
                            "condition": {"test": f"datum.{level} <= 1", "value": 15},
                            "value": 13,
                        },
                        "fontWeight": {
                            "condition": {"test": f"datum.{level} <= 1", "value": "bold"},
                            "value": "normal",
                        },
                    },
                }
            ),
            *[
                x
                for i, (c, t, f) in enumerate(cols)
                for x in split(cell(c, f, xs[i], t.startswith("+/-")))
            ],
        ],
        config={"view": {"fill": None, "stroke": None}},
    )


# ---------------------------------------------------------------- gauge (Deposit)
def gauge(color: str, field: str = "pct") -> dict:
    """Đồng hồ bán nguyệt % hoàn thành chỉ tiêu (1 cột `field`), co giãn theo ô widget.
    Cung kẹp trong [0, 120]%, số ở giữa là giá trị thật (có thể âm / > 100). NULL -> '–'."""
    r = "min(width / 2 - 10, height - 34)"  # bán kính
    cy = "height - 22"  # tâm (đáy cung)
    clamp = f"clamp(isValid(datum.{field}) ? datum.{field} : 0, 0, 120)"
    arc = {
        "type": "arc",
        "innerRadius": {"expr": f"{r} * 0.70"},
        "outerRadius": {"expr": r},
        "theta": {"expr": "-PI / 2"},
        "y": {"expr": cy},
        "cornerRadius": 3,
    }
    return _base(
        layer=[
            {"mark": {**arc, "theta2": {"expr": "PI / 2"}, "color": "#eceff3"}},
            {"mark": {**arc, "theta2": {"expr": f"-PI / 2 + PI * {clamp} / 120"}, "color": color}},
            {
                "mark": {
                    "type": "text",
                    "fontWeight": "bold",
                    "color": color,
                    "baseline": "alphabetic",
                    "fontSize": {"expr": f"max(14, {r} * 0.34)"},
                    "y": {"expr": f"{cy} - 4"},
                },
                "encoding": {
                    "text": {
                        "value": {
                            "expr": f"isValid(datum.{field}) ? "
                            f"format(datum.{field}, '.1f') + '%' "
                            f": '{MISSING}'"
                        }
                    }
                },
            },
            {
                "mark": {
                    "type": "text",
                    "fontSize": 10,
                    "color": "#999",
                    "baseline": "top",
                    "y": {"expr": f"{cy} + 6"},
                    "x": {"expr": f"width / 2 - {r} * 0.85"},
                    "text": "0%",
                }
            },
            {
                "mark": {
                    "type": "text",
                    "fontSize": 10,
                    "color": "#999",
                    "baseline": "top",
                    "y": {"expr": f"{cy} + 6"},
                    "x": {"expr": f"width / 2 + {r} * 0.85"},
                    "text": "120%",
                }
            },
        ]
    )


# ---------------------------------------------------------------- combo 2 trục
def dual_axis_combo(
    x: str,
    bar: str,
    line: str,
    bar_title: str,
    line_title: str,
    bar_color: str,
    line_color: str,
    x_sort: str | None = "ascending",
    bar_fmt: str = ",.0f",
    line_fmt: str = ".2f",
    glossy: bool = False,
) -> dict:
    """Cột (trục trái) + đường có điểm (trục phải), nhãn số trên cột và trên điểm.
    Native combo có 'Enable dual axis' -> chỉ dùng spec này khi cần nhãn / kiểu như gốc."""
    xe = {"field": x, "type": "ordinal", "title": None, "sort": x_sort, "axis": {"labelAngle": 0}}
    return _base(
        encoding={"x": xe},
        layer=(
            [
                {
                    "layer": [
                        *(
                            [
                                {
                                    "mark": {
                                        "type": "bar",
                                        "cornerRadiusEnd": GLOSSY_RADIUS,
                                        "width": {"band": 0.6},
                                        **SHADOW,
                                    },
                                    "encoding": {"y": {"field": bar, "type": "quantitative"}},
                                }
                            ]
                            if glossy
                            else []
                        ),
                        {
                            "mark": {
                                "type": "bar",
                                "color": glossy_fill(bar_color) if glossy else bar_color,
                                "cornerRadiusEnd": GLOSSY_RADIUS if glossy else 2,
                                "width": {"band": 0.6},
                                "tooltip": True,
                            },
                            "encoding": {
                                "y": {
                                    "field": bar,
                                    "type": "quantitative",
                                    "title": bar_title,
                                    "axis": {"titleColor": bar_color},
                                }
                            },
                        },
                        # nhãn số ở chân cột (không đè nhãn của đường tỷ lệ phía trên)
                        {
                            "mark": {
                                "type": "text",
                                "baseline": "bottom",
                                "dy": -6,
                                "fontSize": 10,
                                "color": "white",
                                "fontWeight": "bold",
                            },
                            "encoding": {
                                "y": {"datum": 0, "type": "quantitative"},
                                "text": {"field": bar, "format": bar_fmt},
                            },
                        },
                    ]
                },
                {
                    "layer": [
                        {
                            "mark": {
                                "type": "line",
                                "color": line_color,
                                "strokeWidth": 2.5,
                                "point": {"filled": True, "size": 50, "color": line_color},
                                "tooltip": True,
                            },
                            "encoding": {
                                "y": {
                                    "field": line,
                                    "type": "quantitative",
                                    "title": line_title,
                                    "scale": {"zero": False, "padding": 30},
                                    "axis": {"orient": "right", "titleColor": line_color},
                                }
                            },
                        },
                        # nhãn của đường có viền trắng (lớp chữ trắng dày bên dưới)
                        # -> đọc được trên cột
                        *[
                            {
                                "mark": {
                                    "type": "text",
                                    "dy": -12,
                                    "fontSize": 10,
                                    "fontWeight": "bold",
                                    **style,
                                },
                                "encoding": {
                                    "y": {
                                        "field": line,
                                        "type": "quantitative",
                                        "scale": {"zero": False, "padding": 30},
                                        "axis": {"orient": "right"},
                                    },
                                    "text": {"field": line, "format": line_fmt},
                                },
                            }
                            for style in (
                                {
                                    "color": "white",
                                    "stroke": "white",
                                    "strokeWidth": 4,
                                    "strokeJoin": "round",
                                },
                                {"color": line_color},
                            )
                        ],
                    ]
                },
            ]
            if not glossy
            else _glossy_combo_layers(
                bar, line, bar_title, line_title, bar_color, line_color, bar_fmt, line_fmt
            )
        ),
        resolve={"scale": {"y": "independent"}},
    )


def _glossy_combo_layers(
    bar: str,
    line: str,
    bar_title: str,
    line_title: str,
    bar_color: str,
    line_color: str,
    bar_fmt: str,
    line_fmt: str,
) -> list[dict]:
    """Kiểu ảnh mẫu 'Hourly count': cột gradient bo tròn + bóng, số đen đậm trên đầu cột,
    đường nét đứt vàng-xanh dạng bậc, số của đường màu đỏ."""
    ys = {
        "field": line,
        "type": "quantitative",
        "title": line_title,
        "scale": {"zero": False, "padding": 30},
        "axis": {"orient": "right", "titleColor": "#718096", "grid": False},
    }
    yb = {
        "field": bar,
        "type": "quantitative",
        "title": bar_title,
        "scale": {"zero": True, "padding": 22},
        "axis": {"tickCount": 4},
    }
    return [
        {
            "layer": [
                {
                    "mark": {
                        "type": "bar",
                        "cornerRadiusEnd": GLOSSY_RADIUS,
                        "width": {"band": 0.42},
                        **SHADOW,
                    },
                    "encoding": {"y": yb},
                },
                {
                    "mark": {
                        "type": "bar",
                        "color": glossy_fill(bar_color),
                        "cornerRadiusEnd": GLOSSY_RADIUS,
                        "width": {"band": 0.42},
                        "stroke": _shade(bar_color, -0.15),
                        "strokeWidth": 0.6,
                        "tooltip": True,
                    },
                    "encoding": {"y": yb},
                },
                {
                    "mark": {
                        "type": "text",
                        "baseline": "bottom",
                        "dy": -5,
                        "fontSize": 12,
                        "fontWeight": 700,
                        "color": "#1a202c",
                    },
                    "encoding": {"y": yb, "text": {"field": bar, "format": bar_fmt}},
                },
            ]
        },
        {
            "layer": [
                {
                    "mark": {
                        "type": "line",
                        "color": line_color,
                        "strokeWidth": 3,
                        "strokeDash": [7, 5],
                        "strokeCap": "round",
                        "interpolate": "step",
                        "tooltip": True,
                    },
                    "encoding": {"y": ys},
                },
                *[
                    {
                        "mark": {
                            "type": "text",
                            "dy": 13,
                            "fontSize": 11,
                            "fontWeight": 700,
                            **style,
                        },
                        "encoding": {"y": ys, "text": {"field": line, "format": line_fmt}},
                    }
                    for style in (
                        {
                            "color": "white",
                            "stroke": "white",
                            "strokeWidth": 4,
                            "strokeJoin": "round",
                        },
                        {"color": "#e53e3e"},
                    )
                ],
            ]
        },
    ]


# ---------------------------------------------------------------- stacked + total line
def stacked_with_total(
    x: str, series: str, value: str, colors: dict[str, str], total_color: str = "#7f7f7f"
) -> dict:
    """Card New Acquisition: cột xếp chồng theo kênh + đường Total nét đứt (như Chart.js)."""
    return _base(
        encoding={"x": {"field": x, "type": "ordinal", "title": None, "axis": {"labelAngle": 0}}},
        layer=[
            {
                "mark": {"type": "bar", "width": {"band": 0.7}, "tooltip": True},
                "encoding": {
                    "y": {
                        "field": value,
                        "type": "quantitative",
                        "aggregate": "sum",
                        "title": None,
                        "stack": "zero",
                    },
                    "color": {
                        "field": series,
                        "type": "nominal",
                        "title": None,
                        "scale": {"domain": list(colors), "range": list(colors.values())},
                    },
                },
            },
            {
                "transform": [
                    {"aggregate": [{"op": "sum", "field": value, "as": "_total"}], "groupby": [x]}
                ],
                "layer": [
                    {
                        "mark": {
                            "type": "line",
                            "strokeDash": [6, 4],
                            "strokeWidth": 2,
                            "color": total_color,
                        },
                        "encoding": {"y": {"field": "_total", "type": "quantitative"}},
                    },
                    {
                        "mark": {"type": "text", "dy": -8, "fontSize": 10, "color": "#444"},
                        "encoding": {
                            "y": {"field": "_total", "type": "quantitative"},
                            "text": {"field": "_total", "format": ",.0f"},
                        },
                    },
                ],
            },
        ],
    )


# ---------------------------------------------------------------- 2 năm x xếp chồng
def grouped_stacked_years(
    month: str, year: str, stack: str, value: str, colors: dict[str, str], series: str | None = None
) -> dict:
    """Deposit 'Monthly Ending Balance - Year Comparison': mỗi tháng 2 cột (năm trước / năm
    nay, xOffset), mỗi cột xếp chồng theo lớp sản phẩm. `colors` theo `stack`; năm trước
    nhạt hơn (opacity)."""
    months = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
    extra = {}
    if series:  # dataset gộp 'lớp + năm' trong 1 cột (vd '1-CASA this year') -> tách
        extra["transform"] = [
            {"calculate": f"split(datum.{series}, ' ')[0]", "as": stack},
            {
                "calculate": f"indexof(datum.{series}, 'this year') >= 0 ? 'This year' "
                f": 'Last year'",
                "as": year,
            },
        ]
    return _base(
        **extra,
        mark={"type": "bar", "tooltip": True},
        encoding={
            "x": {
                "field": month,
                "type": "ordinal",
                "sort": months,
                "title": None,
                "axis": {"labelAngle": 0},
            },
            "xOffset": {"field": year, "type": "ordinal", "sort": "ascending"},
            "y": {
                "field": value,
                "type": "quantitative",
                "aggregate": "sum",
                "stack": "zero",
                "title": "Ending Balance (K USD)",
            },
            "color": {
                "field": stack,
                "type": "nominal",
                "title": None,
                "scale": {"domain": list(colors), "range": list(colors.values())},
            },
            "opacity": {
                "field": year,
                "type": "ordinal",
                "title": "Year",
                "scale": {"range": [0.45, 1.0]},
            },
        },
    )


# ---------------------------------------------------------------- cột / đường đơn giản
def bars(
    x: str,
    value: str,
    series: str | None = None,
    colors: dict[str, str] | None = None,
    color: str = "#4472c4",
    layout: str = "group",
    horizontal: bool = False,
    labels: bool = False,
    fmt: str = ",.0f",
    sort_desc: bool = False,
    x_title: str | None = None,
    y_title: str | None = None,
    glossy: bool = False,
    big: bool = False,
) -> dict:
    """Cột thường / nhóm (xOffset) / xếp chồng theo `series`, tuỳ chọn ngang + nhãn số.
    Thay widget bar native để cùng style (Calibri, lưới nhạt, legend dưới)."""
    cat = {
        "field": x,
        "type": "ordinal",
        "title": x_title,
        "sort": "-y" if sort_desc and not horizontal else ("-x" if sort_desc else "ascending"),
        "axis": {"labelAngle": 0, "labelLimit": 140},
    }
    val = {
        "field": value,
        "type": "quantitative",
        "aggregate": "sum",
        "title": y_title,
        "stack": "zero" if layout == "stack" else None,
    }
    if glossy:
        val["axis"] = {
            "tickCount": 5,
            **({"labelFontSize": 14, "titleFontSize": 13} if big else {}),
        }
    enc = {"y": cat, "x": val} if horizontal else {"x": cat, "y": val}
    mark = {"type": "bar", "tooltip": True}
    if series:
        sc = (
            {"domain": list(colors), "range": list(colors.values())}
            if colors
            else {"range": SERIES}
        )
        enc["color"] = {"field": series, "type": "nominal", "title": None, "scale": sc}
        if layout == "group":
            enc["yOffset" if horizontal else "xOffset"] = {"field": series}
    else:
        mark["color"] = glossy_fill(color, horizontal) if glossy else color
    layers = [{"mark": mark, "encoding": enc}]
    if glossy:
        mark.update({"cornerRadiusEnd": GLOSSY_RADIUS})
        if not series or layout != "group":
            mark["width" if not horizontal else "height"] = {
                "band": 0.42 if series else 0.55 if horizontal else 0.62
            }
        if series and layout == "stack":  # đoạn xếp chồng: viền trắng mảnh cho nhã
            mark.update({"stroke": "#ffffff", "strokeWidth": 1, "cornerRadiusEnd": 3})
            if colors:  # thứ tự chồng theo domain: nhóm cuối (nặng nhất) nằm dưới đáy
                enc["order"] = {"field": "_ord", "type": "quantitative", "sort": "descending"}
        shadow = {**mark, **SHADOW, "tooltip": False}
        layers.insert(
            0, {"mark": shadow, "encoding": {k: v for k, v in enc.items() if k not in ("color",)}}
        )
    if labels and (not series or layout == "group"):
        lab = {
            "type": "text",
            "fontSize": 15 if big else 11 if glossy else 10,
            "color": "#2d3748",
            "fontWeight": "bold" if glossy else "normal",
        }
        lab.update({"align": "left", "dx": 3} if horizontal else {"baseline": "bottom", "dy": -3})
        lenc = {k: v for k, v in enc.items() if k != "color"}
        lenc["text"] = {"field": value, "aggregate": "sum", "format": fmt}
        layers.append({"mark": lab, "encoding": lenc})
    if "order" in enc:
        return _base(
            config=BIG_TEXT if big else None,
            transform=[
                {"calculate": f"indexof({json.dumps(list(colors))}, datum.{series})", "as": "_ord"}
            ],
            layer=layers,
        )
    return _base(config=BIG_TEXT if big else None, layer=layers)


def line(
    x: str,
    value: str,
    color: str = "#4472c4",
    y_title: str | None = None,
    labels: bool = True,
    fmt: str = ",.0f",
) -> dict:
    """Đường có điểm + nhãn số (thay widget line native)."""
    enc = {
        "x": {"field": x, "type": "ordinal", "title": None, "axis": {"labelAngle": 0}},
        "y": {
            "field": value,
            "type": "quantitative",
            "title": y_title,
            "scale": {"zero": False, "padding": 20},
        },
    }
    layers = [
        {
            "mark": {
                "type": "line",
                "color": color,
                "strokeWidth": 2.5,
                "tooltip": True,
                "point": {"filled": True, "size": 45, "color": color},
            },
            "encoding": enc,
        }
    ]
    if labels:
        layers.append(
            {
                "mark": {"type": "text", "dy": -10, "fontSize": 10, "color": color},
                "encoding": {**enc, "text": {"field": value, "format": fmt}},
            }
        )
    return _base(layer=layers)


# ---------------------------------------------------------------- donut
def donut(
    category: str,
    value: str,
    colors: dict[str, str] | None = None,
    center: str | None = None,
    palette: list[str] | None = None,
    glossy: bool = False,
    big: bool = False,
) -> dict:
    """Donut có % ở giữa = tỷ trọng lát `center` (mặc định lát đầu tiên trong `colors`).
    Không truyền `colors` -> bảng màu chung SERIES, % giữa là lát lớn nhất."""
    if colors:
        first = center or next(iter(colors))
        sc = {"domain": list(colors), "range": list(colors.values())}
        pick = [{"filter": f"datum.{category} == '{first}'"}]
    else:
        first, sc = None, {"range": palette or SERIES}
        pick = [
            {
                "window": [{"op": "row_number", "as": "_rk"}],
                "sort": [{"field": value, "order": "descending"}],
            },
            {"filter": "datum._rk == 1"},
        ]
    return _base(
        config=BIG_TEXT if big else None,
        transform=[
            {"joinaggregate": [{"op": "sum", "field": value, "as": "_tot"}]},
            {"calculate": f"datum.{value} / datum._tot", "as": "_share"},
        ],
        layer=[
            {
                "mark": {
                    "type": "arc",
                    "innerRadius": {"expr": f"min(width, height) * {0.33 if big else 0.30}"},
                    "outerRadius": {"expr": "min(width, height) * 0.42"},
                    "tooltip": True,
                    **(
                        {
                            "padAngle": 0.015,
                            "cornerRadius": 4,
                            "stroke": "white",
                            "strokeWidth": 1.5,
                        }
                        if glossy
                        else {}
                    ),
                },
                "encoding": {
                    "theta": {"field": value, "type": "quantitative", "stack": True},
                    "color": {
                        "field": category,
                        "type": "nominal",
                        "title": None,
                        "scale": sc,
                        "legend": {
                            "orient": "bottom",
                            "columns": 2,
                            "labelLimit": 160,
                            **({"labelFontSize": 14, "symbolSize": 120} if big else {}),
                        },
                    },
                    "order": {"field": category, "sort": "ascending"},
                },
            },
            {
                "transform": pick,
                "mark": {
                    "type": "text",
                    "fontSize": 28 if big else 22 if glossy else 16,
                    "fontWeight": "bold",
                    "color": colors[first] if colors else ("#1a202c" if glossy else "#333"),
                    **({"dy": -9 if big else -6} if glossy else {}),
                },
                "encoding": {"text": {"field": "_share", "format": ".1%"}},
            },
            *(
                [
                    {
                        "transform": pick,
                        "mark": {
                            "type": "text",
                            "fontSize": 15 if big else 11,
                            "fontWeight": 600,
                            "color": "#718096",
                            "dy": 22 if big else 14,
                        },
                        "encoding": {"text": {"field": category}},
                    }
                ]
                if glossy
                else []
            ),
        ],
    )


# ---------------------------------------------------------------- bảng có màu xanh / đỏ
def signed_table(
    label: str, columns: list[tuple[str, str]], unit: str = "", lower_is_better: bool = False
) -> dict:
    """Bảng so sánh với số tăng xanh / giảm đỏ (ngược lại khi `lower_is_better`, vd tỷ lệ
    nợ quá hạn), NULL '–'. columns: (field, tiêu đề)."""
    up, down = (RED, GREEN) if lower_is_better else (GREEN, RED)
    fold = [c for c, _ in columns]
    titles = {c: t for c, t in columns}
    return _base(
        transform=[
            {"fold": fold, "as": ["_col", "_val"]},
            {
                "calculate": "{"
                + ", ".join(f"'{c}': '{t}'" for c, t in titles.items())
                + "}[datum._col]",
                "as": "_title",
            },
        ],
        mark={"type": "text", "fontSize": 12, "fontWeight": "bold"},
        encoding={
            "y": {
                "field": label,
                "type": "nominal",
                "title": None,
                "sort": None,
                "axis": {"labelFontSize": 12, "labelLimit": 320, "domain": False, "ticks": False},
            },
            "x": {
                "field": "_title",
                "type": "nominal",
                "title": None,
                "sort": [t for _, t in columns],
                "axis": {"orient": "top", "labelAngle": 0, "domain": False, "ticks": False},
            },
            "text": {"value": {"expr": _signed("datum._val", unit, 2 if unit else 0)}},
            "color": {
                "condition": [
                    {"test": "isValid(datum._val) && datum._val > 0", "value": up},
                    {"test": "isValid(datum._val) && datum._val < 0", "value": down},
                ],
                "value": GREY,
            },
        },
        config={"axis": {**STYLE["axis"], "grid": False}},
    )
