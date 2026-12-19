"""Generate the Diggibyte AI Day Hackathon PPTX presentation for DE-057 (Travel Guard 360)."""

from __future__ import annotations

import io
import zipfile
from pathlib import Path
from typing import Iterable

from PIL import Image
from pptx import Presentation
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_SHAPE
from pptx.enum.text import MSO_ANCHOR, PP_ALIGN
from pptx.util import Inches, Pt

# Brand & Palette (Diggibyte AI Day + Travel Guard)
NAVY = RGBColor(13, 21, 38)        # #0D1526
NAVY_MID = RGBColor(26, 50, 93)    # #1A325D
INK = RGBColor(15, 23, 42)         # #0F172A
MUTED = RGBColor(71, 85, 105)      # #475569
LIGHT_BG = RGBColor(244, 246, 250) # #F4F6FA
WHITE = RGBColor(255, 255, 255)
BORDER = RGBColor(226, 232, 240)   # #E2E8F0
RED_ACCENT = RGBColor(255, 54, 33) # #FF3621 (Diggibyte / Databricks accent)
BLUE = RGBColor(37, 99, 235)       # #2563EB
EMERALD = RGBColor(0, 158, 115)    # #009E73
GOLD = RGBColor(200, 155, 60)      # #C89B3C
WARM_BG = RGBColor(255, 253, 247)  # #FFFDF7
WARM_BDR = RGBColor(239, 226, 196) # #EFE2C4

FONT_MAIN = "DM Sans"
FONT_MONO = "DM Mono"

USER_UPLOADS = Path(
    r"C:\Users\JayadheepR\.gemini\antigravity\brain\efe51ea7-c744-4ee5-9a51-5b7a93a45e5a\.user_uploaded"
)
SKILL_ASSETS = Path(r"C:\Users\JayadheepR\.gemini\config\skills\sow-ppt-creator\assets")
OUT_PATH = Path(__file__).resolve().parent / "DE057-Travel-Guard-AI-Day-Hackathon-v2.pptx"

SCREENSHOTS = {
    "master_dag": USER_UPLOADS / "media_1797671205868_4f120908.jpg",
    "bronze_sdp": USER_UPLOADS / "media_1797671542883_85f31a01.jpg",
    "silver_sdp": USER_UPLOADS / "media_1797671584232_3cdf7bca.jpg",
    "gold_sdp": USER_UPLOADS / "media_1797671609687_2c364108.jpg",
    "dash2_top": USER_UPLOADS / "media_1797671227562_87461f59.jpg",
    "dash2_bottom": USER_UPLOADS / "media_1797671242845_d0afad3e.jpg",
    "dash1_exec": USER_UPLOADS / "media_1797671267093_aa5e7c57.png",
    "dash1_recon": USER_UPLOADS / "media_1797671280158_80381069.png",
    "genie": USER_UPLOADS / "media_1797671314678_1ed9a6d7.png",
    "triage_app": USER_UPLOADS / "media_1797671351247_daf22597.jpg",
}


def _extract_diggibyte_logo() -> io.BytesIO:
    tpl = SKILL_ASSETS / "SOW_template.pptx"
    with zipfile.ZipFile(tpl, "r") as zf:
        return io.BytesIO(zf.read("ppt/media/image1.png"))


def _set_bg(slide, color: RGBColor) -> None:
    bg = slide.background
    fill = bg.fill
    fill.solid()
    fill.fore_color.rgb = color


def _add_rect(slide, x: float, y: float, w: float, h: float, fill: RGBColor, border: RGBColor | None = None, rounded: bool = True):
    shape_type = MSO_SHAPE.ROUNDED_RECTANGLE if rounded else MSO_SHAPE.RECTANGLE
    shp = slide.shapes.add_shape(shape_type, Inches(x), Inches(y), Inches(w), Inches(h))
    if rounded and len(shp.adjustments) > 0:
        shp.adjustments[0] = 0.04
    shp.fill.solid()
    shp.fill.fore_color.rgb = fill
    if border:
        shp.line.color.rgb = border
        shp.line.width = Pt(1.0)
    else:
        shp.line.fill.background()
    return shp


def _add_two_tone_title(slide, eyebrow: str, main_text: str, accent_text: str, page_num: int, logo_bytes: io.BytesIO) -> None:
    _set_bg(slide, LIGHT_BG)

    # Top thin bar accent
    bar = _add_rect(slide, 0, 0, 13.333, 0.06, RED_ACCENT, rounded=False)
    bar.line.fill.background()

    # Logo top-right (respect 4030x896 aspect ~4.5:1 -> 1.8 x 0.4 in)
    logo_bytes.seek(0)
    slide.shapes.add_picture(logo_bytes, Inches(11.15), Inches(0.26), width=Inches(1.75))

    # Eyebrow
    eb = slide.shapes.add_textbox(Inches(0.55), Inches(0.22), Inches(9.5), Inches(0.28))
    tf_e = eb.text_frame
    tf_e.margin_left = tf_e.margin_top = 0
    p_e = tf_e.paragraphs[0]
    r_e = p_e.add_run()
    r_e.text = eyebrow.upper()
    r_e.font.name = FONT_MONO
    r_e.font.size = Pt(9.5)
    r_e.font.bold = True
    r_e.font.color.rgb = GOLD

    # Two-tone Title
    tb = slide.shapes.add_textbox(Inches(0.55), Inches(0.46), Inches(10.3), Inches(0.52))
    tf = tb.text_frame
    tf.word_wrap = True
    tf.margin_left = tf.margin_top = 0
    p = tf.paragraphs[0]
    r1 = p.add_run()
    r1.text = main_text + " "
    r1.font.name = FONT_MAIN
    r1.font.size = Pt(24)
    r1.font.bold = True
    r1.font.color.rgb = INK

    r2 = p.add_run()
    r2.text = accent_text
    r2.font.name = FONT_MAIN
    r2.font.size = Pt(24)
    r2.font.bold = True
    r2.font.color.rgb = RED_ACCENT

    # Footer
    ft = slide.shapes.add_textbox(Inches(0.55), Inches(7.14), Inches(10.5), Inches(0.26))
    tf_f = ft.text_frame
    tf_f.margin_left = tf_f.margin_top = 0
    pf = tf_f.paragraphs[0]
    rf = pf.add_run()
    rf.text = "Diggibyte AI Day Hackathon 2026  |  DE-057: Data Anomaly Triage Service (Travel Edition 57)  |  Jayadheep R"
    rf.font.name = FONT_MONO
    rf.font.size = Pt(8.5)
    rf.font.color.rgb = MUTED

    pg = slide.shapes.add_textbox(Inches(12.25), Inches(7.14), Inches(0.65), Inches(0.26))
    tf_p = pg.text_frame
    tf_p.margin_left = tf_p.margin_top = 0
    pp = tf_p.paragraphs[0]
    pp.alignment = PP_ALIGN.RIGHT
    rp = pp.add_run()
    rp.text = f"{page_num:02d}"
    rp.font.name = FONT_MONO
    rp.font.size = Pt(9)
    rp.font.bold = True
    rp.font.color.rgb = INK


def _add_bullets(slide, x: float, y: float, w: float, h: float, items: Iterable[tuple[str, str]], font_size: float = 11.5) -> None:
    tb = slide.shapes.add_textbox(Inches(x), Inches(y), Inches(w), Inches(h))
    tf = tb.text_frame
    tf.word_wrap = True
    tf.margin_left = tf.margin_right = tf.margin_top = tf.margin_bottom = 0
    for idx, (lead, body) in enumerate(items):
        p = tf.paragraphs[0] if idx == 0 else tf.add_paragraph()
        p.space_after = Pt(6)
        r_dot = p.add_run()
        r_dot.text = "▸ "
        r_dot.font.name = FONT_MAIN
        r_dot.font.size = Pt(font_size)
        r_dot.font.bold = True
        r_dot.font.color.rgb = RED_ACCENT

        if lead:
            r_l = p.add_run()
            r_l.text = lead + " "
            r_l.font.name = FONT_MAIN
            r_l.font.size = Pt(font_size)
            r_l.font.bold = True
            r_l.font.color.rgb = INK

        r_b = p.add_run()
        r_b.text = body
        r_b.font.name = FONT_MAIN
        r_b.font.size = Pt(font_size)
        r_b.font.color.rgb = MUTED


def _fit_image(slide, img_path: Path, box_x: float, box_y: float, box_w: float, box_h: float, frame_bg: RGBColor = WHITE, frame_border: RGBColor = BORDER) -> None:
    """Draw a padded card frame and place image centered preserving exact aspect ratio."""
    _add_rect(slide, box_x, box_y, box_w, box_h, frame_bg, frame_border, rounded=True)
    pad = 0.08
    avail_w = box_w - 2 * pad
    avail_h = box_h - 2 * pad
    with Image.open(img_path) as im:
        iw, ih = im.size
    ratio = iw / ih
    if avail_w / avail_h > ratio:
        draw_h = avail_h
        draw_w = draw_h * ratio
    else:
        draw_w = avail_w
        draw_h = draw_w / ratio
    cx = box_x + (box_w - draw_w) / 2
    cy = box_y + (box_h - draw_h) / 2
    slide.shapes.add_picture(str(img_path), Inches(cx), Inches(cy), width=Inches(draw_w), height=Inches(draw_h))


def build_deck() -> Path:
    prs = Presentation()
    prs.slide_width = Inches(13.333333)
    prs.slide_height = Inches(7.5)
    blank = prs.slide_layouts[6]
    logo_bytes = _extract_diggibyte_logo()

    # =========================================================================
    # SLIDE 1: COVER
    # =========================================================================
    s1 = prs.slides.add_slide(blank)
    divider_art = SKILL_ASSETS / "divider_art.png"
    if divider_art.exists():
        s1.shapes.add_picture(str(divider_art), Inches(0), Inches(0), width=Inches(13.333333), height=Inches(7.5))
    else:
        _set_bg(s1, NAVY)

    # Dark readable overlay card on left
    _add_rect(s1, 0.7, 0.9, 8.6, 5.7, NAVY, RGBColor(51, 65, 85), rounded=True)

    # Pill badge
    badge = _add_rect(s1, 1.1, 1.3, 4.3, 0.38, NAVY_MID, GOLD, rounded=True)
    tf_b = badge.text_frame
    tf_b.vertical_anchor = MSO_ANCHOR.MIDDLE
    pb = tf_b.paragraphs[0]
    pb.alignment = PP_ALIGN.CENTER
    rb = pb.add_run()
    rb.text = "DIGGIBYTE AI DAY HACKATHON · PROBLEM DE-057"
    rb.font.name = FONT_MONO
    rb.font.size = Pt(10)
    rb.font.bold = True
    rb.font.color.rgb = RGBColor(228, 194, 117)

    # Cover title
    tbox = s1.shapes.add_textbox(Inches(1.1), Inches(1.95), Inches(7.8), Inches(2.2))
    tf_t = tbox.text_frame
    tf_t.word_wrap = True
    p1 = tf_t.paragraphs[0]
    r1 = p1.add_run()
    r1.text = "Travel Guard 360:"
    r1.font.name = FONT_MAIN
    r1.font.size = Pt(38)
    r1.font.bold = True
    r1.font.color.rgb = WHITE

    p2 = tf_t.add_paragraph()
    p2.space_before = Pt(4)
    r2 = p2.add_run()
    r2.text = "Data Anomaly Triage Service"
    r2.font.name = FONT_MAIN
    r2.font.size = Pt(36)
    r2.font.bold = True
    r2.font.color.rgb = RED_ACCENT

    p3 = tf_t.add_paragraph()
    p3.space_before = Pt(14)
    r3 = p3.add_run()
    r3.text = (
        "End-to-End Databricks Medallion Lakehouse, Separate Bronze/Silver/Gold SDP Pipelines, "
        "MLflow 3 + UC OTel Tracing, Claude Haiku 5.5 Incident Triage, AI/BI Dashboards, Genie & Travel Guard App"
    )
    r3.font.name = FONT_MAIN
    r3.font.size = Pt(13.5)
    r3.font.color.rgb = RGBColor(203, 213, 225)

    # Meta row
    _add_rect(s1, 1.1, 4.85, 7.8, 1.25, RGBColor(20, 32, 56), RGBColor(51, 65, 85), rounded=True)
    meta = s1.shapes.add_textbox(Inches(1.3), Inches(5.0), Inches(7.4), Inches(1.0))
    tfm = meta.text_frame
    tfm.word_wrap = True
    pm1 = tfm.paragraphs[0]
    rm1 = pm1.add_run()
    rm1.text = "Participant: Jayadheep R   |   Domain: Data Engineering (Travel Edition 57)   |   Catalog: jayadheep_r"
    rm1.font.name = FONT_MAIN
    rm1.font.size = Pt(11.5)
    rm1.font.bold = True
    rm1.font.color.rgb = WHITE
    pm2 = tfm.add_paragraph()
    pm2.space_before = Pt(6)
    rm2 = pm2.add_run()
    rm2.text = "Effort Split: 55% Data Engineering  |  15% Data Science (MLflow 3)  |  15% BI & Genie  |  15% Databricks App"
    rm2.font.name = FONT_MONO
    rm2.font.size = Pt(10)
    rm2.font.color.rgb = RGBColor(228, 194, 117)

    # =========================================================================
    # SLIDE 2: PROBLEM STATEMENT & APPROACH
    # =========================================================================
    s2 = prs.slides.add_slide(blank)
    _add_two_tone_title(s2, "Business Scenario & Problem Scope", "From Fragmented Checks to", "Autonomous Triage", 2, logo_bytes)

    _add_rect(s2, 0.55, 1.15, 5.95, 5.75, WHITE, BORDER)
    h2a = s2.shapes.add_textbox(Inches(0.85), Inches(1.35), Inches(5.3), Inches(0.4))
    p = h2a.text_frame.paragraphs[0]
    r = p.add_run()
    r.text = "Current Enterprise Challenge"
    r.font.name = FONT_MAIN; r.font.size = Pt(16); r.font.bold = True; r.font.color.rgb = INK
    _add_bullets(s2, 0.85, 1.85, 5.35, 4.8, [
        ("Distributed Travel Feeds:", "Operational booking event streams (.jsonl) and partner settlement exports (.csv) across 8 travel partners arrive with no unified quality gate."),
        ("Silent Defects & Blind Spots:", "Teams detect volume surges, missing customer IDs, duplicate replays, schema changes, and late arrivals too late via manual spreadsheets."),
        ("Ambiguous Root Causes:", "Cannot distinguish transient technical lag (freshness SLA delay) from partner payload defects or evolving source schemas."),
        ("Zero Trust Visibility:", "Business & Finance consumers cannot tell whether published Gold tables are TRUSTED or compromised."),
        ("Unsafe Manual Fixes:", "Ad-hoc fixes risk silent data loss or destructive overwrites without audit traceability."),
    ], font_size=11.5)

    _add_rect(s2, 6.8, 1.15, 5.95, 5.75, WARM_BG, WARM_BDR)
    h2b = s2.shapes.add_textbox(Inches(7.1), Inches(1.35), Inches(5.3), Inches(0.4))
    p = h2b.text_frame.paragraphs[0]
    r = p.add_run()
    r.text = "Our Solution: Travel Guard 360 (DE-057)"
    r.font.name = FONT_MAIN; r.font.size = Pt(16); r.font.bold = True; r.font.color.rgb = INK
    _add_bullets(s2, 7.1, 1.85, 5.35, 4.8, [
        ("3 Separate Lakeflow SDPs:", "Bronze (Auto Loader + _rescued_data), Silver (9+ DQ expectations, Auto CDC dedup, zero-loss Quarantine), Gold (Recon, Lineage & Trust Badge)."),
        ("Metadata-Driven Governance:", "ops.pipeline_config centralizes SLA thresholds, Z-score gates, and routing teams without hardcoding rules."),
        ("MLflow 3 + UC @prod Models:", "HuberRegressor volume forecaster + 7-feature IsolationForest detector with Precision/Recall/F1 = 1.000."),
        ("Grounded AI + OTel Traces:", "system.ai.claude-haiku-5-5 summarizes metrics & next safe action ONLY on flagged anomalies, traced in UC Delta tables."),
        ("Human-in-the-Loop App & Alerts:", "Travel Guard 360 FastAPI App + 5-min Alert v2 Outlook notifications + 2 AI/BI Dashboards + Genie Agent."),
    ], font_size=11.5)

    # =========================================================================
    # SLIDE 3: ARCHITECTURE & EFFORT MIX
    # =========================================================================
    s3 = prs.slides.add_slide(blank)
    _add_two_tone_title(s3, "Lakehouse & Intelligence Architecture", "Modular Medallion +", "MLflow 3 Platform", 3, logo_bytes)

    pillars = [
        ("1. Raw Volume Landing", BLUE, [
            "booking_events/*.jsonl (5,399 baseline)",
            "partner_settlements/*.csv (4,279)",
            "reference/ SLA & Partner CSVs",
            "fault_scenarios/ (4 Day-16+ tests)",
            "Seed=42, zero anomaly hint labels",
        ]),
        ("2. Separate Bronze SDP", RGBColor(105, 41, 196), [
            "Auto Loader cloudFiles (JSONL + CSV)",
            "schemaEvolutionMode = 'rescue'",
            "Captures _rescued_data on v1.1 drift",
            "Appends _source_file + SHA-256 hash",
            "Seeds ops.pipeline_config MV",
        ]),
        ("3. Separate Silver SDP", EMERALD, [
            "16 DQ expectations across both feeds",
            "Zero-loss split -> ops.quarantine_records",
            "Auto CDC SCD Type 1 deduplication",
            "195m freshness lag SLA tracking",
            "30+ batch KPIs in ops.batch_dq_metrics",
        ]),
        ("4. Separate Gold & BI", GOLD, [
            "gold.daily_travel_bookings",
            "gold.partner_reconciliation",
            "gold.booking_traceability (Bronze->Gold)",
            "gold.data_trust_status (TRUSTED / HOLD)",
            "2 Dashboards + Genie + 5m Email Alert",
        ]),
    ]
    for i, (title, accent, lines) in enumerate(pillars):
        px = 0.55 + i * 3.1
        _add_rect(s3, px, 1.2, 2.95, 3.6, WHITE, BORDER)
        _add_rect(s3, px, 1.2, 2.95, 0.42, accent, rounded=False)
        tb = s3.shapes.add_textbox(Inches(px + 0.14), Inches(1.25), Inches(2.7), Inches(0.32))
        pr = tb.text_frame.paragraphs[0].add_run()
        pr.text = title; pr.font.name = FONT_MAIN; pr.font.size = Pt(12); pr.font.bold = True; pr.font.color.rgb = WHITE
        _add_bullets(s3, px + 0.14, 1.78, 2.68, 2.9, [("", ln) for ln in lines], font_size=10.2)

    # Bottom Intelligence & App strip
    _add_rect(s3, 0.55, 5.05, 12.2, 1.85, NAVY, NAVY_MID)
    tb_b = s3.shapes.add_textbox(Inches(0.85), Inches(5.2), Inches(11.6), Inches(0.35))
    rb = tb_b.text_frame.paragraphs[0].add_run()
    rb.text = "5. INTELLIGENCE, TRACEABILITY & HUMAN-IN-THE-LOOP APP LAYER"
    rb.font.name = FONT_MONO; rb.font.size = Pt(10.5); rb.font.bold = True; rb.font.color.rgb = RGBColor(228, 194, 117)

    boxes = [
        ("55% Data Engineering", "Auto Loader, 3 Separate SDPs, Auto CDC, Zero-Loss Quarantine, Master File-Arrival DAG"),
        ("15% Data Science", "HuberRegressor + IsolationForest @prod, MLflow 3 UC OTel Traces, claude-haiku-5-5"),
        ("15% Analytics & BI", "2 Multi-Hue Lakeview Dashboards + Curated 11-Table Genie Agent + Outlook Alert v2"),
        ("15% App Development", "Travel Guard 360 FastAPI UI, Record Lineage Search & Audited Safe Approvals"),
    ]
    for i, (k, desc) in enumerate(boxes):
        bx = 0.85 + i * 2.95
        _add_rect(s3, bx, 5.65, 2.8, 1.05, RGBColor(20, 32, 56), RGBColor(71, 85, 105))
        t = s3.shapes.add_textbox(Inches(bx + 0.12), Inches(5.73), Inches(2.55), Inches(0.9))
        tf = t.text_frame; tf.word_wrap = True
        p1 = tf.paragraphs[0].add_run()
        p1.text = k; p1.font.name = FONT_MAIN; p1.font.size = Pt(11); p1.font.bold = True; p1.font.color.rgb = WHITE
        p2 = tf.add_paragraph(); p2.space_before = Pt(3)
        r2 = p2.add_run()
        r2.text = desc; r2.font.name = FONT_MAIN; r2.font.size = Pt(9.2); r2.font.color.rgb = RGBColor(203, 213, 225)

    # =========================================================================
    # SLIDE 4: MASTER ORCHESTRATOR (Screenshot 1)
    # =========================================================================
    s4 = prs.slides.add_slide(blank)
    _add_two_tone_title(s4, "Data Engineering (55%) · Verified Live Orchestration", "Event-Driven Master", "Lakehouse & MLflow 3 DAG", 4, logo_bytes)

    _fit_image(s4, SCREENSHOTS["master_dag"], 0.55, 1.15, 12.2, 4.1, frame_bg=WHITE, frame_border=BORDER)

    _add_rect(s4, 0.55, 5.4, 12.2, 1.5, WHITE, BORDER)
    _add_bullets(s4, 0.8, 5.55, 11.7, 1.25, [
        ("Autonomous End-to-End Flow:", "File Arrival Trigger watches /Volumes/jayadheep_r/bronze/raw_landing/booking_events/ and chains Bronze (52s) -> Silver (1m01s) -> Gold (1m01s) -> MLflow 3 Job (3m04s) -> Parallel Refresh of both Dashboards (31s)."),
        ("Idempotent Retries & Zero Silent Drops:", "Auto CDC deduplicates replay batches automatically; invalid/rescued rows stream to ops.quarantine_records without failing downstream tables or losing payload evidence."),
    ], font_size=11)

    # =========================================================================
    # SLIDE 5: THREE SEPARATE LAKEFLOW SDP PIPELINES (Bronze, Silver, Gold)
    # =========================================================================
    s4b = prs.slides.add_slide(blank)
    _add_two_tone_title(s4b, "Data Engineering (55%) · Isolated Medallion SDP Graphs", "Three Separate Lakeflow", "Bronze, Silver & Gold SDPs", 5, logo_bytes)

    sdp_cards = [
        (
            "1. Bronze SDP (Auto Loader + Rescue)",
            SCREENSHOTS["bronze_sdp"],
            "cloudFiles JSONL/CSV + pipeline_config MV + dim_partners_raw + SHA-256 hash",
        ),
        (
            "2. Silver SDP (DQ Gate + Quarantine Split)",
            SCREENSHOTS["silver_sdp"],
            "Expectations split -> Auto CDC dedup + zero-loss ops.quarantine_records & batch_dq_metrics",
        ),
        (
            "3. Gold SDP (Curated Trust & Traceability)",
            SCREENSHOTS["gold_sdp"],
            "6.5K booking_traceability lineage + 136 partner_reconciliation + 34 data_trust_status",
        ),
    ]
    for idx, (stitle, simg, sdesc) in enumerate(sdp_cards):
        cx = 0.55 + idx * 4.12
        _fit_image(s4b, simg, cx, 1.15, 3.96, 4.35, frame_bg=NAVY, frame_border=BORDER)
        _add_rect(s4b, cx, 5.62, 3.96, 1.28, WHITE, BORDER)
        tb = s4b.shapes.add_textbox(Inches(cx + 0.16), Inches(5.72), Inches(3.64), Inches(1.1))
        tf = tb.text_frame; tf.word_wrap = True
        p1 = tf.paragraphs[0].add_run()
        p1.text = stitle; p1.font.name = FONT_MAIN; p1.font.size = Pt(11.5); p1.font.bold = True; p1.font.color.rgb = INK
        p2 = tf.add_paragraph(); p2.space_before = Pt(4)
        p2_r = p2.add_run()
        p2_r.text = sdesc; p2_r.font.name = FONT_MAIN; p2_r.font.size = Pt(10); p2_r.font.color.rgb = MUTED

    # =========================================================================
    # SLIDE 6: MLFLOW 3 MODELS & AI TRIAGE
    # =========================================================================
    s5 = prs.slides.add_slide(blank)
    _add_two_tone_title(s5, "Data Science & AI Layer (15%)", "Explainable UC @prod Models", "& MLflow 3 Traces", 6, logo_bytes)

    _add_rect(s5, 0.55, 1.15, 5.95, 3.85, WHITE, BORDER)
    t5a = s5.shapes.add_textbox(Inches(0.8), Inches(1.32), Inches(5.4), Inches(0.45))
    r = t5a.text_frame.paragraphs[0].add_run()
    r.text = "1. travel_volume_forecaster@prod (v2)"
    r.font.name = FONT_MONO; r.font.size = Pt(13); r.font.bold = True; r.font.color.rgb = BLUE
    _add_bullets(s5, 0.8, 1.82, 5.4, 3.0, [
        ("Algorithm:", "Outlier-robust HuberRegressor trained cleanly on dq_status = 'PASS' baseline batches."),
        ("4 Design Features:", "day_idx, is_weekend, is_booking_feed, booking_x_weekend — eliminates weekend false alarms."),
        ("Predictions:", "Expected daily volume, next-day forward forecast, and +/-2.8*std upper/lower surge bounds."),
        ("Validated Accuracy:", "Booking MAPE = 2.21% (MAE 7.76 rows) | Settlements MAPE = 3.25% (MAE 9.18 rows)."),
    ], font_size=11)

    _add_rect(s5, 6.8, 1.15, 5.95, 3.85, WHITE, BORDER)
    t5b = s5.shapes.add_textbox(Inches(7.05), Inches(1.32), Inches(5.4), Inches(0.45))
    r = t5b.text_frame.paragraphs[0].add_run()
    r.text = "2. travel_anomaly_detector@prod (v2)"
    r.font.name = FONT_MONO; r.font.size = Pt(13); r.font.bold = True; r.font.color.rgb = RED_ACCENT
    _add_bullets(s5, 7.05, 1.82, 5.4, 3.0, [
        ("Algorithm:", "StandardScaler + IsolationForest (100 trees, contamination 0.05) + SLA rules scoring (0-100)."),
        ("7 Input Signals:", "volume_robust_z (on Huber residual), amount_mean_robust_z, null_rate_ratio, duplicate_rate_ratio, quarantine_rate_pct, schema_drift_flag, freshness_sla_ratio."),
        ("Explainable Output:", "Risk tier (LOW/HIGH/CRITICAL), pattern label, and top 3 ranked quantitative drivers."),
        ("Validated Accuracy:", "Precision = 1.000, Recall = 1.000, F1 = 1.000, FPR = 0.000 (0 baseline false positives)."),
    ], font_size=11)

    _add_rect(s5, 0.55, 5.2, 12.2, 1.7, WARM_BG, WARM_BDR)
    t5c = s5.shapes.add_textbox(Inches(0.8), Inches(5.32), Inches(11.7), Inches(0.35))
    rc = t5c.text_frame.paragraphs[0].add_run()
    rc.text = "MLflow 3.18.2 + Unity Catalog OTel Tracing + Budget-Safe Foundation Model (claude-haiku-5-5)"
    rc.font.name = FONT_MAIN; rc.font.size = Pt(13); rc.font.bold = True; rc.font.color.rgb = INK
    _add_bullets(s5, 0.8, 5.72, 11.7, 1.05, [
        ("Persisted UC Traceability:", "Experiment 3902531701027202 writes OTel spans directly to jayadheep_r.ops.3902531701027202_otel_spans (verified readback on train, scoring & LLM runs)."),
        ("Responsible Budget Guardrail:", "ai_query('system.ai.claude-haiku-5-5') is invoked ONLY on anomalous/DQ-failed batches ($0.00 spend on clean days; 4 total calls on fault demo)."),
    ], font_size=10.8)

    # =========================================================================
    # SLIDE 7: CONTROLLED FAULT RESULTS TABLE
    # =========================================================================
    s6 = prs.slides.add_slide(blank)
    _add_two_tone_title(s6, "Demonstration Proof · Days 1-15 vs Days 16-17", "Happy Path & 4 Controlled", "Fault Injection Outcomes", 7, logo_bytes)

    rows_data = [
        ["Batch & Feed", "Scenario", "Silver DQ & Quarantine Outcome", "Trust Gate", "ML Score (Pattern)", "AI Triage Category"],
        ["2026-12-04..18 (30 batches)", "Happy Path Baseline", "100% PASS; 19+15 baseline dups collapsed cleanly", "TRUSTED", "7.2 – 19.9 (LOW / NORMAL)", "0 AI Calls ($0.00)"],
        ["2026-12-19 · booking_events", "volume_null_spike", "1,162 raw (~3x surge); 248 AIR-INDIGO null rows ($40,505.31)", "HOLD", "92.24 CRITICAL (volume_z=+36.8)", "SOURCE_DATA_DEFECT"],
        ["2026-12-19 · partner_settlements", "dist_and_duplicates", "114 dups collapsed (25.91%); 20 HTL-MARRIOTT bad rows ($9,759.29)", "HOLD", "100.0 CRITICAL (dup=17.3x SLA)", "SOURCE_DATA_DEFECT"],
        ["2026-12-20 · booking_events", "schema_drift (v1.1)", "174 evolved rows (loyalty_tier_v2, total_fare_amt) in _rescued_data", "HOLD", "100.0 CRITICAL (SCHEMA_DRIFT)", "SCHEMA_DRIFT"],
        ["2026-12-20 · partner_settlements", "freshness_breach", "312 clean rows arriving 195.0 min late vs 60m SLA cutoff", "HOLD", "77.63 HIGH (3.25x SLA lag)", "FRESHNESS_DELAY"],
    ]
    tbl_shp = s6.shapes.add_table(len(rows_data), 6, Inches(0.55), Inches(1.2), Inches(12.2), Inches(4.2))
    tbl = tbl_shp.table
    col_w = [2.35, 1.75, 3.35, 0.95, 2.15, 1.65]
    for ci, cw in enumerate(col_w):
        tbl.columns[ci].width = Inches(cw)

    for ri, row in enumerate(rows_data):
        for ci, val in enumerate(row):
            cell = tbl.cell(ri, ci)
            cell.vertical_anchor = MSO_ANCHOR.MIDDLE
            cell.fill.solid()
            if ri == 0:
                cell.fill.fore_color.rgb = NAVY
            elif ri == 1:
                cell.fill.fore_color.rgb = RGBColor(240, 253, 244)
            elif ci == 3 and val == "HOLD":
                cell.fill.fore_color.rgb = RGBColor(254, 226, 226)
            else:
                cell.fill.fore_color.rgb = WHITE if ri % 2 == 0 else RGBColor(248, 250, 252)
            p = cell.text_frame.paragraphs[0]
            r = p.add_run()
            r.text = val
            r.font.name = FONT_MAIN
            r.font.size = Pt(9.8 if ri > 0 else 10.2)
            r.font.bold = (ri == 0 or ci in (0, 3))
            r.font.color.rgb = WHITE if ri == 0 else (RED_ACCENT if (ci == 3 and val == "HOLD") else INK)

    _add_rect(s6, 0.55, 5.6, 12.2, 1.3, NAVY, NAVY_MID)
    _add_bullets(s6, 0.8, 5.75, 11.7, 1.0, [
        ("Key Proof:", "Zero silent data loss — all 442 defective rows & $50,264.60 USD exposure were isolated cleanly with full source payloads while clean baseline data stayed TRUSTED."),
        ("Alerting Verified:", "SQL Alert v2 (3902531701018784) evaluated to TRIGGERED at 14:05:24 IST and emailed jayadheep.r@diggibyte.com via Outlook."),
    ], font_size=11)
    # Fix text color inside dark strip
    for para in s6.shapes[-1].text_frame.paragraphs:
        for idx_r, run in enumerate(para.runs):
            if idx_r > 0:
                run.font.color.rgb = WHITE if idx_r == 1 else RGBColor(203, 213, 225)

    # =========================================================================
    # SLIDE 8: DASHBOARD 2 (Screenshots 2 & 3)
    # =========================================================================
    s7 = prs.slides.add_slide(blank)
    _add_two_tone_title(s7, "Analytics & BI (15%) · Operational Observability", "Dashboard 2: Pipeline Health,", "DQ & Anomaly Operations", 8, logo_bytes)

    _fit_image(s7, SCREENSHOTS["dash2_top"], 0.55, 1.15, 6.0, 4.4)
    _fit_image(s7, SCREENSHOTS["dash2_bottom"], 6.75, 1.15, 6.0, 4.4)

    _add_rect(s7, 0.55, 5.72, 12.2, 1.2, WHITE, BORDER)
    _add_bullets(s7, 0.8, 5.84, 11.7, 0.95, [
        ("Top View (Left):", "Live sparkline KPIs (75.4% DQ Pass Rate on Day 17, 174 schema-drifted rows, Peak Risk Score 100), Anomaly Risk timeline vs 60-pt threshold, and HuberRegressor Upper Surge Bound breach on booking_events."),
        ("Detail View (Right):", "Multi-hue stacked defect signals (Quarantined / Duplicates / Critical Nulls / Schema Drift) + Freshness Arrival Lag visibly spiking to 195m past the 60m SLA line."),
    ], font_size=10.5)

    # =========================================================================
    # SLIDE 9: DASHBOARD 1 (Screenshots 4 & 5)
    # =========================================================================
    s8 = prs.slides.add_slide(blank)
    _add_two_tone_title(s8, "Analytics & BI (15%) · Executive & Finance Ledger", "Dashboard 1: Travel Revenue", "& Partner Reconciliation", 9, logo_bytes)

    _fit_image(s8, SCREENSHOTS["dash1_exec"], 0.55, 1.15, 6.0, 4.4)
    _fit_image(s8, SCREENSHOTS["dash1_recon"], 6.75, 1.15, 6.0, 4.4)

    _add_rect(s8, 0.55, 5.72, 12.2, 1.2, WHITE, BORDER)
    _add_bullets(s8, 0.8, 5.84, 11.7, 0.95, [
        ("Executive Overview (Left):", "Curated Gold travel revenue ($421.57K Day-16 volume surge spike visible immediately), booking lifecycle split, and multi-hue Top Destinations donut."),
        ("Partner Reconciliation & Routes (Right):", "Expected vs Settled Gross across all 8 airlines/hotels/cruises/cars (IndiGo, Emirates, Lufthansa, Marriott, Taj, Accor) + Top 10 Travel Routes ranking."),
    ], font_size=10.5)

    # =========================================================================
    # SLIDE 10: GENIE AGENT (Screenshot 6)
    # =========================================================================
    s9 = prs.slides.add_slide(blank)
    _add_two_tone_title(s9, "Conversational BI · Curated Natural-Language SQL", "Databricks Genie Agent:", "Self-Service Travel & DQ Q&A", 10, logo_bytes)

    _fit_image(s9, SCREENSHOTS["genie"], 0.55, 1.15, 7.9, 5.75)

    _add_rect(s9, 8.65, 1.15, 4.1, 5.75, WHITE, BORDER)
    h9 = s9.shapes.add_textbox(Inches(8.9), Inches(1.35), Inches(3.6), Inches(0.45))
    r9 = h9.text_frame.paragraphs[0].add_run()
    r9.text = "Genie Agent Capabilities"
    r9.font.name = FONT_MAIN; r9.font.size = Pt(15); r9.font.bold = True; r9.font.color.rgb = INK

    _add_bullets(s9, 8.9, 1.9, 3.6, 4.8, [
        ("11 Curated Gold & Ops Tables:", "Bridges revenue/reconciliation business tables with batch DQ, quarantine, anomaly scores, and AI triage incidents."),
        ("Live Example Shown:", "Answered 'Commission profit by partner (USD)' instantly across IndiGo ($37.5K), Marriott ($32.4K), Emirates ($30.5K)."),
        ("Operations Queries Supported:", "'Which batches are on HOLD right now?', 'How much revenue is at risk on 2026-12-19?', 'Trace booking BKG-20261218-005028'."),
        ("Embedded in Dashboards & App:", "Linked via Ask Genie ↗ inside Dashboards 1 & 2 and Travel Guard 360 header."),
    ], font_size=11)

    # =========================================================================
    # SLIDE 11: TRAVEL GUARD 360 APP (Screenshot 7)
    # =========================================================================
    s10 = prs.slides.add_slide(blank)
    _add_two_tone_title(s10, "Application Development (15%) · FastAPI + Tailwind + Chart.js", "Travel Guard 360 App:", "Inspect, Trace & Safely Approve", 11, logo_bytes)

    _fit_image(s10, SCREENSHOTS["triage_app"], 0.55, 1.15, 7.9, 5.75)

    _add_rect(s10, 8.65, 1.15, 4.1, 5.75, WARM_BG, WARM_BDR)
    h10 = s10.shapes.add_textbox(Inches(8.9), Inches(1.35), Inches(3.6), Inches(0.45))
    r10 = h10.text_frame.paragraphs[0].add_run()
    r10.text = "6 Interactive App Views"
    r10.font.name = FONT_MAIN; r10.font.size = Pt(15); r10.font.bold = True; r10.font.color.rgb = INK

    _add_bullets(s10, 8.9, 1.9, 3.6, 4.8, [
        ("Executive Pulse (Shown):", "$50,264.60 USD at risk, 3 Open / 4 incidents, Chart.js volume & surge pulse spiking to 1,602 rows above Upper Bound."),
        ("Incident Triage & AI:", "Inspects Claude Haiku 5.5 summary, 7-feature bar attribution, MLflow 3 trace link, and approves SAFE_DRY_RUN actions."),
        ("Quarantine & DQ:", "Browse raw defective records and formatted JSON _rescued_data payloads."),
        ("Record Traceability:", "Instant booking_id search linking Bronze _source_file + SHA-256 hash to Gold match status."),
        ("Audit & Governance:", "Immutable ops.triage_actions_audit log (ACT-3A974B932E verified)."),
    ], font_size=10.8)

    # =========================================================================
    # SLIDE 12: BUSINESS VALUE, ASSUMPTIONS & ROADMAP
    # =========================================================================
    s11 = prs.slides.add_slide(blank)
    _add_two_tone_title(s11, "Impact, Guardrails & Next Horizon", "Measurable Business Value", "& Honest Limitations", 12, logo_bytes)

    _add_rect(s11, 0.55, 1.15, 5.95, 5.75, WHITE, BORDER)
    h11a = s11.shapes.add_textbox(Inches(0.85), Inches(1.35), Inches(5.3), Inches(0.4))
    ra = h11a.text_frame.paragraphs[0].add_run()
    ra.text = "Quantified Business Value"; ra.font.name = FONT_MAIN; ra.font.size = Pt(16); ra.font.bold = True; ra.font.color.rgb = EMERALD
    _add_bullets(s11, 0.85, 1.88, 5.35, 4.8, [
        ("Financial Protection:", "Blocked $50,264.60 USD in defective AIR-INDIGO null bookings & HTL-MARRIOTT negative settlements before corrupting Gold ledgers."),
        ("Minutes vs Hours MTTR:", "Automated 7-feature attribution + Claude Haiku 5.5 root cause + 5-min Outlook alerts cut manual spreadsheet triage by >90%."),
        ("100% Auditability:", "Every batch keeps SHA-256 source hash, quarantined raw payload, MLflow 3 LLM trace, and operator approval trail."),
        ("Zero Production Exposure:", "100% synthetic seeded generator (41 sample files, 9/9 pytest passing) reproducible on any workspace."),
    ], font_size=11.5)

    _add_rect(s11, 6.8, 1.15, 5.95, 5.75, WHITE, BORDER)
    h11b = s11.shapes.add_textbox(Inches(7.1), Inches(1.35), Inches(5.3), Inches(0.4))
    rb = h11b.text_frame.paragraphs[0].add_run()
    rb.text = "Assumptions, Limitations & Roadmap"; rb.font.name = FONT_MAIN; rb.font.size = Pt(16); rb.font.bold = True; rb.font.color.rgb = RED_ACCENT
    _add_bullets(s11, 7.1, 1.88, 5.35, 4.8, [
        ("Workspace Constraint (Lakebase):", "Lakebase OLTP is disabled on this workspace (LAKEBASE_NOT_ENABLED), so the App queries Serverless SQL Warehouse (669a4420d259b98d)."),
        ("Alerts v2 Cadence:", "Databricks sql_task.alert only accepts legacy v1 alert UUIDs, so Alerts v2 is configured on a 5-min cron (0 */5 * * * ?)."),
        ("File Arrival Trigger:", "Volume File Arrival trigger polls periodically; Master Orchestrator also supports instant DABs CLI/UI execution."),
        ("Next Horizon (Production):", "Sync triage_incidents & booking_traceability into Lakebase Synced Tables for <100ms lookups + automated schema-evolution PR workflow."),
    ], font_size=11.2)

    # =========================================================================
    # SLIDE 12: CLOSING
    # =========================================================================
    s12 = prs.slides.add_slide(blank)
    if divider_art.exists():
        s12.shapes.add_picture(str(divider_art), Inches(0), Inches(0), width=Inches(13.333333), height=Inches(7.5))
    else:
        _set_bg(s12, NAVY)

    _add_rect(s12, 1.1, 1.45, 11.1, 4.6, NAVY, RGBColor(51, 65, 85), rounded=True)
    tc1 = s12.shapes.add_textbox(Inches(1.6), Inches(1.9), Inches(10.1), Inches(1.1))
    p = tc1.text_frame.paragraphs[0]
    r1 = p.add_run(); r1.text = "Thank You · "; r1.font.name = FONT_MAIN; r1.font.size = Pt(40); r1.font.bold = True; r1.font.color.rgb = WHITE
    r2 = p.add_run(); r2.text = "Q&A & Live Demo"; r2.font.name = FONT_MAIN; r2.font.size = Pt(40); r2.font.bold = True; r2.font.color.rgb = RED_ACCENT

    links = [
        ("GitHub Repository:", "https://github.com/JAYADHEEP356R/TRAVEL_ENTERPRISE_LAKEHOUSE_PLATFORM"),
        ("Travel Guard 360 App:", "https://de057-travel-triage-7474644116043573.aws.databricksapps.com"),
        ("MLflow 3 Experiment:", "https://diggibyte.databricks.com/ml/experiments/3902531701027202?o=7474644116043573"),
        ("Genie Space:", "https://diggibyte.databricks.com/genie/rooms/01f1fb7323e4156a8ba91258000ff0ce?o=7474644116043573"),
    ]
    tl = s12.shapes.add_textbox(Inches(1.6), Inches(3.2), Inches(10.1), Inches(2.5))
    tfl = tl.text_frame; tfl.word_wrap = True
    for i, (k, u) in enumerate(links):
        pl = tfl.paragraphs[0] if i == 0 else tfl.add_paragraph()
        pl.space_after = Pt(8)
        rk = pl.add_run(); rk.text = k + " "; rk.font.name = FONT_MAIN; rk.font.size = Pt(12); rk.font.bold = True; rk.font.color.rgb = RGBColor(228, 194, 117)
        ru = pl.add_run(); ru.text = u; ru.font.name = FONT_MONO; ru.font.size = Pt(10.5); ru.font.color.rgb = RGBColor(203, 213, 225)

    OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    prs.save(str(OUT_PATH))
    return OUT_PATH


if __name__ == "__main__":
    out = build_deck()
    print(f"[OK] Generated {out} ({out.stat().st_size:,} bytes)")
