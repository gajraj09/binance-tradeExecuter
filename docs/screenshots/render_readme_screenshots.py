from pathlib import Path

from PIL import Image, ImageDraw, ImageFont


OUT_DIR = Path(__file__).resolve().parent
W, H = 1915, 856

COLORS = {
    "bg": "#0b0e11",
    "header": "#0f1318",
    "panel": "#151a21",
    "panel_2": "#1e2329",
    "line": "#2b3139",
    "row": "#20262e",
    "text": "#f5f7fb",
    "muted": "#a2b3c8",
    "yellow": "#f0b90b",
    "green": "#00e18a",
    "red": "#ff4d68",
}


def font(size, bold=False):
    paths = [
        "C:/Windows/Fonts/arialbd.ttf" if bold else "C:/Windows/Fonts/arial.ttf",
        "C:/Windows/Fonts/segoeuib.ttf" if bold else "C:/Windows/Fonts/segoeui.ttf",
    ]
    for path in paths:
        if Path(path).exists():
            return ImageFont.truetype(path, size)
    return ImageFont.load_default()


F = {
    "h1": font(28, True),
    "title": font(22, True),
    "body": font(18),
    "body_bold": font(18, True),
    "small": font(15),
    "button": font(16, True),
}


def ts(draw, text, f):
    box = draw.textbbox((0, 0), text, font=f)
    return box[2] - box[0], box[3] - box[1]


def text(draw, x, y, value, color="text", f="body", anchor="la"):
    draw.text((x, y), value, fill=COLORS[color], font=F[f], anchor=anchor)


def rect(draw, box, fill="panel", outline="line", radius=6):
    draw.rounded_rectangle(box, radius=radius, fill=COLORS[fill], outline=COLORS[outline], width=1)


def button(draw, x, y, label, active=False, width=None):
    width = width or ts(draw, label, F["button"])[0] + 34
    rect(draw, (x, y, x + width, y + 42), "panel_2", "yellow" if active else "line", 4)
    text(draw, x + width / 2, y + 21, label, "yellow" if active else "text", "button", "mm")
    return width


def badge(draw, x2, y, label, color="muted"):
    width = max(52, ts(draw, label, F["small"])[0] + 20)
    rect(draw, (x2 - width, y, x2, y + 24), "panel_2", "panel_2", 5)
    text(draw, x2 - width / 2, y + 12, label, color, "small", "mm")


def header(draw):
    draw.rectangle((0, 0, W, 80), fill=COLORS["header"])
    draw.line((0, 79, W, 79), fill=COLORS["line"], width=1)
    text(draw, 27, 40, "TradePlacer Dashboard", "text", "h1", "lm")
    rect(draw, (1620, 16, 1796, 59), "panel", "line", 4)
    text(draw, 1633, 38, "SYMBOL", "muted", "body", "lm")
    button(draw, 1806, 16, "Refresh", False, 89)


def tabs(draw, active):
    y = 100
    x = 25
    x += button(draw, x, y, "Open Position", active == "positions", 138) + 10
    x += button(draw, x, y, "Payload History", active == "payloads", 148) + 10
    button(draw, x, y, "Trade History", active == "trades", 132)
    draw.line((25, 152, W - 20, 152), fill=COLORS["line"], width=1)


def row(draw, x, y, w, label, value, color="text"):
    draw.line((x, y, x + w, y), fill=COLORS["row"], width=1)
    text(draw, x, y + 22, label, "muted", "body", "lm")
    text(draw, x + w, y + 22, value, color, "body_bold", "rm")


def card(draw, x, y, w, h, title, badge_text, badge_color="muted"):
    rect(draw, (x, y, x + w, y + h), "panel", "line", 6)
    text(draw, x + 18, y + 30, title, "text", "title", "lm")
    badge(draw, x + w - 18, y + 19, badge_text, badge_color)


def base(active):
    img = Image.new("RGB", (W, H), COLORS["bg"])
    draw = ImageDraw.Draw(img)
    header(draw)
    tabs(draw, active)
    return img, draw


def open_position():
    img, draw = base("positions")
    x, y, w, h = 25, 173, 1870, 465
    card(draw, x, y, w, h, "XRPUSDC", "LONG")
    left, right = x + 18, x + 947
    col_w = 906
    row(draw, left, y + 58, col_w, "Position Qty", "9.4")
    row(draw, right, y + 58, col_w, "Entry Price", "1.0774")
    row(draw, left, y + 100, col_w, "Mark Price", "1.07892237")
    row(draw, right, y + 100, col_w, "Live PNL", "0.01431027", "green")
    text(draw, left, y + 164, "LATEST FILL", "yellow", "small")
    row(draw, left, y + 177, w - 36, "Price", "1.0774")
    row(draw, left, y + 219, w - 36, "Quantity", "10")
    row(draw, left, y + 261, w - 36, "Role", "Maker")
    row(draw, left, y + 303, w - 36, "Filled Time", "2026-08-02 16:30:40 UTC")
    text(draw, left, y + 365, "OPEN ORDERS", "yellow", "small")
    rect(draw, (left, y + 379, x + w - 18, y + 447), "panel", "line", 6)
    text(draw, left + 24, y + 413, "No open order.", "muted", "body", "lm")
    img.save(OUT_DIR / "dashboard-open-position.png")


def payload_history():
    img, draw = base("payloads")
    data = [
        ("BUY", "1.0782", "2026-08-02 16:31:52 UTC", "green"),
        ("BUY", "1.0775", "2026-08-02 16:29:14 UTC", "green"),
        ("SELL", "1.0772", "2026-08-02 16:26:08 UTC", "red"),
        ("BUY", "1.0773", "2026-08-02 16:18:58 UTC", "green"),
    ]
    y = 173
    for side, price, triggered, color in data:
        card(draw, 25, y, 1850, 150, "XRPUSDC", "entry")
        row(draw, 43, y + 58, 896, "Side", side, color)
        row(draw, 962, y + 58, 896, "Price", price)
        row(draw, 43, y + 100, 896, "Quantity", "10")
        row(draw, 962, y + 100, 896, "Triggered", triggered)
        y += 166
    img.save(OUT_DIR / "dashboard-payload-history.png")


def trade_history():
    img, draw = base("trades")
    data = [
        ("BUY", "1.0774", "10", "-0.00012000", "2026-08-02 16:30:40 UTC", "7987894977", "red"),
        ("SELL", "1.0772", "10", "0", "2026-08-02 16:28:20 UTC", "7987891964", "text"),
        ("BUY", "1.0772", "10", "0.00065999", "2026-08-02 16:19:07 UTC", "7987885021", "green"),
    ]
    y = 173
    for side, price, qty, pnl, trade_time, order_id, pnl_color in data:
        card(draw, 25, y, 1850, 235, "XRPUSDC", side)
        row(draw, 43, y + 58, 896, "Price", price)
        row(draw, 962, y + 58, 896, "Quantity", qty)
        row(draw, 43, y + 100, 896, "Role", "Maker")
        row(draw, 962, y + 100, 896, "Realized PNL (USDC)", pnl, pnl_color)
        row(draw, 43, y + 142, 896, "Commission", "0 USDC")
        row(draw, 962, y + 142, 896, "Time", trade_time)
        row(draw, 43, y + 184, 896, "Order ID", order_id)
        y += 250
    img.save(OUT_DIR / "dashboard-trade-history.png")


if __name__ == "__main__":
    open_position()
    payload_history()
    trade_history()
