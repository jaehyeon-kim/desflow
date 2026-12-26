"""The look of every page: the style file, the fonts, and the defaults of NiceGUI's
elements. The colours are variables in `static/desflow.css`, one set for each theme."""

import hashlib
from pathlib import Path
from typing import Optional

from nicegui import app, ui

STATIC = Path(__file__).parent / "static"
_ADDRESS = "/_desflow"
_YEAR = 365 * 24 * 3600

LOGO = (
    '<svg viewBox="0 0 32 32" fill="none" stroke="currentColor" stroke-width="2.2" '
    'aria-hidden="true"><path d="M16 2.5l11.7 6.75v13.5L16 29.5 4.3 22.75V9.25z"/>'
    '<path d="M16 9.2l5.9 3.4v6.8L16 22.8l-5.9-3.4v-6.8z"/>'
    '<path d="M16 2.5v6.7M27.7 22.75l-5.8-3.35M4.3 22.75l5.8-3.35"/></svg>'
)
# A tab of the browser shows it on a light or a dark ground, so it has its own colour
FAVICON = LOGO.replace("<svg ", '<svg xmlns="http://www.w3.org/2000/svg" ').replace(
    "currentColor", "#1286B4"
)

THEMES = {"system": "System", "light": "Light", "dark": "Dark"}


def add_theme() -> None:
    """Sets the look of the pages; called once, before the first page is shown."""
    app.add_static_files(_ADDRESS, STATIC, max_cache_age=_YEAR)
    # A changed file has a new address, so no browser keeps the old one
    style = hashlib.sha256((STATIC / "desflow.css").read_bytes()).hexdigest()[:12]
    ui.add_head_html(
        f'<link rel="stylesheet" href="{_ADDRESS}/desflow.css?v={style}">',
        shared=True,
    )
    app.colors(
        primary="var(--primary)",
        secondary="var(--text2)",
        accent="var(--accent)",
        dark="var(--surface)",
        dark_page="var(--page)",
        positive="var(--good)",
        negative="var(--bad)",
        info="var(--run)",
        warning="var(--warn)",
    )
    app.config.quasar_config["ripple"] = False
    ui.button.default_props("no-caps unelevated")
    ui.tabs.default_props("no-caps align=left")
    for box in (ui.input, ui.number, ui.select, ui.textarea):
        box.default_props("outlined dense")


def use_theme() -> ui.dark_mode:
    """Shows the page in the theme this browser chose, or the system's."""
    return ui.dark_mode(_dark(app.storage.user.get("theme", "system")))


def theme_choice(dark: ui.dark_mode) -> None:
    """The switch between the themes, which this browser keeps.

    Args:
        dark: What `use_theme` gave for the page.
    """

    def choose() -> None:
        app.storage.user["theme"] = choice.value
        dark.value = _dark(choice.value)

    choice = ui.toggle(
        THEMES, value=app.storage.user.get("theme", "system"), on_change=choose
    ).props("unelevated no-caps spread")


def _dark(theme: str) -> Optional[bool]:
    return {"light": False, "dark": True}.get(theme)
