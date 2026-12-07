#!/usr/bin/python3
"""Native GNOME control center for the existing DataForge Compose stack."""

from __future__ import annotations

import json
from pathlib import Path
import subprocess
import threading

import gi

gi.require_version("Gtk", "4.0")
gi.require_version("Adw", "1")
from gi.repository import Adw, Gdk, GLib, Gtk  # noqa: E402


PROJECT_ROOT = Path(__file__).resolve().parents[1]
START_SCRIPT = PROJECT_ROOT / "scripts" / "dataforge-start.sh"
STOP_SCRIPT = PROJECT_ROOT / "scripts" / "dataforge-stop.sh"
STATUS_SCRIPT = START_SCRIPT
LOG_LIMIT = 14_000

CSS = b"""
window {
  background: #080d14;
  color: #eef3fa;
}
.df-root {
  background: radial-gradient(ellipse at 50% 0%, #18273a 0%, #0b111b 48%, #080d14 100%);
}
.df-header {
  background: rgba(10, 16, 25, 0.90);
  border-bottom: 1px solid rgba(151, 179, 210, 0.13);
}
.df-header-title {
  color: #c4cfdd;
  font-size: 11px;
  font-weight: 700;
  letter-spacing: 2px;
}
.df-content { padding: 34px 48px 30px; }
.df-hero {
  padding: 34px 24px 30px;
  border: 1px solid rgba(151, 179, 210, 0.14);
  border-radius: 26px;
  background: linear-gradient(145deg, rgba(26, 40, 58, 0.74), rgba(12, 19, 29, 0.78));
}
.df-brand {
  color: #f5f8fd;
  font-size: 34px;
  font-weight: 800;
  letter-spacing: 8px;
}
.df-subtitle { color: #91a4ba; font-size: 15px; }
.df-section-title { color: #dce6f2; font-size: 14px; font-weight: 700; }
.df-status-card {
  padding: 18px 22px;
  border: 1px solid rgba(151, 179, 210, 0.13);
  border-radius: 18px;
  background: rgba(16, 25, 37, 0.88);
}
.df-status-title { color: #8295aa; font-size: 11px; font-weight: 700; letter-spacing: 1.4px; }
.df-status-value { color: #f1f6fc; font-size: 20px; font-weight: 700; }
.df-status-detail { color: #8da0b6; font-size: 12px; }
.df-dot { font-size: 20px; }
.df-dot-running { color: #47d7a0; }
.df-dot-stopped { color: #8493a5; }
.df-dot-starting { color: #f2bd61; }
.df-action {
  min-height: 146px;
  padding: 18px;
  border-radius: 20px;
  border: 1px solid rgba(151, 179, 210, 0.18);
  background: rgba(18, 28, 41, 0.94);
  color: #f3f7fc;
  transition: background 160ms ease, border-color 160ms ease;
}
.df-action:hover { background: #1a2a3e; border-color: rgba(114, 164, 224, 0.52); }
.df-action:disabled { opacity: 0.42; }
.df-action-start { background: #354caa; border-color: #5269ca; }
.df-action-start:hover { background: #405bc5; }
.df-action-stop { background: rgba(87, 34, 44, 0.72); border-color: rgba(215, 101, 119, 0.34); }
.df-action-stop:hover { background: rgba(112, 42, 55, 0.9); }
.df-action-title { color: #f5f8fd; font-size: 16px; font-weight: 700; }
.df-action-copy { color: #a4b2c3; font-size: 11px; }
.df-activity {
  padding: 15px 17px;
  border: 1px solid rgba(151, 179, 210, 0.12);
  border-radius: 16px;
  background: rgba(10, 16, 24, 0.82);
}
.df-log { color: #a8b9cc; font-family: monospace; font-size: 11px; }
.df-error {
  padding: 12px 15px;
  color: #ffd4d9;
  background: rgba(125, 36, 53, 0.42);
  border: 1px solid rgba(239, 111, 131, 0.36);
  border-radius: 12px;
}
.df-footer { color: #63758a; font-size: 11px; }
"""


class DataForgeControlCenter(Adw.Application):
    def __init__(self) -> None:
        super().__init__(application_id="org.depi.dataforge")
        self.window: Adw.ApplicationWindow | None = None
        self.status_name = "Stopped"
        self.owned_services: list[str] = []
        self.dashboard_running = False
        self.dashboard_window_open = False
        self.busy = False
        self.status_pending = False
        self.action_error: str | None = None
        self._style_installed = False

    def do_activate(self) -> None:
        if self.window is not None:
            self.window.present()
            return

        Adw.StyleManager.get_default().set_color_scheme(Adw.ColorScheme.FORCE_DARK)
        self._install_css()
        self.window = Adw.ApplicationWindow(application=self, title="DataForge")
        self.window.set_default_size(930, 900)
        self.window.set_size_request(840, 700)
        self.window.connect("close-request", self._on_close_request)

        root = Gtk.Box(orientation=Gtk.Orientation.VERTICAL, spacing=0)
        root.add_css_class("df-root")
        header = Adw.HeaderBar()
        header.add_css_class("df-header")
        header_title = Gtk.Label(label="DESKTOP CONTROL CENTER")
        header_title.add_css_class("df-header-title")
        header.set_title_widget(header_title)
        root.append(header)

        scroll = Gtk.ScrolledWindow()
        scroll.set_policy(Gtk.PolicyType.NEVER, Gtk.PolicyType.AUTOMATIC)
        scroll.set_vexpand(True)
        content = Gtk.Box(orientation=Gtk.Orientation.VERTICAL, spacing=19)
        content.set_halign(Gtk.Align.CENTER)
        content.set_size_request(760, -1)
        content.set_margin_start(36)
        content.set_margin_end(36)
        content.set_margin_top(27)
        content.set_margin_bottom(24)
        content.add_css_class("df-content")
        scroll.set_child(content)
        root.append(scroll)
        self.window.set_content(root)

        self._build_brand(content)
        self._build_status(content)
        self._build_actions(content)
        self._build_activity(content)
        footer = Gtk.Label(label="Existing Compose stack · Persistent data protected")
        footer.add_css_class("df-footer")
        footer.set_halign(Gtk.Align.CENTER)
        content.append(footer)

        self.window.present()
        self._refresh_status()
        GLib.timeout_add_seconds(4, self._schedule_status_refresh)

    def _install_css(self) -> None:
        if self._style_installed:
            return
        provider = Gtk.CssProvider()
        provider.load_from_data(CSS)
        display = Gdk.Display.get_default()
        if display is not None:
            Gtk.StyleContext.add_provider_for_display(
                display, provider, Gtk.STYLE_PROVIDER_PRIORITY_APPLICATION
            )
        self._style_installed = True

    def _build_brand(self, parent: Gtk.Box) -> None:
        hero = Gtk.Box(orientation=Gtk.Orientation.VERTICAL, spacing=8)
        hero.set_halign(Gtk.Align.FILL)
        hero.add_css_class("df-hero")

        logo_path = PROJECT_ROOT / "assets" / "logo_horizontal.png"
        if not logo_path.exists():
            logo_path = PROJECT_ROOT / "assets" / "logo_icon.png"
        logo = Gtk.Picture.new_for_filename(str(logo_path))
        logo.set_can_shrink(True)
        logo.set_content_fit(Gtk.ContentFit.CONTAIN)
        logo.set_halign(Gtk.Align.CENTER)
        logo.set_size_request(350, 94)
        hero.append(logo)

        title = Gtk.Label(label="DATAFORGE")
        title.add_css_class("df-brand")
        title.set_halign(Gtk.Align.CENTER)
        hero.append(title)
        subtitle = Gtk.Label(label="Data Engineering Platform")
        subtitle.add_css_class("df-subtitle")
        subtitle.set_halign(Gtk.Align.CENTER)
        hero.append(subtitle)
        parent.append(hero)

    def _build_status(self, parent: Gtk.Box) -> None:
        card = Gtk.Box(orientation=Gtk.Orientation.HORIZONTAL, spacing=15)
        card.set_hexpand(True)
        card.add_css_class("df-status-card")

        self.status_dot = Gtk.Label(label="●")
        self.status_dot.add_css_class("df-dot")
        card.append(self.status_dot)

        labels = Gtk.Box(orientation=Gtk.Orientation.VERTICAL, spacing=3)
        labels.set_hexpand(True)
        eyebrow = Gtk.Label(label="SERVICES STATUS")
        eyebrow.add_css_class("df-status-title")
        eyebrow.set_halign(Gtk.Align.START)
        labels.append(eyebrow)

        self.status_label = Gtk.Label(label="Stopped")
        self.status_label.add_css_class("df-status-value")
        self.status_label.set_halign(Gtk.Align.START)
        labels.append(self.status_label)
        self.status_detail = Gtk.Label(label="Checking Docker services…")
        self.status_detail.add_css_class("df-status-detail")
        self.status_detail.set_halign(Gtk.Align.START)
        self.status_detail.set_wrap(True)
        labels.append(self.status_detail)
        card.append(labels)

        self.spinner = Gtk.Spinner()
        card.append(self.spinner)
        parent.append(card)

        self.error_box = Gtk.Box(orientation=Gtk.Orientation.HORIZONTAL, spacing=8)
        self.error_box.add_css_class("df-error")
        self.error_label = Gtk.Label()
        self.error_label.set_wrap(True)
        self.error_label.set_xalign(0)
        self.error_box.append(self.error_label)
        self.error_box.set_visible(False)
        parent.append(self.error_box)

        self.progress = Gtk.ProgressBar()
        self.progress.set_pulse_step(0.08)
        self.progress.set_visible(False)
        parent.append(self.progress)

    def _action_button(
        self,
        title: str,
        copy: str,
        icon_name: str,
        css_class: str,
        callback,
    ) -> Gtk.Button:
        button = Gtk.Button()
        button.add_css_class("df-action")
        if css_class:
            button.add_css_class(css_class)
        inner = Gtk.Box(orientation=Gtk.Orientation.VERTICAL, spacing=9)
        inner.set_halign(Gtk.Align.CENTER)
        icon = Gtk.Image.new_from_icon_name(icon_name)
        icon.set_pixel_size(25)
        inner.append(icon)
        heading = Gtk.Label(label=title)
        heading.add_css_class("df-action-title")
        inner.append(heading)
        description = Gtk.Label(label=copy)
        description.add_css_class("df-action-copy")
        description.set_wrap(True)
        description.set_justify(Gtk.Justification.CENTER)
        description.set_max_width_chars(25)
        inner.append(description)
        button.set_child(inner)
        button.connect("clicked", callback)
        return button

    def _build_actions(self, parent: Gtk.Box) -> None:
        section = Gtk.Label(label="PROJECT CONTROLS")
        section.add_css_class("df-section-title")
        section.set_halign(Gtk.Align.START)
        parent.append(section)

        buttons = Gtk.Grid()
        buttons.set_column_spacing(13)
        buttons.set_column_homogeneous(True)
        self.start_button = self._action_button(
            "Start Services", "Start the Compose stack in the background", "media-playback-start-symbolic", "df-action-start", self._start_services
        )
        self.open_button = self._action_button(
            "Open Dashboard", "Open Streamlit in its own app window", "view-grid-symbolic", "", self._open_dashboard
        )
        self.stop_button = self._action_button(
            "Stop Services", "Stop DataForge-managed services safely", "media-playback-stop-symbolic", "df-action-stop", self._stop_services
        )
        buttons.attach(self.start_button, 0, 0, 1, 1)
        buttons.attach(self.open_button, 1, 0, 1, 1)
        buttons.attach(self.stop_button, 2, 0, 1, 1)
        parent.append(buttons)

    def _build_activity(self, parent: Gtk.Box) -> None:
        activity = Gtk.Box(orientation=Gtk.Orientation.VERTICAL, spacing=9)
        activity.add_css_class("df-activity")
        heading = Gtk.Label(label="ACTIVITY")
        heading.add_css_class("df-status-title")
        heading.set_halign(Gtk.Align.START)
        activity.append(heading)

        self.log_buffer = Gtk.TextBuffer()
        self.log_view = Gtk.TextView(buffer=self.log_buffer)
        self.log_view.set_editable(False)
        self.log_view.set_cursor_visible(False)
        self.log_view.set_wrap_mode(Gtk.WrapMode.WORD_CHAR)
        self.log_view.add_css_class("df-log")
        self.log_scroll = Gtk.ScrolledWindow()
        self.log_scroll.set_min_content_height(86)
        self.log_scroll.set_max_content_height(142)
        self.log_scroll.set_child(self.log_view)
        activity.append(self.log_scroll)
        parent.append(activity)
        self._append_log("Control Center ready. Services are not started automatically.")

    def _append_log(self, message: str) -> None:
        line = message.rstrip()
        if not line:
            return
        end = self.log_buffer.get_end_iter()
        self.log_buffer.insert(end, line + "\n")
        start = self.log_buffer.get_start_iter()
        end = self.log_buffer.get_end_iter()
        if end.get_offset() > LOG_LIMIT:
            trim = end.get_offset() - LOG_LIMIT
            trim_iter = self.log_buffer.get_iter_at_offset(trim)
            self.log_buffer.delete(start, trim_iter)
        GLib.idle_add(self._scroll_log_to_end)

    def _scroll_log_to_end(self) -> bool:
        end = self.log_buffer.get_end_iter()
        self.log_view.scroll_to_iter(end, 0.0, False, 0.0, 1.0)
        return GLib.SOURCE_REMOVE

    def _set_services_status(self, state: str, detail: str) -> None:
        self.status_name = state if state in {"Running", "Stopped", "Starting"} else "Stopped"
        self.status_label.set_text(self.status_name)
        self.status_detail.set_text(detail)
        for css_class in ("df-dot-running", "df-dot-stopped", "df-dot-starting"):
            self.status_dot.remove_css_class(css_class)
        css_class = {
            "Running": "df-dot-running",
            "Stopped": "df-dot-stopped",
            "Starting": "df-dot-starting",
        }[self.status_name]
        self.status_dot.add_css_class(css_class)
        self._update_buttons()

    def _update_buttons(self) -> None:
        disabled = self.busy
        self.start_button.set_sensitive(not disabled and self.status_name != "Running")
        self.open_button.set_sensitive(not disabled and self.status_name == "Running")
        self.stop_button.set_sensitive(
            not disabled and bool(
                self.owned_services or self.dashboard_running or self.dashboard_window_open
            )
        )

    def _show_error(self, message: str | None) -> None:
        visible = bool(message)
        self.error_label.set_text(message or "")
        self.error_box.set_visible(visible)

    def _schedule_status_refresh(self) -> bool:
        self._refresh_status()
        return GLib.SOURCE_CONTINUE

    def _refresh_status(self) -> None:
        if self.status_pending or self.busy:
            return
        self.status_pending = True

        def worker() -> None:
            try:
                result = subprocess.run(
                    [str(STATUS_SCRIPT), "--status-json"],
                    capture_output=True,
                    text=True,
                    timeout=12,
                    check=False,
                    cwd=PROJECT_ROOT,
                )
                payload = json.loads(result.stdout)
                error = payload.get("error")
            except Exception as exc:
                payload = {
                    "status": "Stopped",
                    "owned_services": [],
                    "dashboard_running": False,
                    "dashboard_window_open": False,
                }
                error = f"Could not read Compose status: {exc}"
            GLib.idle_add(self._apply_status, payload, error)

        threading.Thread(target=worker, daemon=True).start()

    def _apply_status(self, payload: dict, error: str | None) -> bool:
        self.status_pending = False
        self.owned_services = payload.get("owned_services", [])
        self.dashboard_running = bool(payload.get("dashboard_running"))
        self.dashboard_window_open = bool(payload.get("dashboard_window_open"))
        state = payload.get("status", "Stopped")
        if error:
            detail = error
        elif state == "Running":
            detail = (
                "All required Compose services are healthy."
                if self.owned_services
                else "All services are healthy; DataForge will leave the pre-existing stack alone."
            )
        elif state == "Starting":
            detail = "Services are partially available or still becoming healthy."
        else:
            detail = "Start Services to bring up the project stack."
        self._show_error(self.action_error or error)
        self._set_services_status(state, detail)
        return GLib.SOURCE_REMOVE

    def _set_busy(self, busy: bool, detail: str) -> None:
        self.busy = busy
        if busy:
            self.spinner.start()
            self.progress.set_visible(True)
            self.progress.pulse()
            self.status_detail.set_text(detail)
            GLib.timeout_add(120, self._pulse_progress)
        else:
            self.spinner.stop()
            self.progress.set_visible(False)
        self._update_buttons()

    def _pulse_progress(self) -> bool:
        if not self.busy:
            return GLib.SOURCE_REMOVE
        self.progress.pulse()
        return GLib.SOURCE_CONTINUE

    def _run_action(self, args: list[str], action: str, detail: str) -> None:
        if self.busy:
            return
        self.action_error = None
        self._show_error(None)
        self.busy = True
        if action == "start":
            self._set_services_status("Starting", detail)
        else:
            self.status_detail.set_text(detail)
        self._set_busy(True, detail)
        self._append_log(detail)

        def worker() -> None:
            try:
                process = subprocess.Popen(
                    args,
                    cwd=PROJECT_ROOT,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                    bufsize=1,
                )
                assert process.stdout is not None
                for line in process.stdout:
                    text = line.strip()
                    if text.startswith("PROGRESS:"):
                        GLib.idle_add(self.status_detail.set_text, text.removeprefix("PROGRESS:").strip())
                    elif text.startswith("ERROR:"):
                        GLib.idle_add(self._show_error, text.removeprefix("ERROR:").strip())
                    if text:
                        GLib.idle_add(self._append_log, text)
                return_code = process.wait()
                error = None if return_code == 0 else f"{action.title()} failed with exit code {return_code}. See the Activity details."
            except Exception as exc:
                return_code = 1
                error = str(exc)
            GLib.idle_add(self._action_complete, action, return_code, error)

        threading.Thread(target=worker, daemon=True).start()

    def _action_complete(self, action: str, return_code: int, error: str | None) -> bool:
        self.busy = False
        self._set_busy(False, "")
        if error:
            self.action_error = error
            self._show_error(error)
            self._append_log(f"ERROR: {error}")
        elif action == "start":
            self._append_log("Services started successfully. The dashboard was not opened.")
        elif action == "dashboard":
            self._append_log("Dashboard opened in its standalone app window.")
        elif self.owned_services:
            self._append_log("DataForge dashboard and owned services stopped safely.")
        else:
            self._append_log("DataForge dashboard stopped; pre-existing Compose services were left running.")
        self._refresh_status()
        return GLib.SOURCE_REMOVE

    def _start_services(self, *_args) -> None:
        self._run_action([str(START_SCRIPT), "--services-only"], "start", "Starting services…")

    def _open_dashboard(self, *_args) -> None:
        self._run_action([str(START_SCRIPT), "--dashboard-only"], "dashboard", "Opening dashboard…")

    def _stop_services(self, *_args) -> None:
        self._run_action([str(STOP_SCRIPT)], "stop", "Stopping DataForge services…")

    def _on_close_request(self, *_args) -> bool:
        if self.busy:
            self._show_error("Wait for the current operation to finish before closing the Control Center.")
            return True
        return False


if __name__ == "__main__":
    raise SystemExit(DataForgeControlCenter().run(None))
