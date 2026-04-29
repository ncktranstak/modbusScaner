import sys
import csv
import socket
import time
import ipaddress
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed

from PyQt5.QtWidgets import (
    QApplication, QMainWindow, QWidget, QTabWidget, QVBoxLayout, QHBoxLayout,
    QGridLayout, QGroupBox, QLabel, QLineEdit, QPushButton, QComboBox,
    QSpinBox, QDoubleSpinBox, QTableWidget, QTableWidgetItem, QHeaderView,
    QProgressBar, QStatusBar, QFileDialog, QMessageBox, QCheckBox,
    QSplitter, QTextEdit, QFrame, QSizePolicy
)
from PyQt5.QtCore import Qt, QThread, pyqtSignal, QTimer, QMutex
from PyQt5.QtGui import QFont, QColor, QPalette, QIcon

try:
    from pymodbus.client import ModbusTcpClient
    from pymodbus.exceptions import ModbusException, ConnectionException
    PYMODBUS_AVAILABLE = True
except ImportError:
    PYMODBUS_AVAILABLE = False

# ── Palette ────────────────────────────────────────────────────────────────────
DARK_BG      = "#1a1a2e"
PANEL_BG     = "#16213e"
WIDGET_BG    = "#0f3460"
ACCENT_BLUE  = "#0f9bd7"
ACCENT_ORANGE= "#e94560"
TEXT_PRIMARY = "#e0e0e0"
TEXT_DIM     = "#8892a4"
SUCCESS      = "#4caf82"
WARNING      = "#f0a500"
DANGER       = "#e94560"

STYLE = f"""
QMainWindow, QWidget {{
    background-color: {DARK_BG};
    color: {TEXT_PRIMARY};
    font-family: 'Segoe UI', Arial, sans-serif;
    font-size: 13px;
}}
QTabWidget::pane {{
    border: 1px solid {WIDGET_BG};
    background-color: {PANEL_BG};
}}
QTabBar::tab {{
    background-color: {DARK_BG};
    color: {TEXT_DIM};
    padding: 10px 22px;
    border: 1px solid {WIDGET_BG};
    border-bottom: none;
    margin-right: 2px;
}}
QTabBar::tab:selected {{
    background-color: {PANEL_BG};
    color: {ACCENT_BLUE};
    border-top: 2px solid {ACCENT_BLUE};
}}
QGroupBox {{
    border: 1px solid {WIDGET_BG};
    border-radius: 6px;
    margin-top: 14px;
    padding: 10px 8px 8px 8px;
    font-weight: bold;
    color: {ACCENT_BLUE};
}}
QGroupBox::title {{
    subcontrol-origin: margin;
    left: 10px;
    padding: 0 6px;
}}
QLineEdit, QSpinBox, QDoubleSpinBox, QComboBox {{
    background-color: {WIDGET_BG};
    border: 1px solid #1a4a7a;
    border-radius: 4px;
    padding: 5px 8px;
    color: {TEXT_PRIMARY};
    min-height: 26px;
}}
QLineEdit:focus, QSpinBox:focus, QDoubleSpinBox:focus, QComboBox:focus {{
    border: 1px solid {ACCENT_BLUE};
}}
QComboBox::drop-down {{ border: none; width: 22px; }}
QComboBox QAbstractItemView {{
    background-color: {WIDGET_BG};
    color: {TEXT_PRIMARY};
    selection-background-color: {ACCENT_BLUE};
}}
QPushButton {{
    background-color: {ACCENT_BLUE};
    color: white;
    border: none;
    border-radius: 4px;
    padding: 7px 18px;
    font-weight: bold;
    min-height: 28px;
}}
QPushButton:hover {{ background-color: #1ab5f5; }}
QPushButton:pressed {{ background-color: #0a7aaa; }}
QPushButton:disabled {{ background-color: #2a3a4a; color: {TEXT_DIM}; }}
QPushButton#stop_btn {{
    background-color: {ACCENT_ORANGE};
}}
QPushButton#stop_btn:hover {{ background-color: #ff5c7a; }}
QPushButton#export_btn {{
    background-color: #2a6e3a;
}}
QPushButton#export_btn:hover {{ background-color: #3a8e4a; }}
QTableWidget {{
    background-color: {PANEL_BG};
    alternate-background-color: #1e2e4e;
    gridline-color: {WIDGET_BG};
    border: 1px solid {WIDGET_BG};
    border-radius: 4px;
    color: {TEXT_PRIMARY};
}}
QTableWidget::item:selected {{
    background-color: {ACCENT_BLUE};
    color: white;
}}
QHeaderView::section {{
    background-color: {WIDGET_BG};
    color: {ACCENT_BLUE};
    padding: 7px 5px;
    border: none;
    border-right: 1px solid #1a4a7a;
    font-weight: bold;
}}
QProgressBar {{
    border: 1px solid {WIDGET_BG};
    border-radius: 4px;
    background-color: {DARK_BG};
    height: 16px;
    text-align: center;
    color: white;
}}
QProgressBar::chunk {{
    background-color: {ACCENT_BLUE};
    border-radius: 3px;
}}
QStatusBar {{
    background-color: {WIDGET_BG};
    color: {TEXT_DIM};
    border-top: 1px solid #1a4a7a;
}}
QTextEdit {{
    background-color: #0d1117;
    color: #58d68d;
    border: 1px solid {WIDGET_BG};
    border-radius: 4px;
    font-family: 'Consolas', 'Courier New', monospace;
    font-size: 12px;
}}
QLabel#section_title {{
    color: {ACCENT_BLUE};
    font-weight: bold;
    font-size: 14px;
}}
QCheckBox {{
    color: {TEXT_PRIMARY};
    spacing: 6px;
}}
QCheckBox::indicator {{
    width: 16px; height: 16px;
    border: 1px solid #1a4a7a;
    border-radius: 3px;
    background-color: {WIDGET_BG};
}}
QCheckBox::indicator:checked {{
    background-color: {ACCENT_BLUE};
}}
QSplitter::handle {{
    background-color: {WIDGET_BG};
    width: 3px;
}}
"""


def make_led(on: bool = False, size: int = 14) -> QLabel:
    lbl = QLabel()
    lbl.setFixedSize(size, size)
    color = SUCCESS if on else DANGER
    lbl.setStyleSheet(
        f"background-color: {color}; border-radius: {size//2}px;"
        f"border: 1px solid {'#2eff9a' if on else '#ff2a4a'};"
    )
    return lbl


# ── Network scan worker ────────────────────────────────────────────────────────
class ScanWorker(QThread):
    result   = pyqtSignal(dict)
    progress = pyqtSignal(int, int)   # done, total
    log      = pyqtSignal(str)
    finished = pyqtSignal(int)        # found count

    def __init__(self, targets: list, port: int, timeout: float, workers: int):
        super().__init__()
        self._targets  = targets
        self._port     = port
        self._timeout  = timeout
        self._workers  = workers
        self._stop     = False

    def stop(self):
        self._stop = True

    def _probe(self, ip: str) -> dict | None:
        if self._stop:
            return None
        start = time.monotonic()
        try:
            with socket.create_connection((ip, self._port), timeout=self._timeout):
                rtt = (time.monotonic() - start) * 1000
            info = self._read_device_info(ip)
            return {"ip": ip, "port": self._port, "rtt_ms": round(rtt, 1), **info}
        except Exception:
            return None

    def _read_device_info(self, ip: str) -> dict:
        if not PYMODBUS_AVAILABLE:
            return {"unit_id": "?", "vendor": "—", "status": "Open"}
        try:
            client = ModbusTcpClient(ip, port=self._port, timeout=self._timeout)
            if client.connect():
                rr = client.read_device_information(unit=1)
                client.close()
                if not rr.isError():
                    info = rr.information
                    return {
                        "vendor":   info.get(0, b"—").decode(errors="replace"),
                        "product":  info.get(1, b"—").decode(errors="replace"),
                        "version":  info.get(2, b"—").decode(errors="replace"),
                        "unit_id":  1,
                        "status":   "Online",
                    }
        except Exception:
            pass
        return {"unit_id": "?", "vendor": "—", "product": "—", "version": "—", "status": "Online"}

    def run(self):
        total = len(self._targets)
        found = 0
        done  = 0
        with ThreadPoolExecutor(max_workers=self._workers) as ex:
            futures = {ex.submit(self._probe, ip): ip for ip in self._targets}
            for fut in as_completed(futures):
                if self._stop:
                    break
                done += 1
                self.progress.emit(done, total)
                res = fut.result()
                if res:
                    found += 1
                    self.log.emit(f"[+] Found: {res['ip']}:{res['port']}  RTT {res['rtt_ms']} ms")
                    self.result.emit(res)
        self.finished.emit(found)


# ── Register read worker ───────────────────────────────────────────────────────
class RegisterWorker(QThread):
    result   = pyqtSignal(list)   # list of dicts
    error    = pyqtSignal(str)
    finished = pyqtSignal()

    def __init__(self, ip, port, unit, fc, start, count, timeout):
        super().__init__()
        self.ip = ip; self.port = port; self.unit = unit
        self.fc = fc; self.start = start; self.count = count
        self.timeout = timeout

    def run(self):
        if not PYMODBUS_AVAILABLE:
            self.error.emit("pymodbus not installed.")
            return
        try:
            client = ModbusTcpClient(self.ip, port=self.port, timeout=self.timeout)
            if not client.connect():
                self.error.emit(f"Cannot connect to {self.ip}:{self.port}")
                return
            rows = []
            fc   = self.fc
            if fc == 1:
                rr = client.read_coils(self.start, self.count, unit=self.unit)
            elif fc == 2:
                rr = client.read_discrete_inputs(self.start, self.count, unit=self.unit)
            elif fc == 3:
                rr = client.read_holding_registers(self.start, self.count, unit=self.unit)
            else:
                rr = client.read_input_registers(self.start, self.count, unit=self.unit)
            client.close()

            if rr.isError():
                self.error.emit(f"Modbus error: {rr}")
                return

            if fc in (1, 2):
                bits = rr.bits
                for i, val in enumerate(bits[: self.count]):
                    addr = self.start + i
                    rows.append({"addr": addr, "dec": int(val), "hex": "—",
                                 "bin": str(int(val)), "value": "ON" if val else "OFF"})
            else:
                regs = rr.registers
                for i, val in enumerate(regs):
                    addr = self.start + i
                    rows.append({"addr": addr, "dec": val,
                                 "hex": f"0x{val:04X}",
                                 "bin": f"{val:016b}",
                                 "value": str(val)})
            self.result.emit(rows)
        except Exception as e:
            self.error.emit(str(e))
        finally:
            self.finished.emit()


# ── Logger poll worker ─────────────────────────────────────────────────────────
class LoggerWorker(QThread):
    new_rows = pyqtSignal(list, str)   # rows, timestamp
    error    = pyqtSignal(str)

    def __init__(self, ip, port, unit, fc, start, count, timeout, interval):
        super().__init__()
        self.ip = ip; self.port = port; self.unit = unit
        self.fc = fc; self.start = start; self.count = count
        self.timeout = timeout; self.interval = interval
        self._stop = False

    def stop(self):
        self._stop = True

    def run(self):
        while not self._stop:
            if not PYMODBUS_AVAILABLE:
                self.error.emit("pymodbus not installed.")
                break
            try:
                client = ModbusTcpClient(self.ip, port=self.port, timeout=self.timeout)
                if not client.connect():
                    self.error.emit(f"Cannot connect to {self.ip}")
                    time.sleep(self.interval)
                    continue
                fc = self.fc
                if fc == 1:
                    rr = client.read_coils(self.start, self.count, unit=self.unit)
                elif fc == 2:
                    rr = client.read_discrete_inputs(self.start, self.count, unit=self.unit)
                elif fc == 3:
                    rr = client.read_holding_registers(self.start, self.count, unit=self.unit)
                else:
                    rr = client.read_input_registers(self.start, self.count, unit=self.unit)
                client.close()
                ts = datetime.now().strftime("%H:%M:%S.%f")[:-3]
                if not rr.isError():
                    if fc in (1, 2):
                        rows = [{"addr": self.start + i, "value": "ON" if v else "OFF"}
                                for i, v in enumerate(rr.bits[: self.count])]
                    else:
                        rows = [{"addr": self.start + i, "value": str(v), "hex": f"0x{v:04X}"}
                                for i, v in enumerate(rr.registers)]
                    self.new_rows.emit(rows, ts)
                else:
                    self.error.emit(f"Modbus error @ {ts}: {rr}")
            except Exception as e:
                self.error.emit(str(e))
            time.sleep(self.interval)


# ── Network Scanner Tab ────────────────────────────────────────────────────────
class ScannerTab(QWidget):
    def __init__(self):
        super().__init__()
        self._worker  = None
        self._results = []
        self._build_ui()

    def _build_ui(self):
        root = QVBoxLayout(self)
        root.setSpacing(10)

        # ── Config group ──
        cfg = QGroupBox("Scan Configuration")
        g   = QGridLayout(cfg)
        g.setSpacing(8)

        g.addWidget(QLabel("IP Range Start:"), 0, 0)
        self.ip_start = QLineEdit("192.168.1.1")
        g.addWidget(self.ip_start, 0, 1)

        g.addWidget(QLabel("IP Range End:"), 0, 2)
        self.ip_end = QLineEdit("192.168.1.254")
        g.addWidget(self.ip_end, 0, 3)

        g.addWidget(QLabel("Port:"), 1, 0)
        self.port_spin = QSpinBox()
        self.port_spin.setRange(1, 65535)
        self.port_spin.setValue(502)
        g.addWidget(self.port_spin, 1, 1)

        g.addWidget(QLabel("Timeout (s):"), 1, 2)
        self.timeout_spin = QDoubleSpinBox()
        self.timeout_spin.setRange(0.1, 10.0)
        self.timeout_spin.setValue(0.5)
        self.timeout_spin.setSingleStep(0.1)
        g.addWidget(self.timeout_spin, 1, 3)

        g.addWidget(QLabel("Threads:"), 2, 0)
        self.threads_spin = QSpinBox()
        self.threads_spin.setRange(1, 256)
        self.threads_spin.setValue(64)
        g.addWidget(self.threads_spin, 2, 1)

        btn_row = QHBoxLayout()
        self.scan_btn = QPushButton("▶  Start Scan")
        self.scan_btn.clicked.connect(self._start_scan)
        self.stop_btn = QPushButton("■  Stop")
        self.stop_btn.setObjectName("stop_btn")
        self.stop_btn.clicked.connect(self._stop_scan)
        self.stop_btn.setEnabled(False)
        self.export_btn = QPushButton("⬇  Export CSV")
        self.export_btn.setObjectName("export_btn")
        self.export_btn.clicked.connect(self._export_csv)
        btn_row.addWidget(self.scan_btn)
        btn_row.addWidget(self.stop_btn)
        btn_row.addStretch()
        btn_row.addWidget(self.export_btn)
        g.addLayout(btn_row, 3, 0, 1, 4)

        root.addWidget(cfg)

        # ── Progress ──
        prog_row = QHBoxLayout()
        self.progress = QProgressBar()
        self.progress.setValue(0)
        self.prog_label = QLabel("Ready")
        self.prog_label.setStyleSheet(f"color: {TEXT_DIM};")
        prog_row.addWidget(self.progress)
        prog_row.addWidget(self.prog_label)
        root.addLayout(prog_row)

        # ── Results table ──
        res_grp = QGroupBox("Discovered Devices")
        rv = QVBoxLayout(res_grp)
        self.table = QTableWidget(0, 6)
        self.table.setHorizontalHeaderLabels(
            ["IP Address", "Port", "RTT (ms)", "Vendor", "Product", "Status"])
        self.table.horizontalHeader().setSectionResizeMode(QHeaderView.Stretch)
        self.table.setAlternatingRowColors(True)
        self.table.setEditTriggers(QTableWidget.NoEditTriggers)
        self.table.setSelectionBehavior(QTableWidget.SelectRows)
        rv.addWidget(self.table)
        root.addWidget(res_grp)

        # ── Log ──
        log_grp = QGroupBox("Scan Log")
        lv = QVBoxLayout(log_grp)
        self.log_box = QTextEdit()
        self.log_box.setReadOnly(True)
        self.log_box.setMaximumHeight(130)
        lv.addWidget(self.log_box)
        root.addWidget(log_grp)

    def _parse_range(self):
        try:
            start = ipaddress.ip_address(self.ip_start.text().strip())
            end   = ipaddress.ip_address(self.ip_end.text().strip())
            if int(start) > int(end):
                start, end = end, start
            return [str(ipaddress.ip_address(i))
                    for i in range(int(start), int(end) + 1)]
        except ValueError as e:
            QMessageBox.warning(self, "Invalid IP", str(e))
            return []

    def _start_scan(self):
        targets = self._parse_range()
        if not targets:
            return
        self._results = []
        self.table.setRowCount(0)
        self.log_box.clear()
        self.progress.setMaximum(len(targets))
        self.progress.setValue(0)
        self.prog_label.setText(f"Scanning 0 / {len(targets)}")
        self.scan_btn.setEnabled(False)
        self.stop_btn.setEnabled(True)

        self._worker = ScanWorker(
            targets, self.port_spin.value(),
            self.timeout_spin.value(), self.threads_spin.value()
        )
        self._worker.result.connect(self._on_result)
        self._worker.progress.connect(self._on_progress)
        self._worker.log.connect(self._on_log)
        self._worker.finished.connect(self._on_done)
        self._worker.start()
        self._log(f"[*] Scanning {len(targets)} hosts on port {self.port_spin.value()} …")

    def _stop_scan(self):
        if self._worker:
            self._worker.stop()
            self._log("[!] Scan stopped by user.")

    def _on_result(self, res: dict):
        self._results.append(res)
        row = self.table.rowCount()
        self.table.insertRow(row)
        vals = [res["ip"], str(res["port"]), str(res["rtt_ms"]),
                res.get("vendor", "—"), res.get("product", "—"), res.get("status", "Online")]
        for col, val in enumerate(vals):
            item = QTableWidgetItem(val)
            item.setForeground(QColor(SUCCESS if col == 5 else TEXT_PRIMARY))
            self.table.setItem(row, col, item)

    def _on_progress(self, done: int, total: int):
        self.progress.setValue(done)
        self.prog_label.setText(f"Scanning {done} / {total}")

    def _on_log(self, msg: str):
        self._log(msg)

    def _on_done(self, found: int):
        self.scan_btn.setEnabled(True)
        self.stop_btn.setEnabled(False)
        self.prog_label.setText(f"Done — {found} device(s) found")
        self._log(f"[=] Scan complete. {found} Modbus device(s) discovered.")
        self.window().statusBar().showMessage(
            f"Last scan: {datetime.now().strftime('%H:%M:%S')}  |  Devices found: {found}"
        )

    def _log(self, msg: str):
        self.log_box.append(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}")

    def _export_csv(self):
        if not self._results:
            QMessageBox.information(self, "No Data", "Run a scan first.")
            return
        path, _ = QFileDialog.getSaveFileName(
            self, "Export Scan Results", "scan_results.csv", "CSV Files (*.csv)")
        if not path:
            return
        with open(path, "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=["ip","port","rtt_ms","vendor","product","status"])
            w.writeheader(); w.writerows(self._results)
        QMessageBox.information(self, "Exported", f"Saved to:\n{path}")


# ── Register Reader Tab ────────────────────────────────────────────────────────
class RegisterTab(QWidget):
    def __init__(self):
        super().__init__()
        self._worker  = None
        self._rows    = []
        self._build_ui()

    def _build_ui(self):
        root = QVBoxLayout(self)
        root.setSpacing(10)

        # ── Connection ──
        conn_grp = QGroupBox("Connection")
        cg = QGridLayout(conn_grp)
        cg.setSpacing(8)

        cg.addWidget(QLabel("IP Address:"), 0, 0)
        self.ip_edit = QLineEdit("192.168.1.1")
        cg.addWidget(self.ip_edit, 0, 1)

        cg.addWidget(QLabel("Port:"), 0, 2)
        self.port_spin = QSpinBox()
        self.port_spin.setRange(1, 65535)
        self.port_spin.setValue(502)
        cg.addWidget(self.port_spin, 0, 3)

        cg.addWidget(QLabel("Unit ID:"), 1, 0)
        self.unit_spin = QSpinBox()
        self.unit_spin.setRange(1, 247)
        self.unit_spin.setValue(1)
        cg.addWidget(self.unit_spin, 1, 1)

        cg.addWidget(QLabel("Timeout (s):"), 1, 2)
        self.timeout_spin = QDoubleSpinBox()
        self.timeout_spin.setRange(0.5, 30.0)
        self.timeout_spin.setValue(3.0)
        cg.addWidget(self.timeout_spin, 1, 3)

        # LED + status
        led_row = QHBoxLayout()
        self.led = make_led(False)
        self.conn_status = QLabel("Disconnected")
        self.conn_status.setStyleSheet(f"color: {DANGER};")
        led_row.addWidget(self.led)
        led_row.addWidget(self.conn_status)
        led_row.addStretch()
        cg.addLayout(led_row, 2, 0, 1, 2)
        root.addWidget(conn_grp)

        # ── Read params ──
        read_grp = QGroupBox("Read Parameters")
        rg = QGridLayout(read_grp)
        rg.setSpacing(8)

        rg.addWidget(QLabel("Function Code:"), 0, 0)
        self.fc_combo = QComboBox()
        self.fc_combo.addItems([
            "FC01 — Read Coils",
            "FC02 — Read Discrete Inputs",
            "FC03 — Read Holding Registers",
            "FC04 — Read Input Registers",
        ])
        self.fc_combo.setCurrentIndex(2)
        rg.addWidget(self.fc_combo, 0, 1, 1, 3)

        rg.addWidget(QLabel("Start Address:"), 1, 0)
        self.start_spin = QSpinBox()
        self.start_spin.setRange(0, 65535)
        self.start_spin.setValue(0)
        rg.addWidget(self.start_spin, 1, 1)

        rg.addWidget(QLabel("Count:"), 1, 2)
        self.count_spin = QSpinBox()
        self.count_spin.setRange(1, 125)
        self.count_spin.setValue(10)
        rg.addWidget(self.count_spin, 1, 3)

        btn_row = QHBoxLayout()
        self.read_btn = QPushButton("▶  Read Registers")
        self.read_btn.clicked.connect(self._read)
        self.export_btn = QPushButton("⬇  Export CSV")
        self.export_btn.setObjectName("export_btn")
        self.export_btn.clicked.connect(self._export_csv)
        btn_row.addWidget(self.read_btn)
        btn_row.addStretch()
        btn_row.addWidget(self.export_btn)
        rg.addLayout(btn_row, 2, 0, 1, 4)
        root.addWidget(read_grp)

        # ── Results ──
        res_grp = QGroupBox("Register Values")
        rv = QVBoxLayout(res_grp)
        self.table = QTableWidget(0, 5)
        self.table.setHorizontalHeaderLabels(
            ["Address", "Decimal", "Hex", "Binary", "Status"])
        self.table.horizontalHeader().setSectionResizeMode(QHeaderView.Stretch)
        self.table.setAlternatingRowColors(True)
        self.table.setEditTriggers(QTableWidget.NoEditTriggers)
        self.table.setSelectionBehavior(QTableWidget.SelectRows)
        rv.addWidget(self.table)
        root.addWidget(res_grp)

    def _set_connected(self, ok: bool):
        self.led.setStyleSheet(
            f"background-color: {SUCCESS if ok else DANGER}; border-radius: 7px;"
            f"border: 1px solid {'#2eff9a' if ok else '#ff2a4a'};"
        )
        self.conn_status.setText("Connected" if ok else "Disconnected")
        self.conn_status.setStyleSheet(f"color: {SUCCESS if ok else DANGER};")

    def _read(self):
        fc   = self.fc_combo.currentIndex() + 1
        self.read_btn.setEnabled(False)
        self.table.setRowCount(0)
        self._worker = RegisterWorker(
            self.ip_edit.text().strip(), self.port_spin.value(),
            self.unit_spin.value(), fc,
            self.start_spin.value(), self.count_spin.value(),
            self.timeout_spin.value()
        )
        self._worker.result.connect(self._on_result)
        self._worker.error.connect(self._on_error)
        self._worker.finished.connect(lambda: self.read_btn.setEnabled(True))
        self._worker.start()

    def _on_result(self, rows: list):
        self._rows = rows
        self._set_connected(True)
        self.table.setRowCount(len(rows))
        for r, row in enumerate(rows):
            is_bit = row.get("hex") == "—"
            vals = [str(row["addr"]), str(row["dec"]),
                    row.get("hex", "—"), row.get("bin", "—"), row.get("value", "—")]
            for c, val in enumerate(vals):
                item = QTableWidgetItem(val)
                if c == 4:
                    if val == "ON":
                        item.setForeground(QColor(SUCCESS))
                    elif val == "OFF":
                        item.setForeground(QColor(DANGER))
                self.table.setItem(r, c, item)

    def _on_error(self, msg: str):
        self._set_connected(False)
        QMessageBox.warning(self, "Read Error", msg)

    def _export_csv(self):
        if not self._rows:
            QMessageBox.information(self, "No Data", "Read registers first.")
            return
        path, _ = QFileDialog.getSaveFileName(
            self, "Export Registers", "registers.csv", "CSV Files (*.csv)")
        if not path:
            return
        with open(path, "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=["addr","dec","hex","bin","value"])
            w.writeheader(); w.writerows(self._rows)
        QMessageBox.information(self, "Exported", f"Saved to:\n{path}")


# ── Data Logger Tab ────────────────────────────────────────────────────────────
class LoggerTab(QWidget):
    def __init__(self):
        super().__init__()
        self._worker    = None
        self._all_rows  = []   # (ts, [rows])
        self._build_ui()

    def _build_ui(self):
        root = QVBoxLayout(self)
        root.setSpacing(10)

        # ── Config ──
        cfg_grp = QGroupBox("Logger Configuration")
        cg = QGridLayout(cfg_grp)
        cg.setSpacing(8)

        cg.addWidget(QLabel("IP Address:"), 0, 0)
        self.ip_edit = QLineEdit("192.168.1.1")
        cg.addWidget(self.ip_edit, 0, 1)

        cg.addWidget(QLabel("Port:"), 0, 2)
        self.port_spin = QSpinBox()
        self.port_spin.setRange(1, 65535)
        self.port_spin.setValue(502)
        cg.addWidget(self.port_spin, 0, 3)

        cg.addWidget(QLabel("Unit ID:"), 1, 0)
        self.unit_spin = QSpinBox()
        self.unit_spin.setRange(1, 247)
        self.unit_spin.setValue(1)
        cg.addWidget(self.unit_spin, 1, 1)

        cg.addWidget(QLabel("Function Code:"), 1, 2)
        self.fc_combo = QComboBox()
        self.fc_combo.addItems([
            "FC01 — Coils", "FC02 — Discrete Inputs",
            "FC03 — Holding Registers", "FC04 — Input Registers",
        ])
        self.fc_combo.setCurrentIndex(2)
        cg.addWidget(self.fc_combo, 1, 3)

        cg.addWidget(QLabel("Start Address:"), 2, 0)
        self.start_spin = QSpinBox()
        self.start_spin.setRange(0, 65535)
        cg.addWidget(self.start_spin, 2, 1)

        cg.addWidget(QLabel("Count:"), 2, 2)
        self.count_spin = QSpinBox()
        self.count_spin.setRange(1, 125)
        self.count_spin.setValue(5)
        cg.addWidget(self.count_spin, 2, 3)

        cg.addWidget(QLabel("Poll Interval (s):"), 3, 0)
        self.interval_spin = QDoubleSpinBox()
        self.interval_spin.setRange(0.1, 3600.0)
        self.interval_spin.setValue(1.0)
        self.interval_spin.setSingleStep(0.5)
        cg.addWidget(self.interval_spin, 3, 1)

        self.autoscroll_chk = QCheckBox("Auto-scroll")
        self.autoscroll_chk.setChecked(True)
        cg.addWidget(self.autoscroll_chk, 3, 2)

        btn_row = QHBoxLayout()
        self.start_btn = QPushButton("▶  Start Logging")
        self.start_btn.clicked.connect(self._start)
        self.stop_btn_l = QPushButton("■  Stop")
        self.stop_btn_l.setObjectName("stop_btn")
        self.stop_btn_l.clicked.connect(self._stop)
        self.stop_btn_l.setEnabled(False)
        self.clear_btn = QPushButton("✕  Clear")
        self.clear_btn.clicked.connect(self._clear)
        self.export_btn = QPushButton("⬇  Export CSV")
        self.export_btn.setObjectName("export_btn")
        self.export_btn.clicked.connect(self._export_csv)
        btn_row.addWidget(self.start_btn)
        btn_row.addWidget(self.stop_btn_l)
        btn_row.addWidget(self.clear_btn)
        btn_row.addStretch()
        btn_row.addWidget(self.export_btn)
        cg.addLayout(btn_row, 4, 0, 1, 4)
        root.addWidget(cfg_grp)

        # ── Status ──
        stat_row = QHBoxLayout()
        self.led = make_led(False)
        self.status_lbl = QLabel("Stopped")
        self.status_lbl.setStyleSheet(f"color: {TEXT_DIM};")
        self.sample_count_lbl = QLabel("Samples: 0")
        self.sample_count_lbl.setStyleSheet(f"color: {TEXT_DIM};")
        stat_row.addWidget(self.led)
        stat_row.addWidget(self.status_lbl)
        stat_row.addStretch()
        stat_row.addWidget(self.sample_count_lbl)
        root.addLayout(stat_row)

        # ── Log table ──
        log_grp = QGroupBox("Live Log")
        lv = QVBoxLayout(log_grp)
        self.table = QTableWidget(0, 3)
        self.table.setHorizontalHeaderLabels(["Timestamp", "Address", "Value"])
        self.table.horizontalHeader().setSectionResizeMode(QHeaderView.Stretch)
        self.table.setAlternatingRowColors(True)
        self.table.setEditTriggers(QTableWidget.NoEditTriggers)
        lv.addWidget(self.table)
        root.addWidget(log_grp)

    def _set_running(self, running: bool):
        self.start_btn.setEnabled(not running)
        self.stop_btn_l.setEnabled(running)
        color = SUCCESS if running else TEXT_DIM
        self.led.setStyleSheet(
            f"background-color: {color}; border-radius: 7px;"
            f"border: 1px solid {'#2eff9a' if running else '#555'};"
        )
        self.status_lbl.setText("Logging…" if running else "Stopped")
        self.status_lbl.setStyleSheet(f"color: {SUCCESS if running else TEXT_DIM};")

    def _start(self):
        fc = self.fc_combo.currentIndex() + 1
        self._worker = LoggerWorker(
            self.ip_edit.text().strip(), self.port_spin.value(),
            self.unit_spin.value(), fc,
            self.start_spin.value(), self.count_spin.value(),
            3.0, self.interval_spin.value()
        )
        self._worker.new_rows.connect(self._on_rows)
        self._worker.error.connect(self._on_error)
        self._worker.start()
        self._set_running(True)

    def _stop(self):
        if self._worker:
            self._worker.stop()
            self._worker.wait(3000)
        self._set_running(False)

    def _on_rows(self, rows: list, ts: str):
        self._all_rows.append((ts, rows))
        self.sample_count_lbl.setText(f"Samples: {len(self._all_rows)}")
        for row in rows:
            r = self.table.rowCount()
            self.table.insertRow(r)
            self.table.setItem(r, 0, QTableWidgetItem(ts))
            self.table.setItem(r, 1, QTableWidgetItem(str(row["addr"])))
            val_item = QTableWidgetItem(row.get("value", "—"))
            v = row.get("value","")
            if v == "ON":
                val_item.setForeground(QColor(SUCCESS))
            elif v == "OFF":
                val_item.setForeground(QColor(DANGER))
            self.table.setItem(r, 2, val_item)
        if self.autoscroll_chk.isChecked():
            self.table.scrollToBottom()

    def _on_error(self, msg: str):
        r = self.table.rowCount()
        self.table.insertRow(r)
        item = QTableWidgetItem(datetime.now().strftime("%H:%M:%S.%f")[:-3])
        self.table.setItem(r, 0, item)
        err_item = QTableWidgetItem(f"ERROR: {msg}")
        err_item.setForeground(QColor(DANGER))
        self.table.setItem(r, 1, err_item)

    def _clear(self):
        self.table.setRowCount(0)
        self._all_rows.clear()
        self.sample_count_lbl.setText("Samples: 0")

    def _export_csv(self):
        if not self._all_rows:
            QMessageBox.information(self, "No Data", "Start logging first.")
            return
        path, _ = QFileDialog.getSaveFileName(
            self, "Export Log", "modbus_log.csv", "CSV Files (*.csv)")
        if not path:
            return
        with open(path, "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["Timestamp", "Address", "Value", "Hex"])
            for ts, rows in self._all_rows:
                for row in rows:
                    w.writerow([ts, row["addr"],
                                 row.get("value",""), row.get("hex","")])
        QMessageBox.information(self, "Exported", f"Saved to:\n{path}")

    def closeEvent(self, event):
        self._stop()
        super().closeEvent(event)


# ── Main Window ────────────────────────────────────────────────────────────────
class MainWindow(QMainWindow):
    def __init__(self):
        super().__init__()
        self.setWindowTitle("Industrial Modbus TCP Scanner")
        self.setMinimumSize(960, 680)
        self._build_ui()

    def _build_ui(self):
        tabs = QTabWidget()
        tabs.addTab(ScannerTab(), "  Network Scanner  ")
        tabs.addTab(RegisterTab(), "  Register Reader  ")
        tabs.addTab(LoggerTab(),   "  Data Logger  ")
        self.setCentralWidget(tabs)

        sb = self.statusBar()
        sb.showMessage("Ready — no scan performed yet")

        if not PYMODBUS_AVAILABLE:
            self.statusBar().showMessage(
                "⚠  pymodbus not installed — install with: pip install pymodbus"
            )

    def closeEvent(self, event):
        # propagate close to tabs so logger thread stops cleanly
        for i in range(self.centralWidget().count()):
            w = self.centralWidget().widget(i)
            if hasattr(w, 'closeEvent'):
                w.closeEvent(event)
        super().closeEvent(event)


# ── Entry point ────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    app = QApplication(sys.argv)
    app.setStyle("Fusion")
    app.setStyleSheet(STYLE)

    pal = QPalette()
    pal.setColor(QPalette.Window,          QColor(DARK_BG))
    pal.setColor(QPalette.WindowText,      QColor(TEXT_PRIMARY))
    pal.setColor(QPalette.Base,            QColor(PANEL_BG))
    pal.setColor(QPalette.AlternateBase,   QColor(WIDGET_BG))
    pal.setColor(QPalette.Text,            QColor(TEXT_PRIMARY))
    pal.setColor(QPalette.Button,          QColor(WIDGET_BG))
    pal.setColor(QPalette.ButtonText,      QColor(TEXT_PRIMARY))
    pal.setColor(QPalette.Highlight,       QColor(ACCENT_BLUE))
    pal.setColor(QPalette.HighlightedText, QColor("#ffffff"))
    app.setPalette(pal)

    window = MainWindow()
    window.show()
    sys.exit(app.exec_())
