import argparse
import asyncio
import datetime
import os
import re
import sqlite3
import threading
import time
from collections import deque
from dataclasses import dataclass
from typing import Optional, List, Dict

import psutil
from textual.app import App, ComposeResult
from textual.widgets import (
    Header, Footer, Static, Label, DataTable, Input, RichLog
)
from textual.containers import Horizontal, Vertical
from textual import work


DB_PATH = "system_monitor.db"
ALERTS_LOG = "alerts.log"
HISTORY_POINTS = 30


@dataclass
class SystemMetrics:
    timestamp: datetime.datetime
    cpu_percent: float
    memory_percent: float
    disk_percent: float
    network_sent: float
    network_recv: float


@dataclass
class AlertRule:
    metric: str
    operator: str
    threshold: float
    active: bool = True


@dataclass
class ProcessInfo:
    pid: int
    name: str
    cpu_percent: float
    memory_percent: float


class HistoryStore:
    def __init__(self, db_path: str = DB_PATH):
        self.db_path = db_path
        self._init_db()

    def _init_db(self):
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS metrics (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp TEXT NOT NULL,
                cpu_percent REAL,
                memory_percent REAL,
                disk_percent REAL,
                network_sent REAL,
                network_recv REAL
            )
        ''')
        cursor.execute('CREATE INDEX IF NOT EXISTS idx_timestamp ON metrics(timestamp)')
        conn.commit()
        conn.close()

    def insert_metrics(self, metrics: SystemMetrics):
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        cursor.execute('''
            INSERT INTO metrics (timestamp, cpu_percent, memory_percent, disk_percent, network_sent, network_recv)
            VALUES (?, ?, ?, ?, ?, ?)
        ''', (
            metrics.timestamp.isoformat(),
            metrics.cpu_percent,
            metrics.memory_percent,
            metrics.disk_percent,
            metrics.network_sent,
            metrics.network_recv
        ))
        conn.commit()
        conn.close()

    def get_report(self, start_date: str, end_date: Optional[str] = None):
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()
        
        query = '''
            SELECT 
                AVG(cpu_percent) as cpu_avg,
                MAX(cpu_percent) as cpu_max,
                MIN(cpu_percent) as cpu_min,
                AVG(memory_percent) as memory_avg,
                MAX(memory_percent) as memory_max,
                MIN(memory_percent) as memory_min,
                AVG(disk_percent) as disk_avg,
                MAX(disk_percent) as disk_max,
                MIN(disk_percent) as disk_min,
                AVG(network_sent) as network_sent_avg,
                MAX(network_sent) as network_sent_max,
                MIN(network_sent) as network_sent_min,
                AVG(network_recv) as network_recv_avg,
                MAX(network_recv) as network_recv_max,
                MIN(network_recv) as network_recv_min,
                COUNT(*) as total_records
            FROM metrics
            WHERE timestamp >= ?
        '''
        params = [start_date]
        
        if end_date:
            query += " AND timestamp <= ?"
            params.append(end_date)
        
        cursor.execute(query, params)
        row = cursor.fetchone()
        conn.close()
        
        if row is None or row['total_records'] == 0:
            return None
        
        return dict(row)


class AlertManager:
    def __init__(self, log_path: str = ALERTS_LOG):
        self.log_path = log_path
        self.rules: List[AlertRule] = []
        self._triggered_alerts: Dict[str, bool] = {}

    def add_rule(self, rule: AlertRule):
        self.rules.append(rule)
        self._triggered_alerts[f"{rule.metric}_{rule.operator}_{rule.threshold}"] = False

    def check_and_log(self, metrics: SystemMetrics) -> List[str]:
        triggered = []
        for rule in self.rules:
            if not rule.active:
                continue
            
            value = getattr(metrics, rule.metric, None)
            if value is None:
                continue
            
            is_alert = False
            if rule.operator == 'above' and value > rule.threshold:
                is_alert = True
            elif rule.operator == 'below' and value < rule.threshold:
                is_alert = True
            
            rule_key = f"{rule.metric}_{rule.operator}_{rule.threshold}"
            if is_alert and not self._triggered_alerts.get(rule_key, False):
                self._triggered_alerts[rule_key] = True
                alert_msg = (
                    f"[{datetime.datetime.now().isoformat()}] ALERT: {rule.metric} {rule.operator} {rule.threshold}% "
                    f"(current: {value:.2f}%)"
                )
                self._log_alert(alert_msg)
                triggered.append(alert_msg)
            elif not is_alert:
                self._triggered_alerts[rule_key] = False
        
        return triggered

    def _log_alert(self, message: str):
        with open(self.log_path, 'a', encoding='utf-8') as f:
            f.write(message + '\n')


class DataCollector:
    def __init__(self, history_points: int = HISTORY_POINTS):
        self.history_points = history_points
        self.cpu_count = psutil.cpu_count() or 1
        self.cpu_history = deque(maxlen=history_points)
        self.memory_history = deque(maxlen=history_points)
        self.disk_history = deque(maxlen=history_points)
        self.network_sent_history = deque(maxlen=history_points)
        self.network_recv_history = deque(maxlen=history_points)
        self._prev_network = psutil.net_io_counters()
        self._prev_time = time.time()

    def collect(self) -> SystemMetrics:
        now = time.time()
        cpu = psutil.cpu_percent(interval=0.1)
        memory = psutil.virtual_memory().percent
        disk = psutil.disk_usage('/').percent
        
        current_network = psutil.net_io_counters()
        time_diff = now - self._prev_time
        if time_diff > 0:
            sent_rate = (current_network.bytes_sent - self._prev_network.bytes_sent) / time_diff / 1024
            recv_rate = (current_network.bytes_recv - self._prev_network.bytes_recv) / time_diff / 1024
        else:
            sent_rate = 0.0
            recv_rate = 0.0
        
        self._prev_network = current_network
        self._prev_time = now
        
        metrics = SystemMetrics(
            timestamp=datetime.datetime.now(),
            cpu_percent=cpu,
            memory_percent=memory,
            disk_percent=disk,
            network_sent=sent_rate,
            network_recv=recv_rate
        )
        
        self.cpu_history.append(cpu)
        self.memory_history.append(memory)
        self.disk_history.append(disk)
        self.network_sent_history.append(sent_rate)
        self.network_recv_history.append(recv_rate)
        
        return metrics

    def get_processes(self, limit: int = 15) -> List[ProcessInfo]:
        processes = []
        for proc in psutil.process_iter(['pid', 'name', 'cpu_percent', 'memory_percent']):
            try:
                info = proc.info
                if info['cpu_percent'] is not None and info['memory_percent'] is not None:
                    normalized_cpu = info['cpu_percent'] / self.cpu_count
                    normalized_cpu = max(0.0, min(100.0, normalized_cpu))
                    processes.append(ProcessInfo(
                        pid=info['pid'],
                        name=info['name'],
                        cpu_percent=normalized_cpu,
                        memory_percent=info['memory_percent']
                    ))
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                continue
        
        processes.sort(key=lambda x: x.cpu_percent, reverse=True)
        return processes[:limit]

    @staticmethod
    def kill_process(pid: int) -> bool:
        try:
            proc = psutil.Process(pid)
            proc.kill()
            return True
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            return False


class ASCIIChart:
    @staticmethod
    def _generate_simple_chart(data: deque, height: int = 3, width: int = 25, label: str = "") -> str:
        if not data:
            return " " * width
        
        data_list = list(data)
        if len(data_list) > width:
            data_list = data_list[-width:]
        
        max_val = max(data_list) if data_list else 1
        min_val = min(data_list) if data_list else 0
        
        if max_val == min_val:
            max_val = min_val + 1
        
        lines = []
        for row in range(height):
            line = ""
            threshold = max_val - (row / (height - 1)) * (max_val - min_val) if height > 1 else max_val
            for i, val in enumerate(data_list):
                if i >= width:
                    break
                if val >= threshold:
                    line += "█"
                else:
                    line += " "
            lines.append(line)
        
        return "\n".join(lines)

    @staticmethod
    def generate(data: deque, height: int = 5, width: int = 25, is_percentage: bool = True) -> str:
        if not data:
            return " " * (width + 8)
        
        data_list = list(data)
        if len(data_list) > width:
            data_list = data_list[-width:]
        
        max_val = max(data_list) if data_list else 1
        min_val = min(data_list) if data_list else 0
        
        if max_val == min_val:
            max_val = min_val + 1
        
        y_label_width = 7
        total_width = width + y_label_width
        
        grid = [[' ' for _ in range(total_width)] for _ in range(height + 1)]
        
        for row in range(height):
            grid[row][y_label_width - 1] = '│'
        
        for col in range(y_label_width, total_width):
            grid[height][col] = '─'
        
        if height >= 0 and y_label_width - 1 >= 0:
            grid[height][y_label_width - 1] = '└'
        
        y_step = (max_val - min_val) / (height - 1) if height > 1 else 0
        for row in range(height):
            value = max_val - row * y_step
            if is_percentage:
                label = f"{value:5.1f}%"
            else:
                label = f"{value:5.0f}"
            label = label[:y_label_width - 1]
            start_col = y_label_width - 1 - len(label)
            for i, char in enumerate(label):
                if start_col + i >= 0 and row < height:
                    grid[row][start_col + i] = char
        
        for i, val in enumerate(data_list):
            if max_val == min_val:
                normalized = 0.5
            else:
                normalized = (val - min_val) / (max_val - min_val)
            y_row = height - 1 - int(round(normalized * (height - 1)))
            
            x_col = y_label_width + i
            
            for row in range(y_row, height):
                if row < height and x_col < total_width:
                    grid[row][x_col] = '█'
        
        lines = []
        for row in range(height + 1):
            lines.append(''.join(grid[row]))
        
        return "\n".join(lines)


class MonitorApp(App):
    CSS_PATH = None
    CSS = """
    Screen {
        background: #1a1a2e;
    }
    
    Header {
        background: #16213e;
        color: #e94560;
        text-style: bold;
    }
    
    Footer {
        background: #16213e;
        color: #0f3460;
    }
    
    .metric-container {
        background: #16213e;
        border: solid #0f3460;
        margin: 1;
        padding: 1;
        width: 50%;
        height: 12;
    }
    
    .alert {
        background: #e94560 20%;
        border: solid #e94560;
    }
    
    .metric-title {
        color: #e94560;
        text-style: bold;
    }
    
    .metric-value {
        color: #ffffff;
        text-style: bold;
    }
    
    #processes {
        background: #16213e;
        border: solid #0f3460;
        margin: 1;
        height: 15;
    }
    
    #command-input {
        background: #16213e;
        border: solid #0f3460;
        margin: 1;
    }
    
    #alerts-log {
        background: #16213e;
        border: solid #0f3460;
        margin: 1;
        height: 8;
    }
    
    DataTable {
        background: transparent;
    }
    
    DataTable > .datatable--header {
        background: #0f3460;
        color: #e94560;
        text-style: bold;
    }
    
    DataTable > .datatable--cursor {
        background: #e94560 30%;
    }
    """

    BINDINGS = [
        ("q", "quit", "Quit"),
        ("c", "clear_alerts", "Clear Alerts"),
    ]

    def __init__(self):
        super().__init__()
        self.collector = DataCollector()
        self.store = HistoryStore()
        self.alert_manager = AlertManager()
        self.current_metrics: Optional[SystemMetrics] = None
        self.running = True
        self.refresh_lock = threading.Lock()

    def compose(self) -> ComposeResult:
        yield Header()
        yield Vertical(
            Horizontal(
                Static(id="cpu-metric", classes="metric-container"),
                Static(id="memory-metric", classes="metric-container"),
            ),
            Horizontal(
                Static(id="disk-metric", classes="metric-container"),
                Static(id="network-metric", classes="metric-container"),
            ),
            DataTable(id="processes"),
            RichLog(id="alerts-log", highlight=True, markup=True),
            Input(id="command-input", placeholder="Enter command: alert add --cpu-above 80 | k <PID> | help"),
        )
        yield Footer()

    def on_mount(self) -> None:
        self.setup_process_table()
        self.update_refresh_loop()

    def setup_process_table(self):
        table = self.query_one("#processes", DataTable)
        table.add_column("PID", width=10)
        table.add_column("Name", width=30)
        table.add_column("CPU%", width=10)
        table.add_column("Memory%", width=10)

    @work(exclusive=True)
    async def update_refresh_loop(self):
        while self.running:
            try:
                await asyncio.to_thread(self.collect_and_update)
            except Exception as e:
                pass
            await asyncio.sleep(1)

    def collect_and_update(self):
        with self.refresh_lock:
            try:
                self.current_metrics = self.collector.collect()
                self.store.insert_metrics(self.current_metrics)
                
                alerts = self.alert_manager.check_and_log(self.current_metrics)
                for alert in alerts:
                    self.call_from_thread(self.log_alert, alert)
                
                self.call_from_thread(self.update_display)
            except Exception as e:
                pass

    def update_display(self):
        if not self.current_metrics:
            return
        
        metrics = self.current_metrics
        
        cpu_alert = self.is_in_alert("cpu_percent", metrics.cpu_percent)
        memory_alert = self.is_in_alert("memory_percent", metrics.memory_percent)
        disk_alert = self.is_in_alert("disk_percent", metrics.disk_percent)
        
        self.update_metric_widget(
            "cpu-metric", "CPU", metrics.cpu_percent,
            self.collector.cpu_history, cpu_alert
        )
        self.update_metric_widget(
            "memory-metric", "Memory", metrics.memory_percent,
            self.collector.memory_history, memory_alert
        )
        self.update_metric_widget(
            "disk-metric", "Disk", metrics.disk_percent,
            self.collector.disk_history, disk_alert
        )
        
        network_widget = self.query_one("#network-metric", Static)
        network_widget.remove_class("alert")
        
        network_chart_sent = ASCIIChart._generate_simple_chart(
            self.collector.network_sent_history, height=3, width=30, label="Sent"
        )
        network_chart_recv = ASCIIChart._generate_simple_chart(
            self.collector.network_recv_history, height=3, width=30, label="Recv"
        )
        
        network_widget.update(
            f"[metric-title]Network[/metric-title]\n"
            f"  Sent: [metric-value]{metrics.network_sent:.2f} KB/s[/metric-value]\n"
            f"{network_chart_sent}\n"
            f"  Recv: [metric-value]{metrics.network_recv:.2f} KB/s[/metric-value]\n"
            f"{network_chart_recv}"
        )
        
        self.update_process_table()

    def is_in_alert(self, metric: str, value: float) -> bool:
        for rule in self.alert_manager.rules:
            if rule.metric == metric and rule.active:
                if rule.operator == 'above' and value > rule.threshold:
                    return True
                elif rule.operator == 'below' and value < rule.threshold:
                    return True
        return False

    def update_metric_widget(self, widget_id: str, title: str, value: float, history: deque, is_alert: bool):
        widget = self.query_one(f"#{widget_id}", Static)
        
        if is_alert:
            widget.add_class("alert")
        else:
            widget.remove_class("alert")
        
        chart = ASCIIChart.generate(history, height=5, width=25)
        widget.update(
            f"[metric-title]{title}[/metric-title]\n"
            f"  Current: [metric-value]{value:.2f}%[/metric-value]\n"
            f"  History (last {len(history)} points):\n"
            f"{chart}"
        )

    def update_process_table(self):
        table = self.query_one("#processes", DataTable)
        processes = self.collector.get_processes()
        
        table.clear()
        for proc in processes:
            table.add_row(
                str(proc.pid),
                proc.name,
                f"{proc.cpu_percent:.1f}",
                f"{proc.memory_percent:.1f}"
            )

    def log_alert(self, message: str):
        log_widget = self.query_one("#alerts-log", RichLog)
        log_widget.write(f"[bold red]{message}[/bold red]")

    def on_input_submitted(self, event: Input.Submitted) -> None:
        command = event.value.strip()
        input_widget = event.input
        input_widget.value = ""
        
        if not command:
            return
        
        log_widget = self.query_one("#alerts-log", RichLog)
        
        if command.startswith("alert add"):
            self.handle_alert_add(command, log_widget)
        elif command.startswith("k ") or command.startswith("kill "):
            self.handle_kill(command, log_widget)
        elif command.startswith("report"):
            self.handle_report(command, log_widget)
        elif command == "help":
            self.show_help(log_widget)
        else:
            log_widget.write(f"[yellow]Unknown command: {command}. Type 'help' for available commands.[/yellow]")

    def handle_alert_add(self, command: str, log_widget: RichLog):
        pattern = r'alert add --(cpu|memory|disk)-(above|below) (\d+(\.\d+)?)'
        match = re.match(pattern, command)
        
        if match:
            metric_map = {
                'cpu': 'cpu_percent',
                'memory': 'memory_percent',
                'disk': 'disk_percent'
            }
            metric = metric_map[match.group(1)]
            operator = match.group(2)
            threshold = float(match.group(3))
            
            rule = AlertRule(metric=metric, operator=operator, threshold=threshold)
            self.alert_manager.add_rule(rule)
            log_widget.write(f"[green]Added alert rule: {metric} {operator} {threshold}%[/green]")
        else:
            log_widget.write(f"[yellow]Invalid alert command. Usage: alert add --cpu-above 80, alert add --memory-below 20[/yellow]")

    def handle_kill(self, command: str, log_widget: RichLog):
        parts = command.split()
        if len(parts) >= 2:
            try:
                pid = int(parts[1])
                success = self.collector.kill_process(pid)
                if success:
                    log_widget.write(f"[green]Process {pid} killed successfully[/green]")
                else:
                    log_widget.write(f"[red]Failed to kill process {pid}: No such process or access denied[/red]")
            except ValueError:
                log_widget.write(f"[yellow]Invalid PID. Usage: k <PID> or kill <PID>[/yellow]")
        else:
            log_widget.write(f"[yellow]Usage: k <PID> or kill <PID>[/yellow]")

    def handle_report(self, command: str, log_widget: RichLog):
        pattern = r'report --start ["\']?([^"\']+)["\']?(?: --end ["\']?([^"\']+)["\']?)?'
        match = re.match(pattern, command)
        
        if match:
            start_date = match.group(1)
            end_date = match.group(2)
            
            try:
                if end_date:
                    report = self.store.get_report(start_date, end_date)
                    log_widget.write(f"[bold blue]--- Report: {start_date} to {end_date} ---[/bold blue]")
                else:
                    report = self.store.get_report(start_date)
                    log_widget.write(f"[bold blue]--- Report: {start_date} to now ---[/bold blue]")
                
                if report:
                    log_widget.write(f"[cyan]Total records: {report['total_records']}[/cyan]")
                    log_widget.write(f"[cyan]CPU:    Avg {report['cpu_avg']:.2f}% | Max {report['cpu_max']:.2f}% | Min {report['cpu_min']:.2f}%[/cyan]")
                    log_widget.write(f"[cyan]Memory: Avg {report['memory_avg']:.2f}% | Max {report['memory_max']:.2f}% | Min {report['memory_min']:.2f}%[/cyan]")
                    log_widget.write(f"[cyan]Disk:   Avg {report['disk_avg']:.2f}% | Max {report['disk_max']:.2f}% | Min {report['disk_min']:.2f}%[/cyan]")
                    log_widget.write(f"[cyan]Network Sent: Avg {report['network_sent_avg']:.2f} KB/s | Max {report['network_sent_max']:.2f} KB/s | Min {report['network_sent_min']:.2f} KB/s[/cyan]")
                    log_widget.write(f"[cyan]Network Recv: Avg {report['network_recv_avg']:.2f} KB/s | Max {report['network_recv_max']:.2f} KB/s | Min {report['network_recv_min']:.2f} KB/s[/cyan]")
                else:
                    log_widget.write(f"[yellow]No data found for the specified date range[/yellow]")
            except Exception as e:
                log_widget.write(f"[red]Error generating report: {e}[/red]")
        else:
            log_widget.write(f"[yellow]Invalid report command. Usage: report --start '2025-05-01' [--end '2025-05-02'][/yellow]")

    def show_help(self, log_widget: RichLog):
        help_text = """
[bold]Available Commands:[/bold]

[cyan]Alert Rules:[/cyan]
  alert add --cpu-above 80      - Alert when CPU > 80%
  alert add --memory-below 20    - Alert when Memory < 20%
  alert add --disk-above 90       - Alert when Disk > 90%

[cyan]Process Management:[/cyan]
  k <PID>  or  kill <PID>        - Kill process by PID

[cyan]Reporting:[/cyan]
  report --start '2025-05-01'                  - Report from date to now
  report --start '2025-05-01' --end '2025-05-02'  - Report date range

[cyan]Other:[/cyan]
  help           - Show this help message
  c              - Clear alerts log (keyboard shortcut)
  q              - Quit application (keyboard shortcut)
"""
        log_widget.write(help_text)

    def action_clear_alerts(self):
        log_widget = self.query_one("#alerts-log", RichLog)
        log_widget.clear()
        log_widget.write("[green]Alerts log cleared[/green]")

    def on_quit(self):
        self.running = False


def generate_text_report(start_date: str, end_date: Optional[str] = None) -> str:
    store = HistoryStore()
    report = store.get_report(start_date, end_date)
    
    if not report:
        return "No data found for the specified date range."
    
    if end_date:
        header = f"=== System Monitor Report: {start_date} to {end_date} ==="
    else:
        header = f"=== System Monitor Report: {start_date} to Now ==="
    
    lines = [
        header,
        "=" * len(header),
        "",
        f"Total Records: {report['total_records']}",
        "",
        "CPU Usage:",
        f"  Average: {report['cpu_avg']:.2f}%",
        f"  Maximum: {report['cpu_max']:.2f}%",
        f"  Minimum: {report['cpu_min']:.2f}%",
        "",
        "Memory Usage:",
        f"  Average: {report['memory_avg']:.2f}%",
        f"  Maximum: {report['memory_max']:.2f}%",
        f"  Minimum: {report['memory_min']:.2f}%",
        "",
        "Disk Usage:",
        f"  Average: {report['disk_avg']:.2f}%",
        f"  Maximum: {report['disk_max']:.2f}%",
        f"  Minimum: {report['disk_min']:.2f}%",
        "",
        "Network Traffic (Sent):",
        f"  Average: {report['network_sent_avg']:.2f} KB/s",
        f"  Maximum: {report['network_sent_max']:.2f} KB/s",
        f"  Minimum: {report['network_sent_min']:.2f} KB/s",
        "",
        "Network Traffic (Received):",
        f"  Average: {report['network_recv_avg']:.2f} KB/s",
        f"  Maximum: {report['network_recv_max']:.2f} KB/s",
        f"  Minimum: {report['network_recv_min']:.2f} KB/s",
        "",
        "=" * len(header),
    ]
    
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(description="System Monitor TUI")
    parser.add_argument("--report", action="store_true", help="Generate a text report instead of starting TUI")
    parser.add_argument("--start", type=str, help="Start date for report (YYYY-MM-DD)")
    parser.add_argument("--end", type=str, help="End date for report (YYYY-MM-DD)", default=None)
    
    args = parser.parse_args()
    
    if args.report:
        if not args.start:
            print("Error: --start is required when using --report")
            print("Usage: python monitor.py --report --start '2025-05-01' [--end '2025-05-02']")
            return
        
        report = generate_text_report(args.start, args.end)
        print(report)
    else:
        app = MonitorApp()
        app.run()


if __name__ == "__main__":
    main()
