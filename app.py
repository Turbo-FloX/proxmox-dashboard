
#!/usr/bin/env python3
"""
Proxmox Cluster Dashboard - 16:9 Web Dashboard
Runs on CT 127, monitors 3 Proxmox nodes + NAS via API/SSH
"""
import os
import json
import time
import logging
import subprocess
import re
from datetime import datetime
from threading import Thread, Lock
from concurrent.futures import ThreadPoolExecutor

import requests
from flask import Flask, render_template, jsonify, request
from flask_caching import Cache

# Configuration: IP -> Node Name (override with PROXMOX_NODES_JSON env, e.g. '{"10.0.0.1":"node1"}')
PROXMOX_NODES = json.loads(os.environ.get("PROXMOX_NODES_JSON", "{}")) or {
    "10.0.0.11": "node1",
    "10.0.0.12": "node2",
    "10.0.0.13": "node3",
}

# NAS Configuration (set via environment or edit here)
NAS_IP = os.environ.get("NAS_IP", "10.0.0.20")  # override via env
NAS_SSH_USER = os.environ.get("NAS_SSH_USER", "admin")
NAS_NAME = "NAS"

# PBS (Proxmox Backup Server)
PBS_IP = os.environ.get("PBS_IP", "10.0.0.30")  # override via env
PBS_NAME = "PBS"

# History ring buffer for sparklines (max points per metric)
HIST_MAX = 180
history = {}  # node_key -> {"cpu": [...], "mem": [...], "disk": [...], "temp": [...]}
hist_lock = Lock()

# API credentials from environment
PROXMOX_API_TOKEN_ID = os.environ.get("PROXMOX_API_TOKEN_ID")
PROXMOX_API_TOKEN_SECRET = os.environ.get("PROXMOX_API_TOKEN_SECRET")
PROXMOX_SSH_USER = os.environ.get("PROXMOX_SSH_USER", "root")
PBS_SSH_USER = os.environ.get("PBS_SSH_USER", PROXMOX_SSH_USER)

app = Flask(__name__)
app.config["CACHE_TYPE"] = "SimpleCache"
app.config["CACHE_DEFAULT_TIMEOUT"] = 10
cache = Cache(app)

# Global state for background updates
dashboard_data = {}
data_lock = Lock()
last_update = 0

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class ProxmoxAPI:
    """Proxmox API client for fetching cluster/node data"""
    
    def __init__(self):
        self.token_id = PROXMOX_API_TOKEN_ID
        self.token_secret = PROXMOX_API_TOKEN_SECRET
        self.session = requests.Session()
        self.session.headers.update({
            "Authorization": f"PVEAPIToken={self.token_id}={self.token_secret}",
            "Accept": "application/json",
        })
        self.session.verify = False  # Self-signed certs on Proxmox
        requests.packages.urllib3.disable_warnings()
    
    def _request(self, node_ip, node_name, endpoint):
        """Make API request to a specific node using its node name"""
        url = f"https://{node_ip}:8006/api2/json/nodes/{node_name}{endpoint}"
        try:
            resp = self.session.get(url, timeout=5)
            if resp.status_code == 501:
                # Node offline in cluster: query another node for its data
                return self._request_via_any(node_name, endpoint)
            resp.raise_for_status()
            return resp.json().get("data", [])
        except requests.exceptions.ConnectionError:
            logger.warning(f"Connection failed for {node_name} ({node_ip}), trying via cluster")
            return self._request_via_any(node_name, endpoint)
        except Exception as e:
            logger.error(f"API error for {node_name} ({node_ip}){endpoint}: {e}")
            return None

    def _request_via_any(self, node_name, endpoint):
        """Query any reachable cluster node for another node's data (works when target is offline)."""
        for proxy_ip, proxy_name in PROXMOX_NODES.items():
            if proxy_ip == self.session.headers.get("X-Proxy-Ip"):
                continue
            url = f"https://{proxy_ip}:8006/api2/json/nodes/{node_name}{endpoint}"
            try:
                resp = self.session.get(url, timeout=5)
                if resp.status_code in (501, 595, 596, 597, 598):
                    continue
                resp.raise_for_status()
                return resp.json().get("data", [])
            except Exception:
                continue
        return "CONNECTION_FAILED"
    
    def _post(self, node_ip, node_name, endpoint):
        """Make POST request to a specific node"""
        url = f"https://{node_ip}:8006/api2/json/nodes/{node_name}{endpoint}"
        try:
            resp = self.session.post(url, timeout=10)
            resp.raise_for_status()
            return resp.json()
        except Exception as e:
            logger.error(f"POST error for {node_name} ({node_ip}){endpoint}: {e}")
            raise
    
    def get_node_status(self, node_ip, node_name):
        return self._request(node_ip, node_name, "/status")
    
    def get_node_sensors(self, node_ip, node_name):
        return self._request(node_ip, node_name, "/sensors")
    
    def get_vms(self, node_ip, node_name):
        return self._request(node_ip, node_name, "/qemu") or []
    
    def get_containers(self, node_ip, node_name):
        return self._request(node_ip, node_name, "/lxc") or []
    
    def get_node_tasks(self, node_ip, node_name, limit=20):
        return self._request(node_ip, node_name, f"/tasks?limit={limit}") or []


proxmox = ProxmoxAPI()


def format_bytes(bytes_val):
    if bytes_val is None:
        return "N/A"
    for unit in ["B", "KB", "MB", "GB", "TB"]:
        if bytes_val < 1024:
            return f"{bytes_val:.1f} {unit}"
        bytes_val /= 1024
    return f"{bytes_val:.1f} PB"


def format_uptime(seconds):
    if seconds is None:
        return "N/A"
    days = int(seconds // 86400)
    hours = int((seconds % 86400) // 3600)
    mins = int((seconds % 3600) // 60)
    if days:
        return f"{days}j {hours}h {mins}m"
    elif hours:
        return f"{hours}h {mins}m"
    return f"{mins}m"


def get_cpu_temp_ssh(node_ip, ssh_user=None):
    """Get CPU package temperature via SSH using sensors -u command"""
    user = ssh_user or PROXMOX_SSH_USER
    try:
        result = subprocess.run(
            ["ssh", "-o", "ConnectTimeout=5", "-o", "StrictHostKeyChecking=no",
             f"{user}@{node_ip}", "sensors", "-u"],
            capture_output=True, text=True, timeout=10
        )
        if result.returncode != 0 and "temp" not in result.stdout:
            logger.warning(f"sensors command failed on {node_ip}: {result.stderr[:200]}")
            return None

        package_temp = None
        core_temps = []
        k10_tctl = None
        current_section = None
        current_chip = None

        for line in result.stdout.split('\n'):
            stripped = line.strip()
            if stripped and not line.startswith(' ') and stripped.endswith(':'):
                current_chip = stripped[:-1]
                current_section = None
                continue

            if line.startswith('  '):
                # sensors -u raw format: "  temp1_input: 45600000" or plain "  Tctl: +45.6°C"
                m = re.match(r'\s+(\S+?):\s+\+?([\d.]+)', line)
                if m:
                    name, val = m.group(1), float(m.group(2))
                    if name.endswith('_input') and val > 1000:  # millidegrees
                        val = val / 1000.0
                    if current_chip and current_chip.startswith('k10temp') and name in ('Tctl', 'Tdie', 'temp1_input'):
                        k10_tctl = val
                    elif name.startswith('Package id') or (name == 'temp1_input' and current_chip and current_chip.startswith('coretemp')):
                        package_temp = val
                    elif name.startswith('Core ') or (name.startswith('temp') and name.endswith('_input') and current_chip and current_chip.startswith('coretemp') and name != 'temp1_input'):
                        core_temps.append(val)

        if package_temp is not None:
            return package_temp
        elif k10_tctl is not None:
            return k10_tctl
        elif core_temps:
            return sum(core_temps) / len(core_temps)
        return None
    except subprocess.TimeoutExpired:
        logger.warning(f"SSH sensors timeout for {node_ip}")
        return None
    except Exception as e:
        logger.error(f"Error getting CPU temp via SSH for {node_ip}: {e}")
        return None


def is_root_disk(device, node_ip, ssh_user=None):
    """Check if a device is the root disk (holds /) on the given node via SSH.
    Handles LVM (/dev/mapper/pve-root on /dev/sdX3) by matching any partition of the device."""
    user = ssh_user or PROXMOX_SSH_USER
    try:
        result = subprocess.run(
            ["ssh", "-o", "ConnectTimeout=5", "-o", "StrictHostKeyChecking=no",
             f"{user}@{node_ip}", "sudo", "sh", "-c",
             f"findmnt -n -o SOURCE / | grep -qE '^{device}([0-9]+)?$' && echo ROOT || echo NOTROOT"],
            capture_output=True, text=True, timeout=10
        )
        return "ROOT" in result.stdout
    except Exception:
        return False


def get_smart_data(node_ip, ssh_user=None, root_only=False, beszel_system_id=None):
    """Fetch SMART data for disks on a node. Prefers Beszel when beszel_system_id is given,
    falls back to SSH smartctl. root_only=True keeps only the root disk (SSH path)."""
    if beszel_system_id:
        disks = get_smart_data_beszel(beszel_system_id)
        if disks:
            return disks
    return get_smart_data_ssh(node_ip, ssh_user=ssh_user, root_only=root_only)


def get_smart_data_beszel(system_id):
    """Get SMART devices for a system from Beszel hub DB (physical disks, not mdraid)."""
    data = query_beszel_systems([system_id])
    entry = data.get(system_id)
    if not entry:
        return []
    disks = []
    for sd in entry.get("smart_devices", []):
        if sd.get("type") == "mdraid":
            continue  # skip virtual RAID devices; we want physical disks
        attrs = {a.get("n"): a for a in (sd.get("attributes") or [])}
        disks.append({
            "device": sd.get("name", "unknown"),
            "model": sd.get("model", "Unknown"),
            "serial": sd.get("serial") or "N/A",
            "firmware": sd.get("firmware") or "N/A",
            "size": format_bytes(sd.get("capacity", 0)),
            "capacity_bytes": sd.get("capacity", 0),
            "health": sd.get("state", "UNKNOWN"),
            "temperature": sd.get("temp") or None,
            "power_on_hours": sd.get("hours", 0),
            "power_cycles": sd.get("cycles", 0),
            "is_nvme": sd.get("type") == "nvme",
            "type": sd.get("type", "unknown"),
            "attributes": {},
        })
    return disks


def get_smart_data_ssh(node_ip, ssh_user=None, root_only=False):
    """Fetch SMART data for disks on a node via SSH. root_only=True keeps only the root disk."""
    user = ssh_user or PROXMOX_SSH_USER
    disks = []

    try:
        # First, scan for disks
        scan_result = subprocess.run(
            ["ssh", "-o", "ConnectTimeout=5", "-o", "StrictHostKeyChecking=no",
             f"{user}@{node_ip}", "sudo", "smartctl", "--scan"],
            capture_output=True, text=True, timeout=10
        )
        if scan_result.returncode != 0 and not scan_result.stdout.strip().startswith('/dev/'):
            logger.warning(f"smartctl --scan failed on {node_ip}: {scan_result.stderr[:200]}")
            return disks

        # Parse scan output: /dev/nvme0 -d nvme # /dev/nvme0, NVMe device
        for line in scan_result.stdout.strip().split('\n'):
            line = line.strip()
            if not line or line.startswith('#'):
                continue
            parts = line.split()
            if len(parts) < 1:
                continue
            device = parts[0]
            device_type = None
            if len(parts) >= 3 and parts[1] == '-d':
                device_type = parts[2]

            if root_only and not is_root_disk(device, node_ip, user):
                continue

            # Get SMART data for this device
            smart_result = subprocess.run(
                ["ssh", "-o", "ConnectTimeout=5", "-o", "StrictHostKeyChecking=no",
                 f"{user}@{node_ip}", "sudo", "smartctl", "-a", device] + (["-d", device_type] if device_type else []),
                capture_output=True, text=True, timeout=15
            )
            if smart_result.returncode != 0 and "PASSED" not in smart_result.stdout and "SMART Health" not in smart_result.stdout:
                logger.warning(f"smartctl -a {device} failed on {node_ip}")
                continue

            # Parse SMART output (returncode 0 or output containing health info)
            disk_info = parse_smart_output(smart_result.stdout, device)
            if disk_info:
                disks.append(disk_info)
                
    except subprocess.TimeoutExpired:
        logger.warning(f"SMART scan timeout for {node_ip}")
    except Exception as e:
        logger.error(f"Error getting SMART data for {node_ip}: {e}")
    
    return disks


def parse_smart_output(output, device):
    """Parse smartctl -a output and extract key metrics"""
    lines = output.split('\n')
    
    disk_info = {
        "device": device,
        "model": "Unknown",
        "serial": "Unknown",
        "firmware": "Unknown",
        "size": "Unknown",
        "health": "UNKNOWN",
        "temperature": None,
        "power_on_hours": 0,
        "power_cycles": 0,
        "reallocated_sectors": 0,
        "pending_sectors": 0,
        "uncorrectable_sectors": 0,
        "percentage_used": None,
        "available_spare": None,
        "is_nvme": "nvme" in device.lower(),
        "attributes": {}
    }
    
    in_smart_section = False
    in_attributes = False
    
    for line in lines:
        stripped = line.strip()
        
        # Model/Serial/Firmware
        if stripped.startswith('Model Number:'):
            disk_info["model"] = stripped.split(':', 1)[1].strip()
        elif stripped.startswith('Serial Number:'):
            disk_info["serial"] = stripped.split(':', 1)[1].strip()
        elif stripped.startswith('Firmware Version:'):
            disk_info["firmware"] = stripped.split(':', 1)[1].strip()
        elif 'Size/Capacity:' in stripped or 'User Capacity:' in stripped:
            # Extract size
            import re
            match = re.search(r'\[([\d.]+ [KMGT]B)\]', stripped)
            if match:
                disk_info["size"] = match.group(1)
            else:
                disk_info["size"] = stripped.split(':', 1)[1].strip()
        
        # Health status
        elif 'SMART overall-health self-assessment test result:' in stripped:
            if 'PASSED' in stripped:
                disk_info["health"] = "PASSED"
            elif 'FAILED' in stripped:
                disk_info["health"] = "FAILED"
            else:
                disk_info["health"] = "UNKNOWN"
        
        # NVMe specific
        elif 'Percentage Used:' in stripped:
            match = re.search(r'(\d+)%', stripped)
            if match:
                disk_info["percentage_used"] = int(match.group(1))
        elif 'Available Spare:' in stripped and 'Threshold' not in stripped:
            match = re.search(r'(\d+)%', stripped)
            if match:
                disk_info["available_spare"] = int(match.group(1))
        elif 'Critical Warning:' in stripped:
            match = re.search(r'0x([0-9a-fA-F]+)', stripped)
            if match:
                disk_info["critical_warning"] = match.group(1)
        
        # Temperature (both NVMe and SATA)
        elif 'Temperature:' in stripped and 'Threshold' not in stripped and 'Time' not in stripped:
            match = re.search(r'(\d+)\s*Celsius', stripped)
            if match:
                disk_info["temperature"] = int(match.group(1))
        elif 'Temperature Sensor' in stripped:
            match = re.search(r'(\d+)\s*Celsius', stripped)
            if match and disk_info["temperature"] is None:
                disk_info["temperature"] = int(match.group(1))
        
        # Power on hours
        elif 'Power On Hours:' in stripped or 'Power_On_Hours' in stripped:
            match = re.search(r'(\d+)', stripped)
            if match:
                disk_info["power_on_hours"] = int(match.group(1))
        
        # Power cycles
        elif 'Power Cycles:' in stripped or 'Power_Cycle_Count' in stripped:
            match = re.search(r'(\d+)', stripped)
            if match:
                disk_info["power_cycles"] = int(match.group(1))
        
        # Reallocated sectors (SATA)
        elif 'Reallocated_Sector_Ct' in stripped or 'Reallocated Sector Count' in stripped:
            parts = stripped.split()
            for i, p in enumerate(parts):
                if p.isdigit() and i > 0:
                    disk_info["reallocated_sectors"] = int(p)
                    break
        
        # Current pending sectors (SATA)
        elif 'Current_Pending_Sector' in stripped or 'Current Pending Sector' in stripped:
            parts = stripped.split()
            for i, p in enumerate(parts):
                if p.isdigit() and i > 0:
                    disk_info["pending_sectors"] = int(p)
                    break
        
        # Uncorrectable sectors (SATA)
        elif 'Uncorrectable_Sector_Ct' in stripped or 'Offline_Uncorrectable' in stripped:
            parts = stripped.split()
            for i, p in enumerate(parts):
                if p.isdigit() and i > 0:
                    disk_info["uncorrectable_sectors"] = int(p)
                    break
        
        # Collect all attributes for SATA drives
        elif in_attributes and stripped and not stripped.startswith('ID#'):
            parts = stripped.split()
            if len(parts) >= 10 and parts[0].isdigit():
                attr_id = parts[0]
                attr_name = parts[1]
                attr_value = parts[3] if len(parts) > 3 else '0'
                attr_worst = parts[4] if len(parts) > 4 else '0'
                attr_thresh = parts[5] if len(parts) > 5 else '0'
                attr_raw = parts[9] if len(parts) > 9 else '0'
                disk_info["attributes"][attr_name] = {
                    "id": attr_id,
                    "value": attr_value,
                    "worst": attr_worst,
                    "thresh": attr_thresh,
                    "raw": attr_raw
                }
        
        # Section markers
        elif '=== START OF SMART DATA SECTION ===' in stripped:
            in_smart_section = True
        elif 'ID#' in stripped and 'ATTRIBUTE_NAME' in stripped:
            in_attributes = True
        elif in_attributes and (not stripped or not stripped[0].isdigit()):
            in_attributes = False
    
    return disk_info


# Beszel hub configuration (CT 1000 on node2 node)
BESZEL_HOST_NODE = os.environ.get("BESZEL_HOST_NODE", "10.0.0.12")
BESZEL_CT_ID = os.environ.get("BESZEL_CT_ID", "1000")
BESZEL_NAS_SYSTEM_ID = os.environ.get("BESZEL_NAS_SYSTEM_ID", "<nas-system-id>")
BESZEL_PROX_SYSTEM_IDS = json.loads(os.environ.get("BESZEL_PROX_SYSTEM_IDS_JSON", "{}")) or {
    "10.0.0.11": "<system-id-1>",
    "10.0.0.12": "<system-id-2>",
    "10.0.0.13": "<system-id-3>",
}
BESZEL_SSH_USER = os.environ.get("PROXMOX_SSH_USER", "Hermes")

BESZEL_QUERY_SCRIPT = r'''
import sqlite3, json, sys
system_id = sys.argv[1] if len(sys.argv) > 1 else "<nas-system-id>"
system_ids = sys.argv[2].split(",") if len(sys.argv) > 2 else [system_id]
con = sqlite3.connect('/opt/beszel/beszel_data/data.db')
con.row_factory = sqlite3.Row
cur = con.cursor()
result = {"system_id": system_id, "systems": {}}
for sid in system_ids:
    r = {"system_id": sid}
    cur.execute("SELECT * FROM systems WHERE id=?", (sid,))
    sys_row = cur.fetchone()
    if sys_row:
        s = dict(sys_row)
        try: s["info"] = json.loads(s.get("info", "{}"))
        except: s["info"] = {}
        r["system"] = s
    cur.execute("SELECT * FROM system_details WHERE system=?", (sid,))
    det = cur.fetchone()
    if det: r["details"] = dict(det)
    cur.execute("SELECT * FROM system_stats WHERE system=? ORDER BY updated DESC LIMIT 1", (sid,))
    stats_row = cur.fetchone()
    if stats_row:
        st = dict(stats_row)
        try: st["stats"] = json.loads(st.get("stats", "{}"))
        except: st["stats"] = {}
        r["stats"] = st["stats"]
        r["stats_updated"] = st.get("updated")
    cur.execute("SELECT * FROM smart_devices WHERE system=?", (sid,))
    smart = []
    for row in cur.fetchall():
        d = dict(row)
        try: d["attributes"] = json.loads(d.get("attributes", "[]"))
        except: d["attributes"] = []
        smart.append(d)
    r["smart_devices"] = smart
    result["systems"][sid] = r
# keep old single-system shape for backward compat
if len(system_ids) == 1:
    result.update(result["systems"][system_ids[0]])
print(json.dumps(result, default=str))
'''


def get_nas_nfs_volumes():
    """Probe NFS exports allowed for node2 and return df for each mounted volume."""
    volumes = []
    candidates = ["/volume1/VMs", "/volume4/ISO", "/volume2", "/volume3", "/volume1", "/volume4"]
    for export in candidates:
        try:
            mnt = f"/mnt/nas_{export.replace('/', '_')}"
            cmd = (
                f"sudo mkdir -p {mnt} && "
                f"sudo mount -t nfs -o ro,vers=3,timeo=3 {NAS_IP}:{export} {mnt} 2>/dev/null && "
                f"df -B1 --output=source,size,used,avail,pcent {mnt} | tail -1 && "
                f"sudo umount {mnt} 2>/dev/null"
            )
            result = subprocess.run(
                ["ssh", "-o", "ConnectTimeout=5", "-o", "StrictHostKeyChecking=no",
                 f"{BESZEL_SSH_USER}@{BESZEL_HOST_NODE}", cmd],
                capture_output=True, text=True, timeout=12
            )
            if result.returncode == 0 and result.stdout.strip():
                parts = result.stdout.strip().split()
                if len(parts) >= 5:
                    volumes.append({
                        "name": export,
                        "export": export,
                        "total": int(parts[1]),
                        "used": int(parts[2]),
                        "avail": int(parts[3]),
                        "usage_pct": float(parts[4].rstrip('%')),
                    })
        except Exception as e:
            logger.warning(f"NFS volume {export} error: {e}")
    return volumes


def get_nas_data_beszel():
    """Fetch NAS data from Beszel hub (CT 1000 on node2) via SSH + pct exec"""
    return query_beszel_systems([BESZEL_NAS_SYSTEM_ID]).get(BESZEL_NAS_SYSTEM_ID)


def query_beszel_systems(system_ids):
    """Query Beszel DB for multiple systems. Returns {system_id: data}."""
    ids = [s for s in system_ids if s]
    if not ids:
        return {}
    try:
        cmd = [
            "ssh", "-o", "ConnectTimeout=5", "-o", "StrictHostKeyChecking=no",
            f"{BESZEL_SSH_USER}@{BESZEL_HOST_NODE}",
            f"sudo pct exec {BESZEL_CT_ID} -- python3 - {ids[0]} {','.join(ids)}"
        ]
        result = subprocess.run(
            cmd, input=BESZEL_QUERY_SCRIPT,
            capture_output=True, text=True, timeout=20
        )
        if result.returncode != 0:
            logger.warning(f"Beszel query failed: {result.stderr[:200]}")
            return {}
        output = result.stdout
        json_start = output.find('{"system_id"')
        if json_start == -1:
            logger.warning("No JSON found in Beszel output")
            return {}
        data = json.loads(output[json_start:])
        return data.get("systems", {})
    except Exception as e:
        logger.warning(f"Beszel multi-query error: {e}")
        return {}


CPU_TEMP_KEYS = ("coretemp_package_id_0", "k10temp_tctl", "asusec_cpu")
# PCIe SFP+/NIC card sensors (e.g. eth0_mac_temperature, eth0_phy_temperature, ixgbe/…)
SFP_TEMP_RE = re.compile(r"(?:^|_)(eth\d*|nic\d*|sfp\S*|ixgbe|i40e|mlx\S*|phy|mac)(?:_|$)", re.I)
PCI_TEMP_RE = re.compile(r"(nvme|pci|pcie|acpitz|acpi)", re.I)


def filter_display_temps(t):
    """Keep only CPU, PCIe/SFP+ NIC card and other PCI-adapter temperatures for display."""
    out = {}
    for k, v in (t or {}).items():
        if not isinstance(v, (int, float)):
            continue
        if k in CPU_TEMP_KEYS or SFP_TEMP_RE.search(k) or PCI_TEMP_RE.search(k):
            out[k] = v
    return out


def get_sfp_temp(t):
    """PCIe SFP+ card temperature (NIC MAC/PHY sensor) if present."""
    for k, v in (t or {}).items():
        if isinstance(v, (int, float)) and SFP_TEMP_RE.search(k):
            return v
    return None


def get_sfp_temp_ssh(node_ip, ssh_user="Hermes"):
    """SFP+ module temperature (DOM) via ethtool -m on the 10G NIC ports.
    Returns None when no DOM sensor (e.g. passive DAC cable) or unreachable."""
    cmd = (
        "for i in /sys/class/net/*; do n=$(basename $i); "
        "drv=$(readlink $i/device/driver 2>/dev/null | xargs -r basename 2>/dev/null); "
        "case $drv in ixgbe|i40e|mlx4_en|mlx5_core|bnxt_en|qede|icen) "
        "sudo -n ethtool -m $n 2>/dev/null | grep -i 'temperature' | head -1;; esac; done"
    )
    try:
        result = subprocess.run(
            ["ssh", "-o", "ConnectTimeout=5", "-o", "StrictHostKeyChecking=no",
             f"{ssh_user}@{node_ip}", cmd],
            capture_output=True, text=True, timeout=10
        )
        for line in result.stdout.splitlines():
            m = re.search(r'(-?\d+(?:\.\d+)?)\s*C\b', line, re.I)
            if m:
                return float(m.group(1))
    except Exception as e:
        logger.warning(f"SFP temp SSH error on {node_ip}: {e}")
    return None


def get_prox_beszel_temps():
    """Get CPU temps for Proxmox nodes from Beszel (more reliable than SSH sensors)."""
    temps = {}
    ids = [s for s in BESZEL_PROX_SYSTEM_IDS.values() if s]
    data = query_beszel_systems(ids)
    for ip, sid in BESZEL_PROX_SYSTEM_IDS.items():
        if not sid or sid not in data:
            continue
        st = data[sid].get("stats", {})
        t = st.get("t", {})
        cpu_temp = t.get("coretemp_package_id_0") or t.get("k10temp_tctl") or t.get("asusec_cpu")
        nvme_temp = t.get("nvme_composite")
        # max of all temps as fallback
        all_t = [v for k, v in t.items() if isinstance(v, (int, float)) and v > 0 and v < 120]
        max_temp = max(all_t) if all_t else None
        temps[ip] = {"cpu_temp": cpu_temp, "nvme_temp": nvme_temp, "max_temp": max_temp,
                     "sfp_temp": get_sfp_temp(t), "temps": filter_display_temps(t)}
    return temps

def parse_beszel_nas(data):
    """Parse one Beszel system entry (NAS) into dashboard format."""
    system = data.get("system", {})
    info = system.get("info", {})
    details = data.get("details", {})
    stats = data.get("stats", {})
    smart_raw = data.get("smart_devices", [])

    # Parse SMART devices into dashboard format
    smart_disks = []
    for sd in smart_raw:
        attrs = {a["n"]: a for a in (sd.get("attributes") or [])}
        disk = {
            "device": sd.get("name", "unknown"),
            "model": sd.get("model", "Unknown"),
            "serial": sd.get("serial") or "N/A",
            "firmware": sd.get("firmware") or "N/A",
            "size": format_bytes(sd.get("capacity", 0)),
            "capacity_bytes": sd.get("capacity", 0),
            "health": sd.get("state", "UNKNOWN"),
            "temperature": sd.get("temp") or None,
            "power_on_hours": sd.get("hours", 0),
            "power_cycles": sd.get("cycles", 0),
            "is_nvme": sd.get("type") == "nvme",
            "type": sd.get("type", "unknown"),
            "raid_level": attrs.get("RaidLevel", {}).get("rs"),
            "raid_state": attrs.get("ArrayState", {}).get("rs"),
            "raid_disks": attrs.get("RaidDisks", {}).get("rv"),
            "sync_action": attrs.get("SyncAction", {}).get("rs"),
            "attributes": {},
        }
        # Keep physical disks only in smart_disks; mdraid arrays go to raid_arrays
        if disk["type"] != "mdraid":
            smart_disks.append(disk)

    # Extract temperatures from stats — NAS has no SFP+ card: display CPU only
    temps = stats.get("t", {})
    cpu_temp = temps.get("coretemp_package_id_0") or temps.get("k10temp_tctl") or temps.get("asusec_cpu")
    nvme_temp = temps.get("nvme_composite")
    sfp_temp = None  # the 3 Proxmox nodes have the SFP+ card, not the NAS
    max_temp = max([v for v in temps.values() if isinstance(v, (int, float))]) if temps else None

    disk_pct = stats.get("dp", 0)
    disk_read_mbps = stats.get("dr", 0)
    disk_write_mbps = stats.get("dw", 0)
    dio = stats.get("dio", [0, 0])
    dios = stats.get("dios", [])

    mem_pct = info.get("mp", stats.get("mp", 0))
    mem_total = details.get("memory", 0)
    mem_used = int(mem_total * mem_pct / 100) if mem_total and mem_pct else 0

    nfs_volumes = get_nas_nfs_volumes()

    disk_total_gb = stats.get("d", 0)
    disk_used_gb = stats.get("du", 0)

    raid_arrays = []
    for sd in smart_raw:  # iterate raw Beszel devices so mdraid arrays are still included
        if sd.get("type") != "mdraid":
            continue
        attrs = {a["n"]: a for a in (sd.get("attributes") or [])}
        cap = sd.get("capacity", 0)
        total_bytes = cap
        used_bytes = None
        if sd.get("name") == "/dev/md1":
            used_bytes = int(disk_used_gb * 1e9) if disk_used_gb else None
            total_bytes = int(disk_total_gb * 1e9) if disk_total_gb else cap
        else:
            if nfs_volumes:
                best = min(nfs_volumes, key=lambda v: abs(v["total"] - cap))
                if abs(best["total"] - cap) / max(cap, 1) < 0.3:
                    used_bytes = best["used"]
                    total_bytes = best["total"]

        remaining = (total_bytes - used_bytes) if used_bytes is not None else None
        raid_arrays.append({
            "device": sd.get("name"),
            "raid_level": attrs.get("RaidLevel", {}).get("rs"),
            "raid_state": attrs.get("ArrayState", {}).get("rs"),
            "raid_disks": attrs.get("RaidDisks", {}).get("rv"),
            "health": sd.get("state", "UNKNOWN"),
            "total": total_bytes,
            "used": used_bytes,
            "remaining": remaining,
            "usage_pct": (used_bytes / total_bytes * 100) if (used_bytes is not None and total_bytes) else None,
        })

    return {
        "name": "NAS NAS",
        "ip": system.get("host", NAS_IP),
        "online": system.get("status") == "up",
        "cpu_usage": info.get("cpu", stats.get("cpu", 0)),
        "mem_usage": mem_used,
        "mem_total": mem_total,
        "mem_pct": mem_pct,
        "disk_usage": disk_pct,
        "disk_total": 100,
        "disk_read_mbps": disk_read_mbps,
        "disk_write_mbps": disk_write_mbps,
        "disk_io_bytes": dio,
        "disk_io_per_sec": dios,
        "cpu_temp": cpu_temp,
        "nvme_temp": nvme_temp,
        "sfp_temp": sfp_temp,
        "max_temp": max_temp,
        "temps": {k: v for k, v in temps.items() if k in CPU_TEMP_KEYS},  # NAS: CPU only, no SFP+ card
        "uptime": info.get("u", 0),
        "loadavg": info.get("la", stats.get("la", [0, 0, 0])),
        "volumes": nfs_volumes,
        "raid_arrays": raid_arrays,
        "smart_disks": smart_disks,
        "source": "beszel",
        "hostname": details.get("hostname", ""),
        "cpu_model": details.get("cpu", ""),
        "cores": details.get("cores", 0),
        "os": details.get("os_name", ""),
        "kernel": details.get("kernel", ""),
    }


def get_nas_data_beszel_full():
    """Fetch NAS data from Beszel and parse it. Returns dict or None."""
    try:
        raw = get_nas_data_beszel()
        if not raw:
            return None
        return parse_beszel_nas(raw)
    except subprocess.TimeoutExpired:
        logger.warning("Beszel NAS query timeout")
        return None
    except Exception as e:
        logger.error(f"Error getting NAS data from Beszel: {e}")
        return None


def get_nas_data():
    """Fetch NAS data - try Beszel first, then SSH fallback"""
    # Try Beszel first (most reliable for NAS NAS)
    beszel_data = get_nas_data_beszel_full()
    if beszel_data:
        return beszel_data

    # Fallback to SSH if Beszel fails
    logger.info("Beszel unavailable, falling back to SSH for NAS")
    if NAS_IP == "<set-NAS_IP>":
        logger.info("NAS IP not configured, skipping")
        return None
    
    try:
        # Test connection first
        test_result = subprocess.run(
            ["ssh", "-o", "ConnectTimeout=5", "-o", "StrictHostKeyChecking=no",
             f"{NAS_SSH_USER}@{NAS_IP}", "echo", "ok"],
            capture_output=True, text=True, timeout=5
        )
        if test_result.returncode != 0:
            logger.warning(f"NAS connection failed: {test_result.stderr}")
            return None
        
        # Get uptime
        uptime_result = subprocess.run(
            ["ssh", "-o", "ConnectTimeout=5", "-o", "StrictHostKeyChecking=no",
             f"{NAS_SSH_USER}@{NAS_IP}", "cat", "/proc/uptime"],
            capture_output=True, text=True, timeout=5
        )
        uptime = 0
        if uptime_result.returncode == 0:
            uptime = float(uptime_result.stdout.split()[0])
        
        # Get load average
        load_result = subprocess.run(
            ["ssh", "-o", "ConnectTimeout=5", "-o", "StrictHostKeyChecking=no",
             f"{NAS_SSH_USER}@{NAS_IP}", "cat", "/proc/loadavg"],
            capture_output=True, text=True, timeout=5
        )
        loadavg = [0, 0, 0]
        if load_result.returncode == 0:
            loadavg = [float(x) for x in load_result.stdout.split()[:3]]
        
        # Get CPU usage (from /proc/stat)
        cpu_result = subprocess.run(
            ["ssh", "-o", "ConnectTimeout=5", "-o", "StrictHostKeyChecking=no",
             f"{NAS_SSH_USER}@{NAS_IP}", "bash", "-c", "grep '^cpu ' /proc/stat"],
            capture_output=True, text=True, timeout=5
        )
        cpu_usage = 0
        if cpu_result.returncode == 0:
            parts = cpu_result.stdout.split()
            if len(parts) >= 8:
                user, nice, system, idle, iowait, irq, softirq = map(int, parts[1:8])
                total = user + nice + system + idle + iowait + irq + softirq
                cpu_usage = (total - idle - iowait) / total * 100 if total > 0 else 0
        
        # Get memory
        mem_result = subprocess.run(
            ["ssh", "-o", "ConnectTimeout=5", "-o", "StrictHostKeyChecking=no",
             f"{NAS_SSH_USER}@{NAS_IP}", "cat", "/proc/meminfo"],
            capture_output=True, text=True, timeout=5
        )
        mem_total = 0
        mem_available = 0
        mem_used = 0
        if mem_result.returncode == 0:
            for line in mem_result.stdout.split('\n'):
                if line.startswith('MemTotal:'):
                    mem_total = int(line.split()[1]) * 1024
                elif line.startswith('MemAvailable:'):
                    mem_available = int(line.split()[1]) * 1024
            mem_used = mem_total - mem_available if mem_total > 0 else 0
        
        # Get disk usage (root filesystem)
        disk_result = subprocess.run(
            ["ssh", "-o", "ConnectTimeout=5", "-o", "StrictHostKeyChecking=no",
             f"{NAS_SSH_USER}@{NAS_IP}", "df", "-B1", "/"],
            capture_output=True, text=True, timeout=5
        )
        disk_total = 0
        disk_used = 0
        if disk_result.returncode == 0:
            lines = disk_result.stdout.strip().split('\n')
            if len(lines) > 1:
                parts = lines[1].split()
                if len(parts) >= 4:
                    disk_total = int(parts[1])
                    disk_used = int(parts[2])
        
        # Get volumes/partitions (all mounted filesystems)
        vol_result = subprocess.run(
            ["ssh", "-o", "ConnectTimeout=5", "-o", "StrictHostKeyChecking=no",
             f"{NAS_SSH_USER}@{NAS_IP}", "df", "-B1", "-T"],
            capture_output=True, text=True, timeout=5
        )
        volumes = []
        if vol_result.returncode == 0:
            for line in vol_result.stdout.strip().split('\n')[1:]:
                parts = line.split()
                if len(parts) >= 7:
                    fstype = parts[1]
                    total = int(parts[2])
                    used = int(parts[3])
                    mountpoint = parts[6]
                    usage_pct = (used / total * 100) if total > 0 else 0
                    volumes.append({
                        "name": mountpoint.replace('/', '_').replace('_', '/', 1) if mountpoint != '/' else 'root',
                        "mountpoint": mountpoint,
                        "fstype": fstype,
                        "total": total,
                        "used": used,
                        "usage_pct": round(usage_pct, 1),
                    })
        
        # Get temperature
        cpu_temp = get_cpu_temp_ssh(NAS_IP, NAS_SSH_USER)
        smart_disks = get_smart_data(NAS_IP, NAS_SSH_USER)
        
        return {
            "name": NAS_NAME,
            "ip": NAS_IP,
            "online": True,
            "cpu_usage": cpu_usage,
            "mem_usage": mem_used,
            "mem_total": mem_total,
            "disk_usage": disk_used,
            "disk_total": disk_total,
            "cpu_temp": cpu_temp,
            "uptime": uptime,
            "loadavg": loadavg,
            "volumes": volumes,
            "smart_disks": smart_disks,
        }
    except subprocess.TimeoutExpired:
        logger.warning(f"NAS SSH timeout for {NAS_IP}")
        return None
    except Exception as e:
        logger.error(f"Error getting NAS data: {e}")
        return None


def get_pbs_specs():
    """CPU/RAM/uptime/loadavg of the PBS VM via SSH (two /proc/stat samples for CPU%)."""
    cmd = (
        "set -- $(grep '^cpu ' /proc/stat); u1=$2;n1=$3;s1=$4;i1=$5;w1=$6;q1=$7;qq1=$8; "
        "sleep 1; "
        "set -- $(grep '^cpu ' /proc/stat); u2=$2;n2=$3;s2=$4;i2=$5;w2=$6;q2=$7;qq2=$8; "
        "tot=$((u2+n2+s2+i2+w2+q2+qq2-u1-n1-s1-i1-w1-q1-qq1)); "
        "idl=$((i2+w2-i1-w1)); "
        "awk -v t=$tot -v id=$idl 'BEGIN{ if (t>0) printf \"CPU %.2f\\n\", (t-id)*100.0/t; else print \"CPU 0\" }'; "
        "free -b | awk '/^Mem:/{printf \"MEM %d %d\\n\", $2, $3}'; "
        "awk '{printf \"UP %.0f\\n\", $1}' /proc/uptime; "
        "awk '{printf \"LA %s %s %s\\n\", $1, $2, $3}' /proc/loadavg"
    )
    try:
        result = subprocess.run(
            ["ssh", "-o", "ConnectTimeout=5", "-o", "StrictHostKeyChecking=no",
             f"{PBS_SSH_USER}@{PBS_IP}", cmd],
            capture_output=True, text=True, timeout=12
        )
        specs = {"cpu_usage": 0, "mem_total": 0, "mem_usage": 0, "uptime": 0, "loadavg": [0, 0, 0]}
        for line in result.stdout.splitlines():
            if line.startswith("CPU "):
                specs["cpu_usage"] = float(line.split()[1])
            elif line.startswith("MEM "):
                _, tot, used = line.split()
                specs["mem_total"] = int(tot); specs["mem_usage"] = int(used)
            elif line.startswith("UP "):
                specs["uptime"] = int(float(line.split()[1]))
            elif line.startswith("LA "):
                specs["loadavg"] = [float(x) for x in line.split()[1:4]]
        return specs
    except Exception as e:
        logger.warning(f"PBS specs error: {e}")
        return {"cpu_usage": 0, "mem_total": 0, "mem_usage": 0, "uptime": 0, "loadavg": [0, 0, 0]}


def get_pbs_data():
    """Fetch PBS datastore usage + specs (CPU/RAM) via SSH"""
    store_name = "BKP-NAS"
    specs = get_pbs_specs()
    try:
        # Try official PBS API first
        result = subprocess.run(
            ["ssh", "-o", "ConnectTimeout=5", "-o", "StrictHostKeyChecking=no",
             f"{PBS_SSH_USER}@{PBS_IP}",
             "sudo -n proxmox-backup-manager datastore list --output-format json 2>/dev/null"],
            capture_output=True, text=True, timeout=10
        )
        if result.returncode == 0 and result.stdout.strip().startswith("["):
            import json as _json
            stores = _json.loads(result.stdout)
            if stores:
                best = max(stores, key=lambda s: s.get("total", 0))
                if best.get("total"):
                    return {
                        "name": PBS_NAME,
                        "ip": PBS_IP,
                        "online": True,
                        **specs,
                        "datastore": best.get("name", "BKP-NAS"),
                        "disk_total": int(best.get("total", 0)),
                        "disk_usage": int(best.get("used", 0)),
                        "disk_avail": int(best.get("avail", 0)),
                        "disk_pct": (best.get("used", 0) / best.get("total", 1) * 100) if best.get("total") else 0,
                    }
                else:
                    store_name = best.get("name", "BKP-NAS")
        # Fallback: df on the datastore mount (BKP-NAS is an NFS mount)
        result = subprocess.run(
            ["ssh", "-o", "ConnectTimeout=5", "-o", "StrictHostKeyChecking=no",
             f"{PBS_SSH_USER}@{PBS_IP}",
             "sudo -n df -B1 --output=source,size,used,avail,pcent /mnt/BKP 2>/dev/null | tail -1 || df -B1 --output=source,size,used,avail,pcent /mnt/BKP 2>/dev/null | tail -1 || df -B1 --output=source,size,used,avail,pcent / | tail -1"],
            capture_output=True, text=True, timeout=10
        )
        parts = result.stdout.strip().split()
        if len(parts) >= 5:
            total = int(parts[1]); used = int(parts[2]); avail = int(parts[3])
            pct = float(parts[4].rstrip('%'))
            return {
                "name": PBS_NAME,
                "ip": PBS_IP,
                "online": True,
                **specs,
                "datastore": store_name,
                "disk_total": total,
                "disk_usage": used,
                "disk_avail": avail,
                "disk_pct": pct,
            }
    except Exception as e:
        logger.warning(f"PBS fetch error: {e}")
    return {
        "name": PBS_NAME, "ip": PBS_IP, "online": False,
        **specs,
        "datastore": "", "disk_total": 0, "disk_usage": 0, "disk_avail": 0, "disk_pct": 0,
    }


def record_history(key, cpu=None, mem=None, disk=None, temp=None):
    """Append metrics to ring buffer"""
    with hist_lock:
        h = history.setdefault(key, {"cpu": [], "mem": [], "disk": [], "temp": []})
        if cpu is not None: h["cpu"].append(round(cpu, 2)); h["cpu"] = h["cpu"][-HIST_MAX:]
        if mem is not None: h["mem"].append(round(mem, 2)); h["mem"] = h["mem"][-HIST_MAX:]
        if disk is not None: h["disk"].append(round(disk, 2)); h["disk"] = h["disk"][-HIST_MAX:]
        if temp is not None: h["temp"].append(round(temp, 1)); h["temp"] = h["temp"][-HIST_MAX:]


def get_history():
    with hist_lock:
        return {k: {m: list(v) for m, v in h.items()} for k, h in history.items()}


def fetch_node_data(node_ip, node_name, beszel_temps):
    """Fetch one Proxmox node (runs in a worker thread)."""
    logger.info(f"Fetching data from {node_name} ({node_ip})")
    
    status = proxmox.get_node_status(node_ip, node_name)
    sensors = proxmox.get_node_sensors(node_ip, node_name)
    vms = proxmox.get_vms(node_ip, node_name)
    containers = proxmox.get_containers(node_ip, node_name)
    tasks = proxmox.get_node_tasks(node_ip, node_name, 10)
    
    node_online = status not in [None, "CONNECTION_FAILED"]
    # Beszel may still have cached data for an offline node: keep it for temps, but do NOT mark the node online
    bz = beszel_temps.get(node_ip, {})

    vm_list = []
    if node_online and isinstance(vms, list):
        for vm in vms:
            if not isinstance(vm, dict):
                continue
            vm_list.append({
                "vmid": vm.get("vmid"),
                "name": vm.get("name", f"VM-{vm.get('vmid')}"),
                "status": vm.get("status", "unknown"),
                "cpu": vm.get("cpu", 0) * 100,
                "mem": vm.get("mem", 0),
                "maxmem": vm.get("maxmem", 1),
                "disk": vm.get("disk", 0),
                "maxdisk": vm.get("maxdisk", 1),
                "uptime": vm.get("uptime", 0),
            })
    
    ct_list = []
    if node_online and isinstance(containers, list):
        for ct in containers:
            if not isinstance(ct, dict):
                continue
            ct_list.append({
                "vmid": ct.get("vmid"),
                "name": ct.get("name", f"CT-{ct.get('vmid')}"),
                "status": ct.get("status", "unknown"),
                "cpu": ct.get("cpu", 0) * 100,
                "mem": ct.get("mem", 0),
                "maxmem": ct.get("maxmem", 1),
                "disk": ct.get("disk", 0),
                "maxdisk": ct.get("maxdisk", 1),
                "uptime": ct.get("uptime", 0),
            })
    
    cpu_temp = bz.get("cpu_temp")
    smart_disks = []
    sfp_temp = bz.get("sfp_temp")
    if node_online:
        if cpu_temp is None:
            cpu_temp = get_cpu_temp_ssh(node_ip, ssh_user="Hermes")
        if sfp_temp is None:
            sfp_temp = get_sfp_temp_ssh(node_ip, ssh_user="Hermes")
        smart_disks = get_smart_data(node_ip, ssh_user="Hermes", root_only=True,
                                     beszel_system_id=BESZEL_PROX_SYSTEM_IDS.get(node_ip))  # physical disks via Beszel, root via SSH
    node_temps = dict(beszel_temps.get(node_ip, {}).get("temps", {}))
    if sfp_temp is not None:
        node_temps["sfpplus_module"] = sfp_temp

    node_info = {
        "name": node_name,
        "ip": node_ip,
        "online": node_online,
        "cpu_usage": 0,
        "mem_usage": 0,
        "mem_total": 0,
        "disk_usage": 0,
        "disk_total": 0,
        "cpu_temp": cpu_temp,
        "uptime": 0,
        "loadavg": [0, 0, 0],
        "vms": vm_list,
        "containers": ct_list,
        "tasks": tasks[:10] if node_online and isinstance(tasks, list) else [],
        "sensors": sensors if sensors and sensors != "CONNECTION_FAILED" else [],
        "nvme_temp": beszel_temps.get(node_ip, {}).get("nvme_temp"),
        "sfp_temp": sfp_temp,
        "cached": (not node_online and bool(bz)),
        "max_temp": beszel_temps.get(node_ip, {}).get("max_temp"),
        "temps": node_temps,
        "smart_disks": smart_disks,
    }
    
    if node_online and status:
        if isinstance(status, dict):
            s = status
        elif isinstance(status, list) and status:
            s = status[0]
        else:
            s = {}
        node_info["cpu_usage"] = s.get("cpu", 0) * 100
        node_info["mem_usage"] = s.get("memory", {}).get("used", 0)
        node_info["mem_total"] = s.get("memory", {}).get("total", 1)
        node_info["disk_usage"] = s.get("rootfs", {}).get("used", 0)
        node_info["disk_total"] = s.get("rootfs", {}).get("total", 1)
        node_info["uptime"] = s.get("uptime", 0)
        loadavg = s.get("loadavg", [0, 0, 0])
        node_info["loadavg"] = [float(x) for x in loadavg]
    
    
    # Record history for sparklines
    mem_pct_val = (node_info["mem_usage"] / node_info["mem_total"] * 100) if node_info["mem_total"] else 0
    disk_pct_val = (node_info["disk_usage"] / node_info["disk_total"] * 100) if node_info["disk_total"] else 0
    record_history(node_ip, cpu=node_info["cpu_usage"], mem=mem_pct_val,
                   disk=disk_pct_val, temp=node_info["cpu_temp"])
    return node_ip, node_info

def fetch_all_data():
    """Fetch data from all nodes"""
    global dashboard_data, last_update
    
    nodes_data = {}
    
    # Beszel temps for Proxmox nodes (reliable even when SSH sensors parsing fails)
    beszel_temps = get_prox_beszel_temps()


    # Fetch Proxmox nodes in parallel (a down node must not block the others)
    with ThreadPoolExecutor(max_workers=len(PROXMOX_NODES)) as ex:
        futures = [ex.submit(fetch_node_data, ip, name, beszel_temps) for ip, name in PROXMOX_NODES.items()]
        for fut in futures:
            try:
                ip, info = fut.result()
                nodes_data[ip] = info
            except Exception as e:
                logger.error(f"Node fetch error: {e}")

    # Fetch NAS data
    nas_data = get_nas_data()
    if nas_data:
        nodes_data["nas"] = nas_data
        record_history("nas", cpu=nas_data.get("cpu_usage"),
                       mem=nas_data.get("mem_pct"),
                       disk=nas_data.get("disk_usage"),
                       temp=nas_data.get("cpu_temp"))
    else:
        nodes_data["nas"] = {
            "name": "NAS NAS",
            "ip": NAS_IP,
            "online": False,
            "cpu_usage": 0,
            "mem_usage": 0,
            "mem_total": 0,
            "mem_pct": 0,
            "disk_usage": 0,
            "disk_total": 100,
            "cpu_temp": None,
            "nvme_temp": None,
            "max_temp": None,
            "temps": {},
            "uptime": 0,
            "loadavg": [0, 0, 0],
            "volumes": [],
            "raid_arrays": [],
            "smart_disks": [],
            "source": "none",
            "hostname": "",
            "cpu_model": "",
            "cores": 0,
            "os": "",
            "kernel": "",
        }
    
    # Fetch PBS data
    nodes_data["pbs"] = get_pbs_data()
    pbs = nodes_data["pbs"]
    record_history("pbs", cpu=pbs.get("cpu_usage"),
                   mem=(pbs.get("mem_usage") / pbs.get("mem_total") * 100) if pbs.get("mem_total") else None,
                   disk=pbs.get("disk_pct"))
    
    with data_lock:
        dashboard_data = {
            "nodes": nodes_data,
            "history": get_history(),
            "timestamp": datetime.now().isoformat(),
            "last_update": time.time(),
        }
        last_update = time.time()


def background_updater():
    while True:
        try:
            fetch_all_data()
        except Exception as e:
            logger.error(f"Background update error: {e}")
        time.sleep(3)


updater_thread = Thread(target=background_updater, daemon=True)
updater_thread.start()


@app.route("/")
def index():
    return render_template(
        "dashboard.html",
        nodes=PROXMOX_NODES,
        nodes_json=json.dumps(PROXMOX_NODES),
        nas_name=NAS_NAME,
    )


@app.route("/api/data")
def api_data():
    with data_lock:
        return jsonify(dashboard_data)


@app.route("/api/node/<node_ip>/vm/<int:vmid>/<action>")
def vm_action(node_ip, vmid, action):
    if action not in ["start", "stop", "shutdown", "reboot"]:
        return jsonify({"error": "Invalid action"}), 400
    node_name = PROXMOX_NODES.get(node_ip)
    if not node_name:
        return jsonify({"error": "Unknown node"}), 404
    endpoint = f"/qemu/{vmid}/status/{action}"
    try:
        proxmox._post(node_ip, node_name, endpoint)
        return jsonify({"success": True})
    except Exception as e:
        return jsonify({"error": str(e)}), 500


@app.route("/api/node/<node_ip>/ct/<int:vmid>/<action>")
def ct_action(node_ip, vmid, action):
    if action not in ["start", "stop", "shutdown", "reboot"]:
        return jsonify({"error": "Invalid action"}), 400
    node_name = PROXMOX_NODES.get(node_ip)
    if not node_name:
        return jsonify({"error": "Unknown node"}), 404
    endpoint = f"/lxc/{vmid}/status/{action}"
    try:
        proxmox._post(node_ip, node_name, endpoint)
        return jsonify({"success": True})
    except Exception as e:
        return jsonify({"error": str(e)}), 500


@app.route("/health")
def health():
    return jsonify({"status": "ok", "timestamp": datetime.now().isoformat()})


if __name__ == "__main__":
    fetch_all_data()
    app.run(host=os.environ.get("HOST", "0.0.0.0"), port=int(os.environ.get("PORT", "8080")), debug=False, threaded=True)
