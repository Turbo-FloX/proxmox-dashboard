# Proxmox Cluster Dashboard

Dashboard web read-only (16:9, optimisé affichage TV) pour monitorer un cluster Proxmox VE : 3 nœuds + NAS (NAS via Beszel) + PBS (Proxmox Backup Server). Auto-refresh 3s, sparklines en temps réel, sondes de température (CPU, NVMe PCIe, ACPI/PCH, SFP+), arrays RAID avec espace restant.

![stack](https://img.shields.io/badge/stack-Flask%20%2B%20vanilla%20JS-22C55E) ![mode](https://img.shields.io/badge/mode-read--only-blue)

## Fonctionnalités

- **5 cartes live** : CPU/RAM pleine largeur avec graphiques en aire, disque, température, uptime, load
- **Sondes thermiques** en chips colorés (seuils 65°C / 80°C) : CPU, NVMe (PCIe), ACPI (PCH), carte SFP+ quand disponible
- **NAS** : métriques via l'agent [Beszel](https://beszel.dev), débit I/O read/write, arrays RAID avec **espace restant** par array
- **PBS** : CPU/RAM + utilisation du datastore avec espace restant
- **Auto-refresh 3s**, aucun élément clicable (pur affichage mural)
- Design glassmorphism dark, polices Fira Code / Fira Sans

## Architecture

```
┌────────────┐   API token    ┌──────────┐
│  Dashboard │ ─────────────► │ Proxmox  │  (3 nœuds, /api2/json)
│  (Flask)   │ ── SSH ──────► │ nodes    │  (sensors, smartctl)
│            │ ── SSH/SQLite ─► │ Beszel   │  (NAS: stats + SMART, CT 1000)
│            │ ── SSH ──────► │ PBS      │  (datastore usage)
└────────────┘                └──────────┘
```

## Installation

```bash
pip install -r requirements.txt

# Variables d'environnement (voir .env.example)
export PROXMOX_NODES_JSON='{"10.0.0.11":"node1","10.0.0.12":"node2","10.0.0.13":"node3"}'
export PROXMOX_API_TOKEN_ID='...'
export PROXMOX_API_TOKEN_SECRET='...'
export PROXMOX_SSH_USER='root'
export NAS_IP='10.0.0.20'
export PBS_IP='10.0.0.30'
export BESZEL_HOST_NODE='10.0.0.12'
export BESZEL_CT_ID='1000'
export BESZEL_NAS_SYSTEM_ID='...'
export BESZEL_PROX_SYSTEM_IDS_JSON='{"10.0.0.11":"..."}'

python app.py   # écoute sur 0.0.0.0:8080 (HOST/PORT surchargeables)
```

## Configuration

| Variable | Description |
|---|---|
| `PROXMOX_NODES_JSON` | `{"<ip>": "<nom>"}` des nœuds du cluster |
| `PROXMOX_API_TOKEN_ID` / `PROXMOX_API_TOKEN_SECRET` | Token API Proxmox (PVEAPIToken) |
| `PROXMOX_SSH_USER` | Utilisateur SSH sur les nœuds (NOPASSWD recommandé) |
| `NAS_IP` / `NAS_SSH_USER` | NAS (SSH direct ou via Beszel) |
| `PBS_IP` | Proxmox Backup Server |
| `BESZEL_HOST_NODE` / `BESZEL_CT_ID` | Nœud hébergeant le hub Beszel + ID du CT |
| `BESZEL_NAS_SYSTEM_ID` | ID du système NAS dans Beszel |
| `BESZEL_PROX_SYSTEM_IDS_JSON` | `{"<ip nœud>": "<system_id beszel>"}` |
| `HOST` / `PORT` | Bind du serveur Flask (défaut `0.0.0.0:8080`) |

## API

- `GET /` — dashboard HTML
- `GET /api/data` — JSON complet (nodes, history sparklines, timestamp)
- `GET /health` — healthcheck

## Notes

- Le NAS NAS est monitoré via l'agent Beszel (stats temps réel + SMART). Les arrays RAID non exportés en NFS affichent « reste — » plutôt qu'une valeur estimée.
- Aucun secret n'est en dur dans le code : tout passe par variables d'environnement (voir `.env.example`).
