# Industrial Modbus TCP Scanner

A professional PyQt5 desktop application for discovering, reading, and logging Modbus TCP devices on industrial networks.

## Features

### Network Scanner
- Scan any IP range (e.g. `192.168.1.1` → `192.168.1.254`) for Modbus TCP devices on port 502
- Multi-threaded scanning (up to 256 threads) for fast results
- Configurable timeout and port
- Displays IP, port, RTT, vendor, product, and status
- Real-time scan log and progress bar
- Export results to CSV

### Register Reader
- Connect to any Modbus TCP slave by IP, port, and Unit ID (1–247)
- Read all four register types:
  - **FC01** — Read Coils (bit output)
  - **FC02** — Read Discrete Inputs (bit input)
  - **FC03** — Read Holding Registers (16-bit R/W)
  - **FC04** — Read Input Registers (16-bit R)
- Values displayed as Decimal, Hex, Binary, and ON/OFF
- LED connection status indicator
- Export register snapshot to CSV

### Data Logger
- Continuously poll any register range at a configurable interval (0.1 s → 1 hour)
- Live table with timestamp, address, and value columns
- Auto-scroll toggle
- Error rows highlighted in red
- Export full log session to CSV

## Requirements

- Python 3.9+
- PyQt5 >= 5.15
- pymodbus >= 3.0

## Installation

```bash
pip install -r requirements.txt
```

## Usage

```bash
python modbusScaner.py
```

## Screenshots

Industrial dark theme with blue/orange accent colours, threaded scanning, and a three-tab layout.

## License

MIT
