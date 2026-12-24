#!/bin/sh
# SPDX-License-Identifier: Zero-Clause BSD

# Exit immediately if a command exits with a non-zero status
set -e


# 1. Dynamically generate Routes/mqtt.xml for ADS-over-MQTT
mkdir -p /etc/TwinCAT/3.1/Target/Routes
rm -f /etc/TwinCAT/3.1/Target/StaticRoutes.xml

if [ -n "$MQTT_BROKER" ]; then
  cat <<EOF > /etc/TwinCAT/3.1/Target/Routes/mqtt.xml
<?xml version="1.0" encoding="utf-8"?>
<TcConfig xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
xsi:noNamespaceSchemaLocation="http://www.beckhoff.com/schemas/2015/12/TcConfig">
<RemoteConnections>
    <Mqtt Unidirectional="false">
        <Address Port="${MQTT_PORT:-1883}">${MQTT_BROKER}</Address>
        <Topic>${MQTT_TOPIC:-AdsOverMqtt}</Topic>
    </Mqtt>
</RemoteConnections>
</TcConfig>
EOF
fi

# 2. Verify TcSystemServiceUm exists and start it with required options
if [ ! -x /usr/bin/TcSystemServiceUm ]; then
  echo "Error: /usr/bin/TcSystemServiceUm not found or not executable." >&2
  exit 1
fi

mkdir -p /var/run
PIDFILE="/var/run/TcSystemServiceUm.pid"
rm -f "$PIDFILE"


echo "Starting TcSystemServiceUm..."
# Start TcSystemServiceUm
if [ -n "$AMS_NET_ID" ]; then
  echo "Starting TcSystemServiceUm (-p $PIDFILE -i $AMS_NET_ID)..."
  /usr/bin/TcSystemServiceUm -p "$PIDFILE" -i "$AMS_NET_ID" &
else
  echo "Starting TcSystemServiceUm (-p $PIDFILE)..."
  /usr/bin/TcSystemServiceUm -p "$PIDFILE" &
fi
ROUTER_PID=$!

sleep 2

# 3. Start the Python application
uv run python main.py
