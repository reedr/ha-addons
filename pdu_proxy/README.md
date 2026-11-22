# PDU Proxy

Transparent TCP relay for the pool dehumidifier (Seresco/DAS NE controller) cloud reports.
Point the PDU's server address at Home Assistant (port `listen_port`, default 1030); the app
forwards every byte unchanged to `upstream_host:upstream_port` (Seresco, 54.208.1.11) and logs
each chunk in both directions as JSON lines in `/share/pdu_proxy/YYYY-MM-DD.jsonl` and on MQTT
`pdu_proxy/raw`. Used to decode the register writes against the WebSentry portal values.
