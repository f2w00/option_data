UV := uv run
WS_HOST ?= 0.0.0.0
WS_PORT ?= 8765

.PHONY: start stream ws bep-collector bep help

help:
	@printf '%s\n' \
	  'make start         启动原数据流、WebSocket、BEP 采集器和图表 HTTP 服务' \
	  'make stream        启动原始 Binance 数据流（main.py）' \
	  'make ws            启动 WebSocket 服务，默认端口 8765' \
	  'make bep-collector 启动 Deribit BEP 采集器' \
	  'make bep           启动图表 HTTP 服务，固定端口 8766'

start: stream ws bep-collector bep

stream:
	nohup $(UV) python main.py > run.log 2>&1 &
	@printf 'main.py started; log: run.log\n'

ws:
	nohup env WS_HOST=$(WS_HOST) WS_PORT=$(WS_PORT) $(UV) python ws_server.py > ws.log 2>&1 &
	@printf 'ws_server.py started on %s:%s; log: ws.log\n' '$(WS_HOST)' '$(WS_PORT)'

bep-collector:
	nohup $(UV) python collect_dte_boundaries.py > bep-collector.log 2>&1 &
	@printf 'collect_dte_boundaries.py started; log: bep-collector.log\n'

bep:
	nohup $(UV) python serve_bep.py > bep.log 2>&1 &
	@printf 'BEP HTTP service started on 0.0.0.0:8766; log: bep.log\n'
