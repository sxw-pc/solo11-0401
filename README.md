# 网格代理交接窗口与服务连续性裁定台

离线 Python/SQLite 云原生控制面模拟器。命名空间契约和 Pod 模板确定代理所有者；
代理发布保留协议能力与前代链；握手和应用就绪共同决定端点；服务承诺约束下一波
可排水的实例数。每一步留下版本、决定和证据，单 Pod 就绪不代表服务连续。

```bash
python -m pip install . --no-deps --no-build-isolation
python -m mesh_window contract --fixture examples/contract-normal.json --db demo.sqlite
python -m mesh_window rollout --fixture examples/rollout-normal.json --db rollout.sqlite
python -m mesh_window handoff --fixture examples/handoff-normal.json --db handoff.sqlite
python -m mesh_window handoff --fixture examples/handoff-failure.json --db failure.sqlite
python -m unittest discover -s tests -v
```

`examples/contract-manual-conflict.json` 与 `examples/rollout-failure.json` 分别复现
代理双重所有权和协议缺口。`handoff-failure.json` 使服务最低实例承诺失效。
首版不处理真实 Kubernetes 集群、网卡、证书和出站流量。

后续可扩展：双代理临时共存、证书轮换、故障域容量、出站捕获、遥测可信度、
多网卡选择、Pod 资源承诺、无代理工作负载迁入。
