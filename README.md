# 网格代理交接窗口与服务连续性裁定台

离线 Python/SQLite 云原生控制面模拟器。命名空间契约和 Pod 模板确定代理所有者；
代理发布保留协议能力与前代链；握手和应用就绪共同决定端点；服务承诺约束下一波
可排水的实例数。每一步留下版本、决定和证据，单 Pod 就绪不代表服务连续。

## 共享代理槽位合同

服务承诺可以写成按**请求类别**的槽位需求（`service_contract`），而不是单一最低
实例数。多个服务可以引用同一个 Pod UID，但 Pod 可接的类别与总槽位属于它当前已
握手的代理实例：多加一个服务别名不会复制容量。一个请求占一个不可分槽位，必须落
到支持该类别的实例；一次升级请求中每个服务的全部承诺必须同时得到分配，已承诺给
其他服务的槽位也参与核算。

`shared_wave` 把一次服务承诺扩展为联合槽位准入：波次指向要升级的 Pod，容量台在
宿主机真实绑定上搜索这些 Pod 上流量的替代槽位。整体放不下时不会替请求方排序，
而是把每个可行的子集（`alternatives`）作为数据返回；用 `choice` 显式选择子集才
会生成迁移计划。旧的 `promise` / `wave` / `cancel_wave` 单服务接口保持原规则。

## 计划与宿主机两套提交

分配计划不会自动变成流量。`install_plans` 给出控制面安装请求，`host_apply`
（或 `host_install_ack`）是独立的宿主机提交；回执可以丢失而应用已经生效。
宿主机会校验 Pod UID、代理代际和安装身份：同身份改内容拒绝，旧代际的迟到指令
不能覆盖新实例。一次迁移先在目标占住槽位，再以宿主机实际应用证据解除旧绑定；
目标只有计划时 `bind` 返回 `waiting`，绝不撤掉或排水源实例。

`cancel_wave` 只停止升级意图，不删除也不回滚已经生效的接流量事实（迁移进入
`stranded`）。此时 `host_query` 用于找回仍真实存在的绑定，`move` 先应用目标再
用宿主证据释放旧绑定。代理回滚、模板失格或握手代际变化后，容量台以仍真实存在的
绑定和当前可迁入资格重算后续波次。

```bash
python -m pip install . --no-deps --no-build-isolation
python -m mesh_window contract --fixture examples/contract-normal.json --db demo.sqlite
python -m mesh_window rollout --fixture examples/rollout-normal.json --db rollout.sqlite
python -m mesh_window handoff --fixture examples/handoff-normal.json --db handoff.sqlite
python -m mesh_window handoff --fixture examples/handoff-failure.json --db failure.sqlite
python -m mesh_window contract --fixture examples/shared-slots.json --db shared.sqlite
python -m mesh_window host-query --db shared.sqlite
python -m mesh_window host-apply --db shared.sqlite --install '{"install_id":"i1","pod_uid":"pod-a","workload":"orders","release_id":"proxy","generation":1,"bindings":[{"pod_uid":"pod-a","workload":"orders","service":"orders-svc","slot":1,"request_category":"http","category":"http"}]}'
python -m unittest discover -s tests -v
```

`examples/contract-manual-conflict.json` 与 `examples/rollout-failure.json` 分别复现
代理双重所有权和协议缺口。`handoff-failure.json` 使服务最低实例承诺失效。
`examples/shared-slots.json` 复现共享代理争用：S 需要 x、T 需要 y，A 同时懂 x/y
但只有一槽，同时升级 B 与 C 被阻断，并给出两种单独升级的选择。

所有状态均为本机 SQLite 离线模型，不接 Kubernetes 集群、网卡、证书或出站流量。
控制面与宿主机可用两个独立连接观察同一离线库，分别提交。
