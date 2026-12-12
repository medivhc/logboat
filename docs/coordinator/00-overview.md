# logboat 协调者总览
阶段0：W-01 设计（采集/传输/存储/查询）→W-02 骨架。
阶段1：W-10 节点 agent（tracekit NDJSON 跟读+journalctl 适配）；W-11 压缩流式传输（断点续传）；W-12 聚合存储（SQLite 分区+保留策略）；W-13 查询 CLI+Web UI；W-14 告警规则（日志模式匹配→nexus 通知）；W-15 e2e。
D1：机器可读优先（NDJSON 全链路）；D2：聚合点部署 VPS。
