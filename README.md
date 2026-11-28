# 岛屿战情室 / Island War Room

独立的2026九合一开票数据中心。运行 `python server.py`（可用环境变量 DB_PATH、PORT）。Railway 通过 Dockerfile 部署，持久卷挂载 `/data`。浏览器每10秒刷新。后台县市长采集器于2026-11-28 16:00 UTC+8 后轮询中选会公开计票网页及公视公开的官方数据转引接口（60秒，异常退避90秒）。严格校验来源时间、投开票所进度、号次及完整候选人集合；拒绝测试数据与预测数字。其他媒体链接尚未接入，不展示假数据。议员、乡镇市区长暂只提供候选人名单。实际票数尚未验证，网站并非官方计票系统。

## 数据来源
- 候选人名单及号次：AlexWei2048/taiwan-map-painter `sources/election-2026/final-roster-audit-20261124.json`；党籍对照 `secondary-roster-crosscheck-20261124.json`；只读复制到独立仓库（2049人）。
- 县市代码、议员选区及公开接口定位：hopehhchen/twn-watch-party-2026 `data/live/towns-2022.json`, `council-2026.json`, `outlets.json`, `night-config.json`。使用其公开事实性字段及路径，不依赖原站运行。
- 实际票数来自中选会及公视公开接口；公视转引中选会，不是独立计票。

不转播视频，不自动判定当选。最终以正式公告为准。