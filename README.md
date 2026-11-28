# 岛屿战情室 / ISLAND DECISION DESK

独立的2026九合一开票数据中心。运行 `python server.py`（可用环境变量 DB_PATH、PORT）。Railway 通过 Dockerfile 部署，持久卷挂载 `/data`。浏览器每10秒刷新。后台县市长采集器于2026-11-28 16:00 UTC+8 后轮询中选会公开计票网页（60秒，异常退避90秒）。严格校验来源时间、投开票所进度、号次及完整候选人集合；拒绝测试数据与预测数字。其他媒体链接尚未接入，不展示假数据。议员、乡镇市区长暂只提供候选人名单。实际票数尚未验证，网站并非官方计票系统。

## 数据来源
- 候选人名单及号次：AlexWei2048/taiwan-map-painter `sources/election-2026/final-roster-audit-20261124.json`；党籍对照 `secondary-roster-crosscheck-20261124.json`；只读复制到独立仓库（2049人）。
- 县市代码、议员选区及公开接口定位：hopehhchen/twn-watch-party-2026 `data/live/towns-2022.json`, `council-2026.json`, `outlets.json`, `night-config.json`。使用其公开事实性字段及路径，不依赖原站运行。
- 实际票数来自中选会公开计票网页；各独立媒体待验证数字接口后接入。

不转播视频，不自动判定当选。最终以正式公告为准。

## 地图
22县市边界原样复制自岛屿调色盘 `assets/map-base.json`（blob ef58d7c46ffd0137a000c35f1053119c5f69efaf）；地图来源为内政部国土测绘中心开放行政区边界，经 [taiwan-atlas](https://github.com/dkaoster/taiwan-atlas) 转换、简化和投影。保留 MIT 许可文本 `LICENSE-taiwan-atlas.txt` 和岛屿调色盘许可 `LICENSE-island-palette.txt`。沿用其政党色值、外岛框和主图比例尺，县市标注为独立适配布局；地图不依赖原站网络请求。外岛位置经过移置，仅供选举展示。


## 简体中文显示规范
候选人姓名、政党和选区名称统一采用简体中文；姓名转换保留“乾”字（萧文乾、王乾明、郑乾龙）。原始姓名及其他原始字段存于 `roster.json` 的 `*Original` 字段，官方票数匹配使用原始姓名和号次，前端 API 仅返回显示字段。转换使用 OpenCC-JS 的传统字到简体字字典快照，许可见 `LICENSE-opencc-js.txt`。

## 实时排序
未收到选区有效票数前按候选人号次排列；收到数据后按当前所选来源的得票数降序排列，每10秒刷新时重新排序。相同票数以号次作为稳定次序；未报告票数排在已报告票数之后（零票属于已报告票数）。候选人卡片、媒体票数对照、趋势图图例及 CSV 导出共用排序逻辑。保留原 GitHub 仓库名和公网域名，不影响现有链接。
